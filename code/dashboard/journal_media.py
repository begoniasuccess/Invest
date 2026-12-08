"""Local project media library. Only explicit allowlisted files are served."""
from pathlib import Path
from uuid import uuid4
from urllib.parse import quote, unquote
import re
import json
from hashlib import sha256
from threading import RLock
from urllib.parse import urlsplit
from pydantic import BaseModel, Field
from fastapi import APIRouter, HTTPException, Request, Query
from fastapi.responses import FileResponse, Response

router = APIRouter(prefix='/api/journal-media', tags=['Journal media'])
# dashboard/ -> code/ -> project root; separate from source and database.
ROOT = Path(__file__).resolve().parents[2] / 'journal_media'
TYPES = {'.png':'image/png','.jpg':'image/jpeg','.jpeg':'image/jpeg','.gif':'image/gif',
         '.webp':'image/webp','.avif':'image/avif','.bmp':'image/bmp',
         '.mp4':'video/mp4','.webm':'video/webm','.ogg':'video/ogg','.ogv':'video/ogg',
         '.mov':'video/quicktime','.pdf':'application/pdf','.txt':'text/plain',
         '.csv':'text/csv','.zip':'application/zip'}
PREFIX = '/api/journal-media/files/'
MAX_BYTES = 500 * 1024 * 1024
_MEDIA_MUTEX = RLock()

def kind_for(name):
    mime = TYPES.get(Path(name).suffix.lower(), '')
    return 'image' if mime.startswith('image/') else 'video' if mime.startswith('video/') else 'file'

def valid_name(name):
    return (bool(name) and len(name)<=240 and name not in ('.','..') and not name.startswith('.')
            and not any(c in name for c in '/\\:\x00') and not any(ord(c)<32 for c in name)
            and Path(name).suffix.lower() in TYPES)

def media_root():
    ROOT.mkdir(parents=True, exist_ok=True)
    if ROOT.is_symlink(): raise HTTPException(500,'媒體資料夾不可為符號連結')
    return ROOT.resolve()

def resolve_file(name):
    if not valid_name(name): raise HTTPException(404,'找不到檔案')
    root=media_root(); path=root/name
    if path.is_symlink() or not path.is_file() or path.resolve().parent != root:
        raise HTTPException(404,'找不到檔案')
    return path

def alias_path(path):
    # Stable physical filename: rename only the library label, never a journal URL.
    return path.parent / ('.display-'+sha256(path.name.encode('utf-8')).hexdigest()+'.json')


def lock_path(path):
    # Private sidecar, deliberately outside the public MIME allowlist.
    return path.parent / ('.locked-'+sha256(path.name.encode('utf-8')).hexdigest()+'.json')


def is_locked(path):
    marker=lock_path(path)
    return marker.is_file() and not marker.is_symlink()


def saved_media_names(cur):
    """One snapshot of all journal Markdown references; never trust client usage flags."""
    from dashboard import paper_trade_service as p
    used=set()
    for row in p.many(cur,'SELECT body FROM paper_trade.journals'):
        used.update(media_names(row['body'] or ''))
    return used


def library_files():
    return [path for path in media_root().iterdir()
            if valid_name(path.name) and not path.is_symlink() and path.is_file()]


def unused_candidates(used):
    return [path for path in library_files() if path.name not in used and not is_locked(path)]


class LockSetting(BaseModel):
    locked: bool


class CleanupSelection(BaseModel):
    # Explicit preview selection; no new file can be silently added at confirmation.
    names: list[str] = Field(default_factory=list, max_length=10000)


@router.put('/lock/{name}')
def set_lock(name: str, data: LockSetting):
    with _MEDIA_MUTEX:
        path=resolve_file(name)
        marker=lock_path(path)
        if data.locked:
            temp=path.parent/('.'+uuid4().hex+'.locktmp')
            try:
                temp.write_text(json.dumps({'locked':True}),encoding='utf-8')
                temp.replace(marker)
            finally: temp.unlink(missing_ok=True)
        else:
            if marker.is_symlink(): raise HTTPException(409,'保護標記異常，請人工檢查')
            marker.unlink(missing_ok=True)
        return file_info(path)


@router.get('/cleanup-preview')
def cleanup_preview():
    from dashboard import paper_trade_service as p
    with _MEDIA_MUTEX, p.connection() as conn, p.cursor(conn) as cur:
        used=saved_media_names(cur)
        paths=library_files()
        candidates=[file_info(path) for path in paths if path.name not in used and not is_locked(path)]
        return {'items':sorted(candidates,key=lambda x:x['display_name'].casefold()),
                'locked_count':sum(is_locked(path) for path in paths),
                'used_count':sum(path.name in used for path in paths),
                'total_count':len(paths)}


@router.post('/cleanup')
def cleanup_unused(data: CleanupSelection):
    from dashboard import paper_trade_service as p
    requested=data.names
    if len(requested)!=len(set(requested)) or any(not valid_name(n) for n in requested):
        raise HTTPException(400,'清理清單內容無效')
    # Serialize against journal changes; check references again after taking the DB lock.
    with _MEDIA_MUTEX, p.connection() as conn, p.cursor(conn) as cur:
        cur.execute('LOCK TABLE paper_trade.journals IN SHARE ROW EXCLUSIVE MODE')
        used=saved_media_names(cur)
        current={path.name:path for path in unused_candidates(used)}
        if set(requested)!=set(current):
            raise HTTPException(409,'媒體檔案或日記引用已變更，請重新預覽後再確認清理')
        removed=[]
        for name in requested:
            path=resolve_file(name)
            # Lock and references have been checked under the same critical section.
            if is_locked(path) or name in used:
                raise HTTPException(409,'檔案保護狀態已變更，請重新預覽')
            try: path.unlink()
            except OSError as exc:
                raise HTTPException(500,f'清理中斷，已刪除 {len(removed)} 個檔案，請重新預覽') from exc
            alias_path(path).unlink(missing_ok=True)
            lock_path(path).unlink(missing_ok=True)
            removed.append(name)
        conn.commit()
        return {'deleted':removed,'count':len(removed)}


def display_name(path):
    alias=alias_path(path)
    if alias.is_file() and not alias.is_symlink():
        try:
            value=json.loads(alias.read_text(encoding='utf-8'))['display_name']
            if isinstance(value,str) and value.strip(): return value
        except (OSError,ValueError,KeyError,TypeError): pass
    return re.sub(r'^[0-9a-f]{32}_','',path.name)


def validate_content(path, suffix):
    """Verify images with Pillow; video signature check is not a codec decoder."""
    mime=TYPES[suffix]
    if mime.startswith('image/'):
        from PIL import Image, UnidentifiedImageError
        formats={'.png':'PNG','.jpg':'JPEG','.jpeg':'JPEG','.gif':'GIF','.webp':'WEBP','.avif':'AVIF','.bmp':'BMP'}
        try:
            with Image.open(path) as image:
                if image.format!=formats[suffix]: raise ValueError('圖片格式與副檔名不符')
                if image.width*image.height>100_000_000: raise ValueError('圖片像素過大')
                image.verify()
        except (OSError,ValueError,Image.DecompressionBombError) as e:
            raise HTTPException(400,'無效圖片或圖片格式不符') from e
    elif mime.startswith('video/'):
        with path.open('rb') as f: header=f.read(4096)
        valid=(suffix in ('.mp4','.mov') and len(header)>=12 and header[4:8] in (b'ftyp',b'moov',b'mdat',b'wide',b'free')) or (suffix=='.webm' and header.startswith(b'\x1a\x45\xdf\xa3')) or (suffix in ('.ogg','.ogv') and header.startswith(b'OggS'))
        if not valid: raise HTTPException(400,'影片檔頭與副檔名不符；請確認檔案格式')


def media_names(body):
    """Parse Markdown links, including reference-style links, not raw substrings."""
    from markdown_it import MarkdownIt
    names=set()
    def walk(tokens):
        for token in tokens:
            url=token.attrGet('src') if token.type=='image' else token.attrGet('href') if token.type=='link_open' else None
            if url:
                try: parsed=urlsplit(url)
                except ValueError: continue
                if (not parsed.netloc or parsed.hostname in ('localhost','127.0.0.1','::1')) and parsed.path.startswith(PREFIX):
                    name=unquote(parsed.path[len(PREFIX):])
                    if valid_name(name): names.add(name)
            if token.children: walk(token.children)
    walk(MarkdownIt('commonmark',{'html':False}).enable(['table','strikethrough']).parse(body))
    # Match the explicit PDF shortcode, which is not a standard Markdown link.
    for url in re.findall(r'@\[PDF\]\((/api/journal-media/files/[^\s()]+\.pdf)\)',body,re.IGNORECASE):
        name=unquote(url[len(PREFIX):])
        if valid_name(name): names.add(name)
    return names


def references(cur,name):
    from dashboard import paper_trade_service as p
    rows=p.many(cur,'SELECT id,title,journal_date,body FROM paper_trade.journals ORDER BY journal_date DESC,id DESC')
    return [{k:r[k] for k in ('id','title','journal_date')} for r in rows if name in media_names(r['body'])]


class Rename(BaseModel):
    display_name:str=Field(min_length=1,max_length=240)


@router.get('/references/{name}')
def get_references(name:str):
    resolve_file(name)
    from dashboard import paper_trade_service as p
    with p.connection() as conn,p.cursor(conn) as cur:
        return {'items':references(cur,name)}


@router.put('/rename/{name}')
def rename(name:str,data:Rename):
    path=resolve_file(name); value=data.display_name.strip()
    if not valid_name(value) or Path(value).suffix.lower()!=path.suffix.lower():
        raise HTTPException(400,'請保留原副檔名並使用有效檔名')
    target=alias_path(path); temp=path.parent/('.'+uuid4().hex+'.alias')
    try:
        temp.write_text(json.dumps({'display_name':value},ensure_ascii=False),encoding='utf-8')
        temp.replace(target)
    finally: temp.unlink(missing_ok=True)
    return file_info(path)


@router.delete('/files/{name}')
def delete_file(name:str):
    # Exclusive against journal saves; only unreferenced saved files may be removed.
    from dashboard import paper_trade_service as p
    with _MEDIA_MUTEX, p.connection() as conn,p.cursor(conn) as cur:
        cur.execute('LOCK TABLE paper_trade.journals IN SHARE ROW EXCLUSIVE MODE')
        path=resolve_file(name)
        if is_locked(path): raise HTTPException(409,'檔案已上鎖，請先解鎖')
        refs=references(cur,name)
        if refs: raise HTTPException(409,'仍有日記引用此檔案，請先移除連結')
        path.unlink(); alias_path(path).unlink(missing_ok=True); lock_path(path).unlink(missing_ok=True)
        conn.commit(); return {'deleted':name}


def file_info(path):
    name=path.name
    display=display_name(path)
    return {'name':name,'display_name':display,'kind':kind_for(name),'size':path.stat().st_size,
            'url':PREFIX+quote(name,safe=''),'locked':is_locked(path)}

@router.get('')
def list_files(keyword: str=Query('',max_length=200), kind: str=Query('all',pattern='^(all|image|video|file)$'), unused:bool=False):
    files=[]; used=set()
    if unused:
        from dashboard import paper_trade_service as p
        with p.connection() as conn,p.cursor(conn) as cur:
            used=saved_media_names(cur)
    for path in media_root().iterdir():
        if path.name in used: continue
        if not valid_name(path.name) or path.is_symlink() or not path.is_file(): continue
        info=file_info(path)
        if keyword.casefold() not in info['display_name'].casefold() or kind!='all' and kind!=info['kind']: continue
        files.append(info)
    return {'items':sorted(files,key=lambda x:x['display_name'].casefold())}

@router.post('/upload')
async def upload(request: Request, filename: str=Query(...,max_length=240)):
    # A raw request body avoids multipart dependencies and permits bounded streaming.
    if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/octet-stream":
        raise HTTPException(415,"請使用檔案上傳功能")
    if not valid_name(filename): raise HTTPException(400,'不支援的副檔名或檔名')
    root=media_root(); suffix=Path(filename).suffix.lower()
    # Avoid Windows reserved characters and overly long UTF-8 filenames.
    stem=re.sub(r'[^\w.\- ]','_',Path(filename).stem,flags=re.UNICODE).strip(' .')[:48] or 'file'
    name=uuid4().hex+'_'+stem+suffix; dest=root/name; temp=root/('.'+uuid4().hex+'.upload')
    size=0
    try:
        with temp.open('xb') as out:
            async for chunk in request.stream():
                size+=len(chunk)
                if size>MAX_BYTES: raise HTTPException(413,'單檔上限 500 MB')
                out.write(chunk)
        if not size: raise HTTPException(400,'檔案不可為空')
        validate_content(temp,suffix)
        with _MEDIA_MUTEX:
            temp.rename(dest)
    finally:
        temp.unlink(missing_ok=True)
    return file_info(dest)

# Print the actual pages of local PDF attachments; the native browser PDF iframe
# itself is not included in HTML print output. PyMuPDF is optional at runtime.
def _pdf_document(name):
    path=resolve_file(name)
    if path.suffix.lower()!='.pdf': raise HTTPException(404,'不是 PDF 檔案')
    try:
        import fitz
    except ImportError as exc:
        raise HTTPException(503,'顯示 PDF 附件頁面需要安裝 PyMuPDF（pip install pymupdf）') from exc
    if path.stat().st_size>80*1024*1024: raise HTTPException(413,'PDF 超過 80 MB 列印處理上限')
    try:
        doc=fitz.open(path)
        if doc.needs_pass:
            doc.close();raise HTTPException(400,'加密 PDF 不支援內嵌列印，請先解除密碼')
        return doc
    except HTTPException: raise
    except Exception as exc: raise HTTPException(422,'PDF 無法解析或已損毀') from exc

@router.get('/pdf-pages/{name}')
def pdf_page_count(name:str):
    doc=_pdf_document(name)
    try: return {'pages':len(doc)}
    finally:doc.close()

@router.get('/pdf-pages/{name}/{page}')
def pdf_page_image(name:str,page:int):
    doc=_pdf_document(name)
    try:
        if page<0 or page>=len(doc) or page>=60: raise HTTPException(404,'PDF 頁碼超出範圍')
        sheet=doc.load_page(page)
        # 115 dpi balances print legibility with browser memory/size.
        matrix=__import__('fitz').Matrix(1.6,1.6)
        if sheet.rect.width*sheet.rect.height>2500000: raise HTTPException(413,'PDF 頁面尺寸過大')
        pix=sheet.get_pixmap(matrix=matrix,alpha=False)
        return Response(pix.tobytes('png'),media_type='image/png',headers={'Cache-Control':'private, max-age=0','X-Content-Type-Options':'nosniff'})
    finally:doc.close()

@router.get('/pdf-view/{name}')
@router.head('/pdf-view/{name}')
def pdf_view(name:str):
    path=resolve_file(name)
    if path.suffix.lower()!='.pdf': raise HTTPException(404,'不是 PDF 檔案')
    return FileResponse(path,media_type='application/pdf',filename=path.name,
                        content_disposition_type='inline',
                        headers={'X-Content-Type-Options':'nosniff','Cache-Control':'private, max-age=0'})

@router.get('/files/{name}')
@router.head('/files/{name}')
def serve(name: str):
    path=resolve_file(name); mime=TYPES[path.suffix.lower()]
    # Browser-renderable media only; all other files download instead of executing.
    inline=kind_for(name) in ('image','video')
    return FileResponse(path,media_type=mime,filename=path.name,
                        content_disposition_type='inline' if inline else 'attachment',
                        headers={'X-Content-Type-Options':'nosniff','Cache-Control':'private, max-age=0'})

def local_video_url(src):
    if not src.startswith(PREFIX): return False
    name=unquote(src[len(PREFIX):])
    return valid_name(name) and kind_for(name)=='video'
