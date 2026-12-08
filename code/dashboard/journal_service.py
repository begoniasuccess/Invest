"""Independent Markdown journals; execution records are never updated here."""
from dashboard import paper_trade_service as p

VIEW='paper_trade.journal_link_details'

def links(cur, journal_id):
    return p.many(cur,f'SELECT * FROM {VIEW} WHERE journal_id=%s ORDER BY id',(journal_id,))

def get_one(cur, journal_id):
    row=p.require(p.one(cur,'SELECT * FROM paper_trade.journals WHERE id=%s',(journal_id,)),'日記')
    return {**row,'links':links(cur,journal_id)}

def get(journal_id):
    with p.connection() as conn,p.cursor(conn) as cur:
        return get_one(cur,journal_id)

def normalize_tags(tags):
    if len(tags)>30: raise ValueError('每篇日記最多 30 個標籤')
    result=[]; seen=set()
    for tag in tags:
        tag=tag.strip()
        if not tag: continue
        if len(tag)>50 or any(ord(c)<32 for c in tag): raise ValueError('標籤最多 50 字，不可包含控制字元')
        key=tag.lower()
        if key not in seen: result.append(tag); seen.add(key)
    return result

def list_tags():
    with p.connection() as conn,p.cursor(conn) as cur:
        return p.many(cur,"SELECT min(t.tag) AS tag, count(DISTINCT j.id) AS count FROM paper_trade.journals j CROSS JOIN LATERAL unnest(j.tags) AS t(tag) GROUP BY lower(t.tag) ORDER BY lower(t.tag)")

def search(account_id=None,run_id=None,trade_id=None,history_date=None,start=None,end=None,keyword=None,limit=50,offset=0,link_kind=None,tag=None,sort='desc'):
    if start and end and start>end: raise ValueError('起始日期不能晚於結束日期')
    sql='SELECT j.* FROM paper_trade.journals j WHERE TRUE'; args=[]
    conditions=[]; linkargs=[]
    for col,val in [('account_id',account_id),('run_id',run_id)]:
        if val is not None: conditions.append('l.'+col+'=%s');linkargs.append(val)
    if trade_id is not None:
        conditions.append("(l.trade_id=%s OR (l.kind='order' AND l.entry_order_id=(SELECT order_id FROM paper_trade.trades WHERE id=%s)))")
        linkargs.extend((trade_id,trade_id))
    if link_kind is not None:
        # Old trade backlinks asked for kind=trade; include the stable opening group too.
        if link_kind=='trade' and trade_id is not None: conditions.append("l.kind IN ('trade','order')")
        else: conditions.append('l.kind=%s');linkargs.append(link_kind)
    if conditions:
        sql+=f' AND EXISTS (SELECT 1 FROM {VIEW} l WHERE l.journal_id=j.id AND '+ ' AND '.join(conditions)+')';args+=linkargs
    if history_date: sql+=f' AND EXISTS (SELECT 1 FROM {VIEW} d WHERE d.journal_id=j.id AND d.historical_date=%s)';args.append(history_date)
    if start: sql+=' AND j.journal_date >= %s';args.append(start)
    if end: sql+=' AND j.journal_date <= %s';args.append(end)
    if keyword: sql+=' AND strpos(lower(j.title || chr(10) || j.body),lower(%s))>0';args.append(keyword)
    if tag: sql+=' AND EXISTS (SELECT 1 FROM unnest(j.tags) AS t(tag) WHERE lower(t.tag)=lower(%s))';args.append(tag.strip())
    if sort not in ('asc','desc'): raise ValueError('無效排序方向')
    direction='ASC' if sort=='asc' else 'DESC'
    sql+=f' ORDER BY j.journal_date {direction},j.id {direction} LIMIT %s OFFSET %s';args.extend([limit+1,offset])
    with p.connection() as conn,p.cursor(conn) as cur:
        rows=p.many(cur,sql,tuple(args));return {'items':[{**r,'links':links(cur,r['id'])} for r in rows[:limit]],'has_more':len(rows)>limit}

def save(data,journal_id=None):
    title=data['title'].strip()
    tags=normalize_tags(data.get('tags',[]))
    if not title: raise ValueError('請輸入日記標題')
    with p.connection() as conn,p.cursor(conn) as cur:
        from dashboard.journal_media import media_names, resolve_file
        # The table lock conflicts with media deletion's SHARE ROW EXCLUSIVE lock.
        # An existing broken reference can be kept/removed; newly added references must exist.
        cur.execute('LOCK TABLE paper_trade.journals IN ROW EXCLUSIVE MODE')
        old_body=''
        if journal_id is None:
            for name in media_names(data['body']): resolve_file(name)
            row=p.one(cur,'INSERT INTO paper_trade.journals(title,body,journal_date,tags) VALUES(%s,%s,%s,%s) RETURNING id',(title,data['body'],data['journal_date'],tags));journal_id=row['id']
        else:
            row=p.require(p.one(cur,'SELECT id,updated_at,body FROM paper_trade.journals WHERE id=%s FOR UPDATE',(journal_id,)),'日記')
            if data.get('expected_updated_at') != row['updated_at']: raise ValueError('日記已在其他視窗修改，請重新開啟後再儲存')
            for name in media_names(data['body'])-media_names(row.get('body','')): resolve_file(name)
            cur.execute('UPDATE paper_trade.journals SET title=%s,body=%s,journal_date=%s,tags=%s,updated_at=clock_timestamp() WHERE id=%s',(title,data['body'],data['journal_date'],tags,journal_id))
        # All edits are atomic, including replacing links. FK validation prevents dangling targets.
        seen=set(); targets=[]
        for original in data['links']:
            l=dict(original)
            if l['kind']=='trade':
                # Open positions are linked by immutable order id so later partial closes stay related.
                trade=p.require(p.one(cur,'SELECT order_id,exit_time FROM paper_trade.trades WHERE id=%s',(l['target_id'],)),'交易')
                if trade['exit_time'] is None: l.update(kind='order',target_id=trade['order_id'])
            if l['kind']=='order':
                p.require(p.one(cur,"SELECT id FROM paper_trade.orders WHERE id=%s AND status='FILLED' AND (EXISTS (SELECT 1 FROM paper_trade.trades WHERE order_id=paper_trade.orders.id) OR EXISTS (SELECT 1 FROM paper_trade.journal_links WHERE entry_order_id=paper_trade.orders.id AND journal_id=%s))",(l['target_id'],journal_id)),'已成交開倉委託')
            key=(l['kind'],l.get('target_id'),l.get('historical_date'))
            if key in seen: continue
            seen.add(key)
            cols={'account':'account_id','run':'run_id','trade':'trade_id','date':'historical_date','order':'entry_order_id'}
            col=cols[l['kind']]; value=l['historical_date'] if l['kind']=='date' else l['target_id']
            targets.append((col,value))
        cur.execute('DELETE FROM paper_trade.journal_links WHERE journal_id=%s',(journal_id,))
        for col,value in targets:
            cur.execute(f'INSERT INTO paper_trade.journal_links(journal_id,{col}) VALUES(%s,%s)',(journal_id,value))
        result=get_one(cur,journal_id);conn.commit();return result

def delete(journal_id, expected_updated_at):
    with p.connection() as conn,p.cursor(conn) as cur:
        row=p.require(p.one(cur,'SELECT updated_at FROM paper_trade.journals WHERE id=%s FOR UPDATE',(journal_id,)),'日記')
        if expected_updated_at != row['updated_at']: raise ValueError('日記已在其他視窗修改，請重新開啟後再刪除')
        cur.execute('DELETE FROM paper_trade.journals WHERE id=%s',(journal_id,));conn.commit();return {'deleted':journal_id}

def youtube_video_id(url):
    """Only public YouTube URL shapes; never allow arbitrary iframe sources."""
    from urllib.parse import urlsplit, parse_qs
    import re
    try:
        parts=urlsplit(url.strip())
        if parts.scheme!='https' or parts.username or parts.password or parts.port not in (None,443):
            return None
        host=(parts.hostname or '').lower()
        if host in ('youtube.com','www.youtube.com','m.youtube.com'):
            if parts.path=='/watch':
                video=parse_qs(parts.query).get('v',[''])[0]
            else:
                m=re.fullmatch(r'/(?:shorts|embed|live)/([A-Za-z0-9_-]{11})/?',parts.path)
                video=m.group(1) if m else ''
        elif host=='youtu.be':
            video=parts.path.strip('/')
        elif host in ('youtube-nocookie.com','www.youtube-nocookie.com'):
            m=re.fullmatch(r'/embed/([A-Za-z0-9_-]{11})/?',parts.path)
            video=m.group(1) if m else ''
        else:
            return None
        return video if re.fullmatch(r'[A-Za-z0-9_-]{11}',video) else None
    except (ValueError,UnicodeError):
        return None

def render_markdown(body):
    # Raw HTML disabled, unsafe URL protocols rejected by markdown-it.
    from markdown_it import MarkdownIt
    from html import escape
    from dashboard.journal_media import local_video_url, PREFIX, valid_name
    md=MarkdownIt('commonmark',{'html':False,'breaks':True}).enable(['table','strikethrough'])
    # Explicit single-line shortcode: @[YouTube](https://youtu.be/VIDEO_ID)
    # Invalid/untrusted URLs remain escaped literal Markdown; raw HTML stays off.
    import re
    def youtube_rule(state,startLine,endLine,silent):
        line_start=state.bMarks[startLine]+state.tShift[startLine]
        line_end=state.eMarks[startLine]
        line=state.src[line_start:line_end].strip()
        match=re.fullmatch(r'@\[YouTube\]\((https://[^\s<>]+)\)',line,re.IGNORECASE)
        if not match: return False
        video=youtube_video_id(match.group(1))
        if not video: return False
        if silent: return True
        token=state.push('youtube_embed','div',0)
        token.block=True
        token.content=video
        state.line=startLine+1
        return True
    # Local PDF embed shortcode. Markdown raw HTML stays disabled.
    def pdf_rule(state,startLine,endLine,silent):
        line_start=state.bMarks[startLine]+state.tShift[startLine]
        line_end=state.eMarks[startLine]
        line=state.src[line_start:line_end].strip()
        match=re.fullmatch(r'@\[PDF\]\((/api/journal-media/files/[^\s()]+\.pdf)\)',line,re.IGNORECASE)
        if not match: return False
        from urllib.parse import unquote
        candidate=match.group(1)
        name=unquote(candidate[len(PREFIX):]) if candidate.startswith(PREFIX) else ''
        if not valid_name(name) or not name.lower().endswith('.pdf'): return False
        if silent: return True
        token=state.push('journal_pdf_embed','div',0)
        token.block=True
        token.content=candidate
        state.line=startLine+1
        return True
    md.block.ruler.before('paragraph','journal_pdf_embed',pdf_rule)
    def pdf_render(tokens,idx,options,env):
        url=escape(tokens[idx].content,quote=True)
        view_url=url.replace('/api/journal-media/files/','/api/journal-media/pdf-view/',1)
        return ('<section class="journal-pdf-embed" data-pdf-url="'+url+'">'
                '<header class="journal-pdf-embed-header"><strong>PDF 附件</strong>'
                '<a href="'+url+'" target="_blank" rel="noopener noreferrer">開啟原始 PDF</a></header>'
                '<iframe src="'+view_url+'#toolbar=1" title="內嵌 PDF 文件" loading="lazy"></iframe>'
                '</section>\n')
    md.renderer.rules['journal_pdf_embed']=pdf_render
    md.block.ruler.before('paragraph','youtube_embed',youtube_rule)
    def youtube_render(tokens,idx,options,env):
        video=tokens[idx].content  # Already strict 11-char video id.
        return ('<div class="journal-youtube"><iframe class="journal-embed-frame" loading="lazy" '
                'src="https://www.youtube-nocookie.com/embed/'+video+'" '
                'title="YouTube 影片" referrerpolicy="strict-origin-when-cross-origin" '
                'allow="accelerometer; autoplay; encrypted-media; gyroscope; picture-in-picture; web-share" '
                'allowfullscreen></iframe></div>\n')
    md.renderer.rules['youtube_embed']=youtube_render
    default_image=md.renderer.rules['image']
    def image_rule(tokens, idx, options, env):
        token=tokens[idx]; src=token.attrGet('src') or ''
        if local_video_url(src):
            safe=escape(src,quote=True)
            return f'<video controls preload="metadata" playsinline src="{safe}"></video>'
        return default_image(tokens,idx,options,env)
    md.renderer.rules['image']=image_rule
    return md.render(body)
