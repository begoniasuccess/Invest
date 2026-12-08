(()=>{'use strict';
const C=window.PaperCommon,$=id=>document.getElementById(id),q0=new URLSearchParams(location.search);let accounts=[],reading=null,editing=null,tags=[],linked=[],dirty=false,offset=0,more=false,query=null,generation=0,selectionGen={d:0,l:0},selectedJournalIds=new Set(),initializing=true,editorMode='write',saving=false,tradeRows={d:[],l:[]};
const say=(s,bad=false)=>{const box=$('journalMsg');$('journalMsgText').textContent=s;box.className='alert journal-dismissible-notice '+(bad?'alert-danger':'alert-info');box.hidden=false;};
$('journalMsgClose').addEventListener('click',()=>{$('journalMsg').hidden=true;});
const err=e=>say(e.message||String(e),true);
// Custom non-blocking dialogs; all inputs are plain text, never interpreted as HTML.
let modalResolve=null;
function dialog({title='確認操作',message='',value=null,confirmText='確認',danger=false,validate=null}={}){
 if(modalResolve)return Promise.resolve(null);
 const root=$('journalModal'),field=$('journalModalInput');
 $('journalModalTitle').textContent=title;$('journalModalDescription').textContent=message;
 $('journalModalConfirm').textContent=confirmText;
 $('journalModalConfirm').className='btn '+(danger?'btn-danger':'btn-primary');
 $('journalModalError').hidden=true;field.hidden=value===null;field.value=value===null?'':String(value);
 root.hidden=false;root.setAttribute('aria-hidden','false');
 const previous=document.activeElement;
 return new Promise(resolve=>{
  const cleanup=answer=>{root.hidden=true;root.setAttribute('aria-hidden','true');
   root.removeEventListener('keydown',keydown);for(const [id,fn] of handlers)$(id).removeEventListener('click',fn);
   document.removeEventListener('keydown',escapeKey,true);modalResolve=null;
   if(previous&&previous.isConnected&&previous.focus)previous.focus({preventScroll:true});resolve(answer);};
  const yes=()=>{const answer=value===null?true:field.value.trim();const problem=validate?.(answer);
   if(problem){$('journalModalError').textContent=problem;$('journalModalError').hidden=false;field.focus();return;}
   cleanup(answer);};
  const no=()=>cleanup(null);
  const handlers=[['journalModalConfirm',yes],['journalModalCancel',no],['journalModalClose',no]];
  handlers.forEach(([id,fn])=>$(id).addEventListener('click',fn));
  const keydown=e=>{if(e.key==='Enter'&&(!e.isComposing)){e.preventDefault();yes();}};
  const escapeKey=e=>{if(e.key==='Escape'){e.stopPropagation();e.preventDefault();no();}};
  root.addEventListener('keydown',keydown);document.addEventListener('keydown',escapeKey,true);
  modalResolve=no;
  (value===null?$('journalModalConfirm'):field).focus();
 });
}
const AUTOSAVE_IDLE_MS=180000; // 3 minutes after the last edit
let autosaveTimer=null,saveTask=null,editRevision=0,autosaveBlocked=false;
function autosaveStatus(message,kind='idle'){
 const el=$('dAutoSaveStatus');el.textContent=message;el.dataset.state=kind;
}
function cancelAutosave(){if(autosaveTimer!==null){clearTimeout(autosaveTimer);autosaveTimer=null;}}
function scheduleAutosave(){
 cancelAutosave();if(autosaveBlocked||!dirty||$('dEditor').hidden)return;
 autosaveTimer=setTimeout(()=>{autosaveTimer=null;saveJournal(false).catch(err);},AUTOSAVE_IDLE_MS);
}
function markDirty(){dirty=true;editRevision++;autosaveBlocked=false;autosaveStatus('尚未儲存的變更','pending');scheduleAutosave();}
async function guard(){return !saving&&(!dirty||await dialog({title:'放棄修改？',message:'這篇日記有尚未儲存的內容。確定要離開編輯畫面嗎？',confirmText:'放棄修改',danger:true})===true);}

const today=()=>new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Taipei',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());
const val=id=>$(id).value;const api=(path='',method='GET',body)=>C.api('journals'+path,method,body);
const runText=r=>`#${r.id} ${r.contract} ${r.market==='tx_day'?'日盤':'夜盤'} ${C.hist(r.start_at).slice(0,16)}`;
const tradeText=t=>`#${t.id} ${C.productNames[t.product]||t.product} ${C.direction(t.direction)} ${t.quantity}口｜${C.hist(t.entry_time)}｜${C.num(t.entry_price)} → ${C.num(t.exit_price)}`;
const optText=id=>$(id).selectedOptions[0]?.textContent||'';
function clearTrades(prefix){tradeRows[prefix]=[];C.options($(prefix+'Trade'),[],prefix==='d'?'全部交易':'選擇交易');}
async function loadRuns(prefix,runWanted='',tradeWanted=''){const g=++selectionGen[prefix],a=val(prefix+'Account');C.options($(prefix+'Run'),[],prefix==='d'?'全部場次':'選擇場次');clearTrades(prefix);if(!a)return;const rows=await C.api('runs?'+new URLSearchParams({account_id:a}));if(g!==selectionGen[prefix])return;C.options($(prefix+'Run'),rows.map(r=>[r.id,runText(r)]),prefix==='d'?'全部場次':'選擇場次');if(runWanted&&rows.some(r=>String(r.id)===String(runWanted)))$(prefix+'Run').value=runWanted;await loadTrades(prefix,tradeWanted);}
async function loadTrades(prefix,wanted=''){const g=++selectionGen[prefix],a=val(prefix+'Account'),r=val(prefix+'Run');clearTrades(prefix);if(!a||!r)return;const data=await C.api('performance?'+new URLSearchParams({account_id:a,run_id:r}));if(g!==selectionGen[prefix])return;tradeRows[prefix]=data.trades;C.options($(prefix+'Trade'),data.trades.map(t=>[t.id,tradeText(t)]),prefix==='d'?'全部交易':'選擇交易');if(wanted&&data.trades.some(t=>String(t.id)===String(wanted)))$(prefix+'Trade').value=wanted;}
function filters(){const q=new URLSearchParams({limit:'25'});for(const [k,id] of [['account_id','dAccount'],['run_id','dRun'],['trade_id','dTrade'],['history_date','dHistory'],['start','dStart'],['end','dEnd'],['keyword','dKeyword'],['tag','dTag'],['sort','dSort']])if(val(id))q.set(k,val(id));return q;}
function label(l){if(l.label)return l.label;if(l.kind==='date')return '歷史日期 '+l.linked_date;if(l.kind==='account')return '帳號 '+l.account_name;if(l.kind==='order')return `開倉委託 #${l.target_id}｜${l.account_name}｜場次 #${l.run_id}｜${C.productNames[l.product]||l.product} ${C.direction(l.direction)}｜進場 ${C.num(l.entry_price)}（整組）`;if(l.kind==='run')return `場次 #${l.target_id}｜${l.account_name}｜${C.hist(l.start_at).slice(0,16)}｜${l.contract}`;return `交易 #${l.target_id}｜${l.account_name}｜場次 #${l.run_id}｜${C.productNames[l.product]||l.product} ${C.direction(l.direction)}｜${C.num(l.entry_price)} → ${C.num(l.exit_price)}`;}
function normalize(l){return {kind:l.kind,target_id:l.kind==='date'?null:Number(l.target_id),historical_date:l.kind==='date'?(l.linked_date||l.historical_date):null,label:label(l)};}
function linkElement(l){if(l.kind==='date')return C.el('span',label(l),'journal-link-label');const a=C.el('a',label(l),'journal-link-label');const params=new URLSearchParams({account_id:l.account_id||l.target_id});if(l.run_id)params.set('run_id',l.run_id);if(l.trade_id)params.set('trade_id',l.trade_id);if(l.kind==='order')params.set('entry_order_id',l.target_id);a.href='/paper-trade?'+params;a.target='_blank';a.rel='noopener';return a;}
function renderLinks(){const box=$('dLinks');box.replaceChildren();if(!linked.length)box.append(C.el('span','尚未設定關聯，獨立日記也可以儲存。','journal-links-empty'));linked.forEach((l,i)=>{const row=C.el('div',undefined,'journal-link-item');row.append(C.el('span',l.label,'journal-link-label'),C.btn('移除',()=>{linked.splice(i,1);markDirty();renderLinks();},'btn btn-sm btn-outline-secondary'));box.append(row);});}
function toggleLink(){const kind=val('lKind');$('lDateWrap').hidden=kind!=='date';$('lAccountWrap').hidden=kind==='date';$('lRunWrap').hidden=!['run','trade','order'].includes(kind);$('lTradeWrap').hidden=!['trade','order'].includes(kind);$('lTradeLabel').textContent=kind==='order'?'選擇代表交易（整組開倉）':'交易（未平倉會連結整組）';}
function addLink(l){if(linked.some(x=>x.kind===l.kind&&x.target_id===l.target_id&&x.historical_date===l.historical_date))return;linked.push(l);markDirty();renderLinks();}
let linkModalFocus=null;
function openLinkModal(){if(saving||uploading)return;$('linkModalError').hidden=true;linkModalFocus=document.activeElement;const root=$('linkModal');root.hidden=false;root.setAttribute('aria-hidden','false');document.body.classList.add('journal-link-modal-open');toggleLink();$('lKind').focus();}
function closeLinkModal(){const root=$('linkModal');if(root.hidden)return;root.hidden=true;root.setAttribute('aria-hidden','true');document.body.classList.remove('journal-link-modal-open');if(linkModalFocus?.isConnected)linkModalFocus.focus({preventScroll:true});}
$('lOpen').onclick=openLinkModal;
$('linkModalClose').onclick=closeLinkModal;
$('linkModalCancel').onclick=closeLinkModal;
$('linkModal').querySelector('[data-link-dismiss]').onclick=closeLinkModal;
$('linkModal').addEventListener('keydown',e=>{
 if(e.key==='Escape'){e.preventDefault();e.stopPropagation();closeLinkModal();return;}
 if(e.key!=='Tab')return;
 const controls=[...$('linkModal').querySelectorAll('button:not([disabled]),input:not([disabled]),select:not([disabled])')].filter(el=>!el.closest('[hidden]')&&el.getClientRects().length);
 if(!controls.length)return;
 if(e.shiftKey&&document.activeElement===controls[0]){e.preventDefault();controls.at(-1).focus();}
 else if(!e.shiftKey&&document.activeElement===controls.at(-1)){e.preventDefault();controls[0].focus();}
});
const linkError=message=>{const box=$('linkModalError');box.textContent=message;box.hidden=false;};
$('lKind').onchange=()=>{$('linkModalError').hidden=true;toggleLink();};$('lAccount').onchange=()=>loadRuns('l').catch(err);$('lRun').onchange=()=>loadTrades('l').catch(err);
$('lAdd').onclick=()=>{const kind=val('lKind'),id={account:'lAccount',run:'lRun',trade:'lTrade',order:'lTrade'}[kind];if(kind==='date'){if(!val('lDate'))return linkError('請選擇日期。');addLink({kind,target_id:null,historical_date:val('lDate'),label:'歷史日期 '+val('lDate')});closeLinkModal();}else{if(!val(id))return linkError('請選擇連結對象。');const t=kind==='order'?tradeRows.l.find(x=>String(x.id)===val(id)):null;if(kind==='order'&&!t)return linkError('請選擇代表交易。');addLink({kind,target_id:kind==='order'?Number(t.order_id):Number(val(id)),historical_date:null,label:kind==='order'?`開倉委託 #${t.order_id}（整組）｜${optText(id)}`:optText(id)});closeLinkModal();}};
let readerGeneration=0;
function showView(view){if(view!=='editor')cancelAutosave();if(view!=='editor'&&!$('linkModal').hidden)closeLinkModal();if(view!=='editor'&&!$('mediaModal').hidden)closeMediaModal();if(view!=='editor'&&!$('journalSymbolModal').hidden)closeSymbolPicker();if(view!=='editor'&&typeof invalidatePreview==='function')invalidatePreview();for(const v of document.querySelectorAll('#dReadBody video,#dRendered video'))v.pause();if(view!=='reader')for(const f of $('dReadBody').querySelectorAll('iframe.journal-embed-frame'))f.src='about:blank';if(view!=='editor')for(const f of $('dRendered').querySelectorAll('iframe.journal-embed-frame'))f.src='about:blank';$('dBrowse').hidden=view!=='browse';$('dReader').hidden=view!=='reader';$('dEditor').hidden=view!=='editor';$('dListNav').hidden=view==='browse';if(view!=='reader')setReaderFocus(false);if(view!=='reader')readerGeneration++;window.scrollTo({top:0,behavior:'auto'});}
function showList(){cancelAutosave();reading=null;editing=null;dirty=false;editorGeneration++;showView('browse');if(!initializing)fetchPage(offset).catch(err);}
async function refreshTags(){const selected=val('dTag');const data=await api('/tags');C.options($('dTag'),data.items.map(t=>[t.tag,`${t.tag} (${t.count})`]),'全部標籤');const match=data.items.find(t=>t.tag.toLowerCase()===selected.toLowerCase());if(match)$('dTag').value=match.tag;else if(selected){const o=C.el('option',selected+'（無紀錄）');o.value=selected;$('dTag').append(o);$('dTag').value=selected;}const dl=$('dTagSuggestions');dl.replaceChildren();for(const t of data.items){const o=document.createElement('option');o.value=t.tag;dl.append(o);}}
function renderTags(){const box=$('dTagChips');box.replaceChildren();for(const [i,tag] of tags.entries()){const chip=C.el('span',undefined,'journal-tag-chip');chip.append(C.el('span',tag),C.btn('×',()=>{tags.splice(i,1);markDirty();renderTags();},'btn btn-sm p-0 text-secondary'));box.append(chip);}if(!tags.length)box.append(C.el('span','尚未加入標籤','journal-tag-empty'));}
function addTag(){const input=$('dTagInput'),tag=input.value.trim();if(!tag)return true;if(tag.length>50||/[\x00-\x1f]/.test(tag)){say('標籤最多 50 字，不可包含控制字元。',true);return false;}if(tags.some(t=>t.toLowerCase()===tag.toLowerCase())){input.value='';return true;}if(tags.length>=30){say('每篇日記最多 30 個標籤。',true);return false;}tags.push(tag);input.value='';markDirty();renderTags();return true;}
$('dTagAdd').onclick=addTag;$('dTagInput').oninput=()=>{markDirty();};$('dTagInput').onkeydown=e=>{if(e.key==='Enter'&&!e.isComposing){e.preventDefault();addTag();}};
function showRendered(element,html){element.innerHTML=html;for(const v of element.querySelectorAll('video'))v.addEventListener('error',()=>{v.after(C.el('p','影片無法播放：請檢查檔案或改用 MP4（H.264/AAC）／WebM。','text-danger small'));},{once:true});}
function buildReaderToc(){
 const toc=$('dReadToc'),body=$('dReadBody'),scroll=$('dReadingScroll');toc.replaceChildren();
 // Only the article scrolls internally; the outline follows the outer page.
 scroll.scrollTop=0;
 const headings=[...body.querySelectorAll('h1,h2,h3,h4,h5,h6')];
 if(!headings.length){toc.append(C.el('p','本篇沒有 Markdown 標題','journal-toc-empty'));return;}
 const base=Math.min(...headings.map(h=>Number(h.tagName.slice(1))));
 headings.forEach((heading,i)=>{
  const id='journal-heading-'+(i+1);heading.id=id;
  const text=heading.textContent.trim()||`標題 ${i+1}`;
  const a=C.el('a',text,'journal-toc-link');a.href='#'+id;
  a.style.setProperty('--toc-depth',String(Number(heading.tagName.slice(1))-base));
  a.title=text;
  a.addEventListener('click',e=>{
   e.preventDefault();
   // Scroll the article viewport without moving the Dashboard page or outline.
   const offset=heading.getBoundingClientRect().top-scroll.getBoundingClientRect().top;
   scroll.scrollTo({top:scroll.scrollTop+offset-16,behavior:'smooth'});
  });
  toc.append(a);
 });
}

// Keep outline state in local browser preferences, never in journal data.
const tocCollapsedKey='journal.toc.collapsed';
function setTocCollapsed(collapsed){
 const toc=$('dReadToc'),button=$('dTocReveal'),layout=toc.closest('.journal-reading-layout');
 toc.hidden=!!collapsed;layout.classList.toggle('journal-toc-is-collapsed',!!collapsed);
 button.hidden=false;button.setAttribute('aria-expanded',String(!collapsed));
 button.title=collapsed?'展開文章目錄':'收合文章目錄';
 button.setAttribute('aria-label',button.title);
 button.setAttribute('aria-pressed',String(!collapsed));
 button.querySelector('i').className='bi '+(collapsed?'bi-layout-sidebar-inset':'bi-list-nested');
 try{localStorage.setItem(tocCollapsedKey,collapsed?'1':'0');}catch{}
}
$('dTocReveal').onclick=()=>setTocCollapsed(!$('dReadToc').hidden);
try{setTocCollapsed(localStorage.getItem(tocCollapsedKey)==='1');}catch{setTocCollapsed(false);}
let readerFocus=false;
function setReaderFocus(value){
 readerFocus=!!value;document.body.classList.toggle('journal-reading-focus',readerFocus);
 $('dReaderFocus').setAttribute('aria-pressed',String(readerFocus));
 $('dReaderFocus').title=readerFocus?'退出專注閱讀（Esc）':'專注閱讀';
 $('dReaderFocus').setAttribute('aria-label',readerFocus?'退出專注閱讀':'專注閱讀');
 $('dReaderFocus').querySelector('i').className='bi '+(readerFocus?'bi-fullscreen-exit':'bi-arrows-fullscreen');
}
$('dReaderFocus').onclick=()=>setReaderFocus(!readerFocus);
document.addEventListener('keydown',e=>{if(e.key==='Escape'&&readerFocus){setReaderFocus(false);e.preventDefault();}});
async function readJournal(j){cancelAutosave();reading=j;editing=null;dirty=false;editorGeneration++;showView('reader');const g=++readerGeneration;$('dReadTitle').textContent=j.title;$('dReadDate').textContent=`日記日期：${j.journal_date}｜最後修改：${C.wall(j.updated_at)}`;const tb=$('dReadTags');tb.replaceChildren();for(const t of j.tags||[])tb.append(C.btn(t,()=>{showList();const option=[...$('dTag').options].find(o=>o.value.toLowerCase()===t.toLowerCase());if(option)$('dTag').value=option.value;query=filters();fetchPage(0);},'btn btn-sm btn-outline-secondary rounded-pill'));const ls=$('dReadLinks');ls.replaceChildren();for(const l of j.links||[])ls.append(linkElement(l));if(!j.links?.length)ls.append(C.el('span','尚未設定關聯','journal-links-empty'));$('dReadBody').textContent='載入內文…';try{const data=await api('/preview','POST',{body:j.body});if(g===readerGeneration){showRendered($('dReadBody'),data.html);buildReaderToc();}}catch(e){if(g===readerGeneration){$('dReadBody').textContent=j.body;$('dReadToc').replaceChildren(C.el('p','目錄暫時無法產生','journal-toc-empty'));err(e);}}}
async function openJournal(id){const g=++readerGeneration;try{const j=await api('/'+id);if(g===readerGeneration&&!dirty)await readJournal(j);}catch(e){if(g===readerGeneration)err(e);}}
$('dListNav').onclick=async()=>{if(saving||uploading)return;if(!$('dEditor').hidden&&!await guard())return;showList();};$('dEdit').onclick=()=>{if(reading&&!saving)editor(reading);};
let previewTimer=null,previewRequest=0,renderedBody=null;
function previewStatus(msg){$('dPreviewStatus').textContent=msg;}
function cancelPreviewTimer(){if(previewTimer!==null){clearTimeout(previewTimer);previewTimer=null;}}
function invalidatePreview(){cancelPreviewTimer();previewRequest++;renderedBody=null;}
function setMode(mode){
 if(!['write','split','preview'].includes(mode))return;
 const previous=editorMode;editorMode=mode;
 const workspace=$('dMarkdownWorkspace');workspace.dataset.mode=mode;
 $('dBody').hidden=mode==='preview';$('dRendered').hidden=mode==='write';
 for(const [id,m] of [['dWrite','write'],['dSplit','split'],['dPreview','preview']]){
  const b=$(id),active=mode===m;b.setAttribute('aria-pressed',String(active));
 }
 if(mode==='write'){
  cancelPreviewTimer();previewRequest++;
  for(const v of $('dRendered').querySelectorAll('video'))v.pause();
  previewStatus('');
 }else if(previous!==mode||renderedBody!==val('dBody')){
  schedulePreview(0);
 }
 applySyncScroll();
}
async function refreshPreview(){
 if(editorMode==='write'||$('dEditor').hidden)return;
 const body=val('dBody'),g=editorGeneration,request=++previewRequest;
 if(body===renderedBody){previewStatus('');return;}
 previewStatus('更新預覽中…');
 try{
  const data=await api('/preview','POST',{body});
  if(g!==editorGeneration||request!==previewRequest||body!==val('dBody')||$('dEditor').hidden||editorMode==='write')return;
  showRendered($('dRendered'),data.html);renderedBody=body;previewStatus('');if(syncScroll&&editorMode==='split')scrollPartner($('dBody'));
 }catch(e){if(g===editorGeneration&&request===previewRequest&&!$('dEditor').hidden){previewStatus('預覽更新失敗');err(e);}}
}
function schedulePreview(delay=300){
 if(editorMode==='write')return;
 cancelPreviewTimer();previewRequest++;
 previewTimer=setTimeout(()=>{previewTimer=null;refreshPreview();},delay);
}
// Synchronized scrolling is opt-in and proportional to each pane's own scroll range.
const syncScrollKey='journal.editor.sync-scroll';
let syncScroll=false,syncScrollFrom=null,syncScrollRelease=0;
try{syncScroll=localStorage.getItem(syncScrollKey)==='1';}catch{}
function applySyncScroll(){
 const button=$('dSyncScroll');button.hidden=editorMode!=='split';
 button.setAttribute('aria-pressed',String(syncScroll));
 button.title=syncScroll?'關閉並排同步捲動':'開啟並排同步捲動';
 button.setAttribute('aria-label',button.title);
}
function scrollPartner(source){
 if(!syncScroll||editorMode!=='split'||$('dEditor').hidden)return;
 const other=source===$('dBody')?$('dRendered'):$('dBody');
 if(syncScrollFrom===source)return;
 const sourceRange=Math.max(0,source.scrollHeight-source.clientHeight);
 const targetRange=Math.max(0,other.scrollHeight-other.clientHeight);
 const target=sourceRange?source.scrollTop/sourceRange*targetRange:0;
 if(Math.abs(other.scrollTop-target)<1)return;
 syncScrollFrom=other;other.scrollTop=target;
 cancelAnimationFrame(syncScrollRelease);
 syncScrollRelease=requestAnimationFrame(()=>{syncScrollFrom=null;});
}
for(const el of [$('dBody'),$('dRendered')])el.addEventListener('scroll',()=>scrollPartner(el),{passive:true});
$('dSyncScroll').onclick=()=>{syncScroll=!syncScroll;try{localStorage.setItem(syncScrollKey,syncScroll?'1':'0');}catch{}applySyncScroll();if(syncScroll)scrollPartner($('dBody'));};
applySyncScroll();
$('dWrite').onclick=()=>setMode('write');
$('dSplit').onclick=()=>setMode('split');
$('dPreview').onclick=()=>setMode('preview');
let toolbarUploadPending=false;
// Toolbar actions operate on the native textarea selection; the existing media API
// and server-side safe Markdown renderer remain the single sources of truth.
function insertMarkdown(before,after='',placeholder='文字',block=false){
 const el=$('dBody');if(editorMode==='preview')setMode('split');
 const start=el.selectionStart??el.value.length,end=el.selectionEnd??start;
 const chosen=el.value.slice(start,end)||placeholder;
 let text=before+chosen+after;
 if(block){const prefix=start>0&&el.value[start-1]!=='\n'?'\n':'';const suffix=end<el.value.length&&el.value[end]!=='\n'?'\n':'';text=prefix+text+suffix;}
 if(el.value.length-(end-start)+text.length>100000){say('日記內文超過 100,000 字上限',true);return;}
 el.setRangeText(text,start,end,'end');markDirty();schedulePreview();
 el.focus();if(!block){el.setSelectionRange(start+before.length,start+before.length+chosen.length);}
}
function insertBlock(text){insertMarkdown(text,'','',true);}
function safeHttpUrl(input){
 try{const u=new URL(input);if(!['http:','https:'].includes(u.protocol)||u.username||u.password)return null;return u.href;}
 catch{return null;}
}
function indentSelection(outdent=false){
 const el=$('dBody');if(editorMode==='preview')setMode('split');
 const old=el.value,start=el.selectionStart,end=el.selectionEnd;
 const lineStart=old.lastIndexOf('\n',Math.max(0,start-1))+1;
 let lineEnd=end;
 if(lineEnd>lineStart&&old[lineEnd-1]==='\n')lineEnd--;
 lineEnd=old.indexOf('\n',lineEnd);if(lineEnd<0)lineEnd=old.length;
 const chunk=old.slice(lineStart,lineEnd),lines=chunk.split('\n');
 const updated=lines.map(line=>outdent?line.replace(/^( {1,4}|\t)/,''):('    '+line)).join('\n');
 if(old.length-chunk.length+updated.length>100000)return say('日記內文超過 100,000 字上限',true);
 el.setRangeText(updated,lineStart,lineEnd,'select');markDirty();schedulePreview();el.focus();
}
// An intentional lightweight character picker: no third-party emoji library required.
const SYMBOL_GROUPS={
 symbols:[
 ['±','正負'],['×','乘'],['÷','除'],['≠','不等'],['≈','約等'],['≤','小於等於'],['≥','大於等於'],['∞','無限'],['∑','總和'],['∏','連乘'],['√','根號'],['∫','積分'],['∂','偏微分'],['∆','變化量'],['∇','梯度'],['∝','正比'],['∈','屬於'],['∉','不屬於'],['∩','交集'],['∪','聯集'],['⊂','子集合'],['∀','任意'],['∃','存在'],['∴','所以'],['∵','因為'],['°','角度'],['‰','千分比'],['π','圓周率'],['α','alpha'],['β','beta'],['γ','gamma'],['δ','delta'],['θ','theta'],['λ','lambda'],['μ','mu'],['σ','sigma'],['Σ','Sigma'],['Ω','Omega'],['→','右箭頭'],['←','左箭頭'],['↑','上箭頭'],['↓','下箭頭'],['↗','向右上'],['↘','向右下'],['⇌','雙向'],['⇒','推導'],['↔','雙箭頭'],['✓','勾選'],['✗','叉號'],['★','星號'],['●','實心圓'],['○','空心圓'],['■','方塊'],['□','空心方塊'],['△','三角'],['▲','實心三角'],['※','備註'],['§','章節'],['©','版權'],['®','註冊'],['™','商標'],['¥','日圓'],['€','歐元'],['£','英鎊'],['₩','韓元']
 ],
 emoji:[['😀','笑臉'],['😄','開心'],['😂','笑哭'],['🤣','大笑'],['🥹','感動'],['😊','微笑'],['😍','喜歡'],['🥰','愛心臉'],['🤔','思考'],['🧐','研究'],['😎','自信'],['😅','尷尬'],['😓','流汗'],['😥','難過'],['😭','大哭'],['😡','生氣'],['🤯','震驚'],['😴','睡覺'],['🥳','慶祝'],['👍','讚'],['👎','倒讚'],['👏','鼓掌'],['🙏','感謝'],['💪','加油'],['👀','觀察'],['❤️','愛心'],['💔','心碎'],['🔥','火'],['✨','閃亮'],['⭐','星星'],['💡','靈感'],['📝','筆記'],['📌','圖釘'],['📊','圖表'],['📈','上漲'],['📉','下跌'],['💰','金錢'],['💸','損失'],['🎯','目標'],['🚀','起飛'],['⚠️','警告'],['✅','完成'],['❌','錯誤'],['🔒','上鎖'],['🔓','解鎖'],['📅','日曆'],['⏰','時鐘'],['🧠','大腦'],['🔍','搜尋'],['📚','書籍'],['🏆','獎盃'],['🌧️','下雨'],['☀️','太陽'],['🌙','月亮'],['☕','咖啡']]
};
let symbolKind='symbols',symbolSelection=null,symbolFocus=null;
function renderSymbolGrid(){
 const q=$('journalSymbolSearch').value.trim().toLocaleLowerCase(),grid=$('journalSymbolGrid');grid.replaceChildren();
 for(const [symbol,label] of SYMBOL_GROUPS[symbolKind]){
  if(q&&!((symbol+' '+label).toLocaleLowerCase().includes(q)))continue;
  const btn=document.createElement('button');btn.type='button';btn.className='journal-symbol-item';btn.textContent=symbol;btn.title=label;btn.setAttribute('aria-label',symbol+' '+label);
  btn.addEventListener('click',()=>{
   const el=$('dBody');if(editorMode==='preview')setMode('split');
   const start=symbolSelection?.start??el.selectionStart,end=symbolSelection?.end??el.selectionEnd;
   if(el.value.length-(end-start)+symbol.length>100000)return say('日記內文超過字數上限',true);
   el.setRangeText(symbol,start,end,'end');symbolSelection={start:start+symbol.length,end:start+symbol.length};markDirty();schedulePreview();
  });grid.append(btn);
 }
 if(!grid.children.length){const empty=document.createElement('span');empty.className='small text-secondary';empty.textContent='沒有符合條件的符號';grid.append(empty);}
}
function openSymbolPicker(kind){
 const el=$('dBody');symbolSelection={start:el.selectionStart??el.value.length,end:el.selectionEnd??el.value.length};
 symbolFocus=document.activeElement;symbolKind=kind==='emoji'?'emoji':'symbols';$('journalSymbolModal').hidden=false;$('journalSymbolModal').setAttribute('aria-hidden','false');
 $('journalSymbolSearch').value='';setSymbolKind(symbolKind);$('journalSymbolSearch').focus();
}
function setSymbolKind(kind){symbolKind=kind;$('journalSymbolTitle').textContent=kind==='emoji'?'插入 Emoji':'插入特殊符號';$('journalSymbolMath').setAttribute('aria-pressed',String(kind==='symbols'));$('journalSymbolEmoji').setAttribute('aria-pressed',String(kind==='emoji'));renderSymbolGrid();}
function closeSymbolPicker(){const root=$('journalSymbolModal');if(root.hidden)return;root.hidden=true;root.setAttribute('aria-hidden','true');symbolSelection=null;if(symbolFocus?.isConnected)symbolFocus.focus({preventScroll:true});}
$('journalSymbolClose').onclick=closeSymbolPicker;
$('journalSymbolModal').querySelector('[data-symbol-dismiss]').onclick=closeSymbolPicker;
$('journalSymbolMath').onclick=()=>setSymbolKind('symbols');$('journalSymbolEmoji').onclick=()=>setSymbolKind('emoji');$('journalSymbolSearch').oninput=renderSymbolGrid;
$('journalSymbolModal').addEventListener('keydown',e=>{if(e.key==='Escape'){e.preventDefault();e.stopPropagation();closeSymbolPicker();}});
async function markdownAction(cmd){
 switch(cmd){
 case 'h1':return insertMarkdown('# ','','標題',true);
 case 'h2':return insertMarkdown('## ','','標題',true);
 case 'h3':return insertMarkdown('### ','','標題',true);
 case 'bold':return insertMarkdown('**','**','粗體文字');
 case 'italic':return insertMarkdown('*','*','斜體文字');
 case 'strike':return insertMarkdown('~~','~~','刪除線文字');
 case 'quote':return insertMarkdown('> ','','引用文字',true);
 case 'ul':return insertMarkdown('- ','','項目',true);
 case 'ol':return insertMarkdown('1. ','','項目',true);
 case 'code':return insertMarkdown('`','`','程式碼');
 case 'hr':return insertBlock('\n---\n');
 case 'indent':return indentSelection(false);
 case 'outdent':return indentSelection(true);
 case 'table':return insertBlock('\n| 欄位一 | 欄位二 |\n| --- | --- |\n| 內容 | 內容 |\n');
 case 'link':case 'image':{
  const raw=await dialog({title:cmd==='image'?'插入網路圖片':'插入連結',message:'請貼上 http 或 https 網址',value:'',confirmText:'插入',validate:v=>!safeHttpUrl(v)?'請輸入有效的 http/https 網址。':null});
  if(raw===null)return;const url=safeHttpUrl(raw);
  return insertMarkdown(cmd==='image'?'![':'[',']('+url+')',cmd==='image'?'圖片說明':'連結文字');
 }
 case 'youtube':{
  const raw=await dialog({title:'嵌入 YouTube 影片',message:'貼上公開 YouTube 網址（watch、shorts 或 youtu.be）',value:'',confirmText:'插入',validate:v=>{const url=safeHttpUrl(v);return !url||!/(^|\.)youtube\.com$|(^|\.)youtu\.be$|(^|\.)youtube-nocookie\.com$/.test(new URL(url).hostname)?'請輸入有效的 YouTube 網址。':null;}});if(raw===null)return;
  const url=safeHttpUrl(raw);if(!url||!/(^|\.)youtube\.com$|(^|\.)youtu\.be$|(^|\.)youtube-nocookie\.com$/.test(new URL(url).hostname))return say('請輸入有效的 YouTube 網址。',true);
  return insertBlock('\n@[YouTube]('+url+')\n');
 }
 case 'symbols':return openSymbolPicker('symbols');
 case 'emoji':return openSymbolPicker('emoji');
 case 'pdf':{openMediaModal('library');$('mediaKind').value='file';refreshMedia();return;}
 case 'upload':{openMediaModal('upload');return;}
 case 'library':{openMediaModal('library');return;}
 }
}
for(const b of document.querySelectorAll('[data-md-command]')){
 b.addEventListener('mousedown',e=>e.preventDefault()); // Preserve selection.
 b.addEventListener('click',()=>markdownAction(b.dataset.mdCommand));
}
$('dBody').addEventListener('keydown',e=>{
 if(e.key==='Tab'&&!e.ctrlKey&&!e.altKey&&!e.metaKey){e.preventDefault();indentSelection(e.shiftKey);return;}
 if((e.ctrlKey||e.metaKey)&&!e.altKey&&['b','i'].includes(e.key.toLowerCase())){
  e.preventDefault();markdownAction(e.key.toLowerCase()==='b'?'bold':'italic');
 }
});

// Media stays in the project folder; Markdown stores only a stable relative URL.
let mediaGeneration=0,uploading=false,editorGeneration=0;
const mediaStatus=(msg,bad=false)=>{const box=$('mediaStatus');$('mediaStatusText').textContent=msg;box.className='journal-media-notice small mt-1 '+(bad?'text-danger':'text-secondary');box.hidden=false;};
$('mediaStatusClose').addEventListener('click',()=>{$('mediaStatus').hidden=true;});
async function mediaFetch(path,options){const res=await fetch('/api/journal-media'+path,options);let data;try{data=await res.json();}catch{throw Error('媒體 API 回應異常 ('+res.status+')');}if(!res.ok)throw Error(typeof data.detail==='string'?data.detail:'媒體操作失敗');return data;}
function insertMedia(f){const el=$('dBody');const name=f.display_name.replace(/[\\\[\]\r\n]/g,'_');const url=f.url.replace(/[()]/g,c=>c==='('? '%28':'%29');const md=f.name.toLowerCase().endsWith('.pdf')?'@[PDF]('+url+')':(f.kind==='image'||f.kind==='video'?'!':'')+'['+name+']('+url+')';const start=el.selectionStart??el.value.length,end=el.selectionEnd??start;const text='\n'+md+'\n';if(el.value.length-(end-start)+text.length>100000)throw Error('日記內文超過字數上限');if(editorMode==='preview')setMode('split');el.setRangeText(text,start,end,'end');markDirty();schedulePreview();el.focus();}
// Compact media controls: icon-only buttons with native hover tips and accessible labels.
function mediaIconButton(icon,label,handler,style='secondary'){
 const button=document.createElement('button');button.type='button';
 button.className='btn btn-sm btn-outline-'+style+' journal-media-icon-btn';
 button.title=label;button.setAttribute('aria-label',label);
 const glyph=document.createElement('i');glyph.className='bi bi-'+icon;
 glyph.setAttribute('aria-hidden','true');button.append(glyph);
 button.addEventListener('click',handler);return button;
}
async function refreshMedia(){
 const g=++mediaGeneration;
 try{
  const data=await mediaFetch('?'+new URLSearchParams({keyword:val('mediaSearch'),kind:val('mediaKind'),unused:$('mediaUnused').checked?'true':'false'}));
  if(g!==mediaGeneration)return;
  const box=$('mediaFiles');box.replaceChildren();
  for(const f of data.items){
   const row=C.el('div',undefined,'journal-media-file-row d-flex align-items-center gap-2 border rounded p-2');
   if(f.kind==='image'){
    const img=document.createElement('img');img.src=f.url;img.alt='';img.loading='lazy';
    img.style.cssText='width:64px;height:48px;object-fit:contain';row.append(img);
   }
   const info=C.el('div',undefined,'journal-media-file-info flex-grow-1 text-break');
   const a=C.el('a',f.display_name);a.href=f.url;a.target='_blank';a.rel='noopener';
   info.append(a,C.el('div',`${f.kind} · ${(f.size/1024/1024).toFixed(2)} MB`,'small text-secondary'));
   const actions=C.el('div',undefined,'journal-media-file-actions d-flex flex-wrap gap-1');
   actions.append(
    mediaIconButton(f.locked?'lock-fill':'unlock',f.locked?'解鎖檔案':'上鎖檔案',async()=>{
     try{
      await mediaFetch('/lock/'+encodeURIComponent(f.name),{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify({locked:!f.locked})});
      invalidateCleanupPreview();refreshMedia();
     }catch(e){mediaStatus(e.message,true);}
    },f.locked?'warning':'secondary'),
    mediaIconButton('box-arrow-in-down','插入日記',()=>{
     try{insertMedia(f);closeMediaModal();}catch(e){mediaStatus(e.message,true);}
    }),
    mediaIconButton('link-45deg','查看日記引用',async()=>{
     try{
      const data=await mediaFetch('/references/'+encodeURIComponent(f.name));const area=$('mediaRefs');
      area.replaceChildren(C.el('strong',f.display_name+'：'+data.items.length+' 篇日記'));
      for(const j of data.items){const a=C.el('a',j.journal_date+'｜'+j.title);a.href='/paper-journal?'+new URLSearchParams({id:j.id});a.target='_blank';a.rel='noopener';area.append(a);}
      if(!data.items.length)area.append(C.el('span','目前無已儲存日記引用。','text-secondary'));
     }catch(e){mediaStatus(e.message,true);}
    }),
    mediaIconButton('pencil-square','修改顯示名稱',async()=>{
     const name=await dialog({title:'修改顯示名稱',message:'只會變更檔案庫顯示名稱，不影響檔案網址及日記引用。',value:f.display_name,confirmText:'儲存',validate:v=>!v?'名稱不可空白':null});
     if(name===null||name===f.display_name)return;
     try{await mediaFetch('/rename/'+encodeURIComponent(f.name),{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify({display_name:name})});refreshMedia();}
     catch(e){mediaStatus(e.message,true);}
    }),
    mediaIconButton('trash3','刪除檔案',async()=>{
     if(f.locked)return mediaStatus('此檔案已上鎖，請先解鎖。',true);
     if(dirty)return mediaStatus('請先儲存或放棄目前日記修改再刪除檔案。',true);
     if(await dialog({title:'永久刪除檔案？',message:'確定刪除「'+f.display_name+'」？若仍有日記引用，系統會拒絕刪除。',confirmText:'刪除檔案',danger:true})!==true)return;
     try{await mediaFetch('/files/'+encodeURIComponent(f.name),{method:'DELETE'});$('mediaRefs').replaceChildren();invalidateCleanupPreview();refreshMedia();}
     catch(e){mediaStatus(e.message,true);}
    },'danger')
   );
   row.append(info,actions);box.append(row);
  }
  if(!data.items.length)box.append(C.el('span','沒有符合條件的檔案','small text-secondary'));
 }catch(e){if(g===mediaGeneration)mediaStatus(e.message,true);}
}
// Cleanup always requires a fresh server-side reference scan and an explicit final confirmation.
let cleanupNames=[];
function invalidateCleanupPreview(){cleanupNames=[];$('mediaCleanupPreview').hidden=true;}
$('mediaCleanupCancel').onclick=invalidateCleanupPreview;
$('mediaCleanupOpen').onclick=async()=>{
 if(dirty||saving||uploading||saveTask)return mediaStatus('請先儲存日記並等待上傳完成，再執行媒體清理。',true);
 const button=$('mediaCleanupOpen');button.disabled=true;
 try{
  const data=await mediaFetch('/cleanup-preview');
  cleanupNames=data.items.map(f=>f.name);
  $('mediaCleanupSummary').textContent=`共 ${data.total_count} 個檔案，${data.used_count} 個被日記引用、${data.locked_count} 個已上鎖；可清理 ${cleanupNames.length} 個。剛上傳但尚未儲存至日記的檔案，也會視為未引用。`;
  const area=$('mediaCleanupItems');area.replaceChildren();
  for(const f of data.items){const row=C.el('div',undefined,'d-flex align-items-center justify-content-between gap-2 border-bottom py-1');row.append(C.el('span',f.display_name,'text-break small'),C.el('span',(f.size/1024/1024).toFixed(2)+' MB','small text-secondary text-nowrap'));area.append(row);}
  if(!cleanupNames.length)area.append(C.el('span','目前沒有可清理的檔案。','small text-secondary'));
  $('mediaCleanupConfirm').disabled=!cleanupNames.length;
  $('mediaCleanupPreview').hidden=false;
 }catch(e){invalidateCleanupPreview();mediaStatus(e.message,true);}
 finally{button.disabled=false;}
};
$('mediaCleanupConfirm').onclick=async()=>{
 if(dirty||saving||uploading||saveTask)return mediaStatus('請先儲存日記並等待上傳完成，再執行媒體清理。',true);
 if(!cleanupNames.length)return;
 const selected=[...cleanupNames];
 const consent=await dialog({title:'確認永久清理媒體庫？',message:`將永久刪除 ${selected.length} 個未引用、未上鎖檔案，無法復原。此操作只檢查已儲存的日記；其他位置未紀錄的外部引用不會被辨識。確定繼續嗎？`,confirmText:'確認永久刪除',danger:true});
 if(consent!==true)return;
 const btn=$('mediaCleanupConfirm');btn.disabled=true;
 try{
  const result=await mediaFetch('/cleanup',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({names:selected})});
  invalidateCleanupPreview();$('mediaRefs').replaceChildren();mediaStatus(`已清理 ${result.count} 個未使用檔案。`);await refreshMedia();
 }catch(e){invalidateCleanupPreview();mediaStatus('清理未完成：'+e.message,true);}
 finally{btn.disabled=false;}
};
// Media tools share one accessible in-page dialog, outside the journal form.
let mediaReturnFocus=null;
function closeMediaModal(){
 const root=$('mediaModal');if(root.hidden)return;
 root.hidden=true;root.setAttribute('aria-hidden','true');
 document.querySelector('[data-md-command="upload"]').setAttribute('aria-expanded','false');
 document.querySelector('[data-md-command="library"]').setAttribute('aria-expanded','false');
 document.body.classList.remove('journal-media-modal-open');
 const previous=mediaReturnFocus;mediaReturnFocus=null;
 if(previous?.isConnected&&previous.focus)previous.focus({preventScroll:true});
}
function openMediaModal(section){
 const root=$('mediaModal'),isUpload=section==='upload';
 if(root.hidden)mediaReturnFocus=document.activeElement;
 $('mediaUploadArea').hidden=!isUpload;
 $('mediaLibrary').hidden=isUpload;
 document.querySelector('[data-md-command="upload"]').setAttribute('aria-expanded',String(isUpload));
 document.querySelector('[data-md-command="library"]').setAttribute('aria-expanded',String(!isUpload));
 $('mediaModalTitle').textContent=isUpload?'本機檔案上傳':'專案檔案庫';
 $('mediaModalIcon').className='bi '+(isUpload?'bi-cloud-arrow-up':'bi-folder2-open');
 $('mediaStatus').hidden=true;
 root.hidden=false;root.setAttribute('aria-hidden','false');
 document.body.classList.add('journal-media-modal-open');
 if(isUpload)$('mediaUpload').focus();
 else{invalidateCleanupPreview();$('mediaSearch').focus();refreshMedia();}
}
$('mediaModalClose').onclick=closeMediaModal;
$('mediaModal').querySelector('[data-media-dismiss]').addEventListener('click',closeMediaModal);
$('mediaModal').addEventListener('keydown',e=>{
 if(e.key==='Escape'&&$('journalModal').hidden){e.preventDefault();e.stopPropagation();closeMediaModal();return;}
 if(e.key!=='Tab')return;
 const controls=[...$('mediaModal').querySelectorAll('button:not([disabled]),input:not([disabled]),select:not([disabled]),a[href]')]
  .filter(el=>!el.closest('[hidden]')&&el.getClientRects().length);
 if(!controls.length)return;
 const first=controls[0],last=controls[controls.length-1];
 if(e.shiftKey&&document.activeElement===first){e.preventDefault();last.focus();}
 else if(!e.shiftKey&&document.activeElement===last){e.preventDefault();first.focus();}
});
$('mediaRefresh').onclick=refreshMedia;$('mediaSearch').oninput=refreshMedia;$('mediaKind').onchange=refreshMedia;$('mediaUnused').onchange=refreshMedia;
// Paste bitmap contents directly into the current caret position using the existing media API.
// A unique textual placeholder tracks the insertion even if the user keeps typing.
$('dBody').addEventListener('paste',async e=>{
 const items=[...(e.clipboardData?.items||[])];
 const item=items.find(x=>x.kind==='file'&&x.type.startsWith('image/'));
 if(!item||saving||uploading||$('dEditor').hidden)return;
 const ext={'image/png':'png','image/jpeg':'jpg','image/gif':'gif','image/webp':'webp','image/avif':'avif','image/bmp':'bmp'}[item.type];
 if(!ext)return say('此剪貼簿圖片格式尚不支援，請先另存為 PNG。',true);
 const blob=item.getAsFile();if(!blob)return;
 e.preventDefault();if(editorMode==='preview')setMode('split');
 const el=$('dBody'),generation=editorGeneration;
 const marker='〔圖片上傳中_'+Date.now()+'_'+Math.random().toString(36).slice(2)+'〕';
 const pos=el.selectionStart,end=el.selectionEnd;
 if(el.value.length-(end-pos)+marker.length>100000)return say('日記內文已達 100,000 字上限',true);
 el.setRangeText(marker,pos,end,'end');markDirty();schedulePreview();uploading=true;
 const button=$('mediaUploadBtn');button.disabled=true;
 const replaceMarker=(value)=>{if(generation!==editorGeneration||$('dEditor').hidden)return;
  const at=el.value.indexOf(marker);if(at<0)return;
  if(el.value.length-marker.length+value.length>100000)throw Error('日記內文超過 100,000 字上限');
  const a=el.selectionStart,b=el.selectionEnd;
  el.setRangeText(value,at,at+marker.length,'preserve');
  try{el.setSelectionRange(a>at?a-marker.length+value.length:a,b>at?b-marker.length+value.length:b);}catch{}
  markDirty();schedulePreview();};
 try{
  
  const file=new File([blob],`clipboard_${Date.now()}.${ext}`,{type:item.type});
  const f=await mediaFetch('/upload?'+new URLSearchParams({filename:file.name}),{method:'POST',headers:{'Content-Type':'application/octet-stream'},body:file});
  const name=(f.display_name||'剪貼簿圖片').replace(/[\[\]\\\r\n]/g,'_');
  replaceMarker('!['+name+']('+f.url.replace(/[()]/g,c=>c==='('?'%28':'%29')+')');
  
 }catch(ex){try{replaceMarker('');}catch{}say('圖片貼上失敗：'+(ex.message||String(ex)),true);}
 finally{uploading=false;button.disabled=false;}
});
$('mediaUpload').addEventListener('change',()=>{if(toolbarUploadPending){toolbarUploadPending=false;if($('mediaUpload').files.length)$('mediaUploadBtn').click();}});
$('mediaUploadBtn').onclick=async()=>{if(uploading)return;const files=[...$('mediaUpload').files];if(!files.length)return mediaStatus('請先選擇檔案',true);uploading=true;const g=editorGeneration;$('mediaUploadBtn').disabled=true;let count=0;try{for(const file of files){if(file.size>500*1024*1024)throw Error(file.name+' 超過 500 MB');mediaStatus(`上傳中 ${count+1}/${files.length}：${file.name}`);const f=await mediaFetch('/upload?'+new URLSearchParams({filename:file.name}),{method:'POST',headers:{'Content-Type':'application/octet-stream'},body:file});count++;if(g===editorGeneration&&!$('dEditor').hidden)insertMedia(f);}invalidateCleanupPreview();mediaStatus(`已上傳 ${count} 個檔案；可從檔案庫重複引用。`);$('mediaUpload').value='';}catch(e){mediaStatus(`已上傳 ${count} 個；${e.message}`,true);}finally{uploading=false;$('mediaUploadBtn').disabled=false;if(!$('mediaLibrary').hidden)refreshMedia();}};
function editor(j=null,prefill=false){
 cancelAutosave();editorGeneration++;editing=j;showView('editor');
 tags=[...(j?.tags||[])];$('dTagInput').value='';renderTags();
 $('dEditHeading').textContent=j?'編輯日記 #'+j.id:'新增日記';
 $('dTitle').value=j?.title||'';$('dDate').value=j?.journal_date||today();$('dBody').value=j?.body||'';
 linked=(j?.links||[]).map(normalize);$('dDelete').hidden=!j;
 invalidatePreview();setMode('write');
 if(prefill&&!j){let k=val('dTrade')?'trade':val('dRun')?'run':val('dAccount')?'account':val('dHistory')?'date':null;if(k){let id={trade:'dTrade',run:'dRun',account:'dAccount'}[k];linked.push(k==='date'?{kind:k,target_id:null,historical_date:val('dHistory'),label:'歷史日期 '+val('dHistory')}:{kind:k,target_id:Number(val(id)),historical_date:null,label:optText(id)});}}
 dirty=false;editRevision=0;autosaveBlocked=false;renderLinks();
 autosaveStatus('自動儲存已啟用 · 約每 3 分鐘儲存');$('dTitle').focus();
}
for(const id of ['dTitle','dDate'])$(id).oninput=markDirty;
$('dBody').oninput=()=>{markDirty();schedulePreview();};
function journalPayload(){
 return {title:val('dTitle').trim(),body:val('dBody'),journal_date:val('dDate'),tags:[...tags],links:linked.map(({label,...x})=>x),expected_updated_at:editing?.updated_at||null};
}
async function saveJournal(manual){
 if($('dEditor').hidden)return false;
 cancelAutosave();
 if(uploading){if(manual)say('圖片或附件仍在上傳，完成後才能儲存。',true);autosaveStatus('等待上傳完成','pending');return false;}
 if(!val('dTitle').trim()||!val('dDate')){
  autosaveStatus('請填寫日記標題及日期後再儲存','pending');
  if(manual)say('請填寫日記標題及日期。',true);
  return false;
 }
 if(manual&&!addTag())return false;
 if(saveTask){
  if(!manual)return false;
  await saveTask;
  if(!dirty)return true;
 }
 if(!dirty&&editing){if(manual){autosaveStatus('所有變更皆已儲存','saved');}return true;}
 if(autosaveBlocked&&!manual)return false;
 const payload=journalPayload(),revision=editRevision,viewGeneration=editorGeneration,oldId=editing?.id;
 saving=true;$('dSave').disabled=true;autosaveStatus(manual?'正在儲存…':'正在自動儲存…','saving');
 const task=(async()=>{
  try{
   const j=await api(oldId?'/'+oldId:'',oldId?'PUT':'POST',payload);
   if(viewGeneration!==editorGeneration)return true;
   editing=j;reading=j;$('dDelete').hidden=false;
   $('dEditHeading').textContent='編輯日記 #'+j.id;
   if(revision===editRevision){dirty=false;autosaveStatus('已儲存 · '+new Date().toLocaleTimeString('zh-TW',{hour:'2-digit',minute:'2-digit'}),'saved');}
   else{dirty=true;autosaveStatus('編輯期間又有新變更，準備再次儲存…','pending');}
   
   // Refresh tag suggestions after a save, without replacing the save status with a list notification.
   refreshTags().catch(err);
   return true;
  }catch(e){
   if(viewGeneration===editorGeneration){dirty=true;autosaveBlocked=true;autosaveStatus('儲存失敗 · 請按「儲存日記」重試','error');err(e);}
   return false;
  }finally{
   saving=false;$('dSave').disabled=false;
  }
 })();
 saveTask=task;
 const ok=await task;
 if(saveTask===task)saveTask=null;
 if(ok&&dirty&&viewGeneration===editorGeneration)scheduleAutosave();
 return ok;
}
$('dNew').onclick=async()=>{if(await guard()){reading=null;editor(null,true);}};
async function returnToJournal(){
 if(uploading)return say('請先等待上傳完成。',true);
 if(saving)return say('日記正在儲存，請完成後再離開。',true);
 if(!await guard())return;
 dirty=false;cancelAutosave();
 if(editing)await openJournal(editing.id);
 else if(reading)await openJournal(reading.id);
 else showList();
}
$('dCancel').onclick=returnToJournal;
$('dReturn').onclick=returnToJournal;
$('dForm').onsubmit=async e=>{e.preventDefault();await saveJournal(true);};
$('dDelete').onclick=async()=>{if(saving||uploading||!editing)return;if(await dialog({title:'刪除這篇日記？',message:'日記及其關聯連結將刪除，交易紀錄本身會保留。',confirmText:'刪除日記',danger:true})!==true)return;saving=true;$('dDelete').disabled=true;try{await api('/'+editing.id+'?'+new URLSearchParams({expected_updated_at:editing.updated_at}),'DELETE');showList();await refreshTags();await fetchPage(0);}catch(e){err(e);}finally{saving=false;$('dDelete').disabled=false;}};
// Print-ready PDF export. The browser is responsible for the final "Save as PDF" dialog.
let exportQueue=[],exportIndex=0,exportBusy=false,pdfPreviousFocus=null;
function escapePrintText(value){return String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function openPdfDialog(ids){
 if(!ids.length)return;
 exportQueue=[...ids];exportIndex=0;
 $('journalPdfCount').textContent=`已選擇 ${ids.length} 篇日記。`;
 const one=ids.length===1;for(const option of document.querySelectorAll('[data-pdf-multi]'))option.hidden=one; $('journalPdfSingle').hidden=!one;
 $('journalPdfProgress').textContent='';
 document.querySelector('input[name="journalPdfMode"][value="merged"]').checked=true;
 $('journalPdfAction').textContent='開啟列印預覽';$('journalPdfAction').disabled=false;
 pdfPreviousFocus=document.activeElement;
 $('journalPdfModal').hidden=false;$('journalPdfModal').setAttribute('aria-hidden','false');
 $('journalPdfAction').focus();
}
function closePdfDialog(){if(exportBusy)return;$('journalPdfModal').hidden=true;$('journalPdfModal').setAttribute('aria-hidden','true');if(pdfPreviousFocus?.isConnected)pdfPreviousFocus.focus({preventScroll:true});}
$('journalPdfClose').onclick=closePdfDialog;$('journalPdfCancel').onclick=closePdfDialog;
document.querySelector('[data-pdf-dismiss]').onclick=closePdfDialog;
document.addEventListener('keydown',e=>{if(e.key==='Escape'&&!$('journalPdfModal').hidden){e.preventDefault();closePdfDialog();}});
$('dBatchExport').onclick=()=>openPdfDialog([...selectedJournalIds]);
$('dReaderExport').onclick=()=>{if(reading)openPdfDialog([reading.id]);};
document.querySelectorAll('input[name="journalPdfMode"]').forEach(input=>input.addEventListener('change',()=>{exportIndex=0;$('journalPdfAction').textContent='開啟列印預覽';$('journalPdfAction').disabled=false;$('journalPdfProgress').textContent='';}));
function printWindowMarkup(documents){
 const sections=documents.map(j=>`<section class="print-journal"><h1 class="print-title">${escapePrintText(j.title)}</h1><p class="print-date">日記日期：${escapePrintText(j.journal_date)}</p><article class="journal-preview">${j.html}</article></section>`).join('');
 return `<!doctype html><html lang="zh-Hant"><head><meta charset="utf-8"><title>交易日記列印</title><style>
 @page{size:A4;margin:17mm 15mm}body{font-family:"Microsoft JhengHei","Noto Sans CJK TC",Arial,sans-serif;color:#1f2937;font-size:11pt;line-height:1.7}h1,h2,h3,h4{page-break-after:avoid;break-after:avoid-page}h1{font-size:21pt}h2{font-size:17pt}h3{font-size:14pt}.print-journal+.print-journal{break-before:page}.print-title{font-size:23pt;border-bottom:1px solid #cbd5e1;padding-bottom:8pt}.print-date{color:#64748b;font-size:9pt}.journal-preview img,.journal-preview video{max-width:100%;height:auto}.journal-preview img{break-inside:avoid}.journal-print-pdf-pages{break-before:page}.journal-print-pdf-page{display:block;max-width:100%;width:auto;height:auto;margin:0 auto 8pt;break-inside:avoid;page-break-inside:avoid}.journal-preview iframe{display:none}.journal-preview table{border-collapse:collapse;width:100%;font-size:9pt}.journal-preview td,.journal-preview th{border:1px solid #cbd5e1;padding:5px}.journal-preview pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#f1f5f9;padding:10px}.journal-preview blockquote{border-left:3px solid #94a3b8;padding-left:12px}.journal-preview a{overflow-wrap:anywhere}.journal-preview video{display:none}.print-hint{display:none}@media screen{body{max-width:900px;margin:35px auto;padding:0 20px}.print-hint{display:block;padding:10px;background:#eff6ff;border:1px solid #bfdbfe;border-radius:7px}}@media print{.print-journal{page-break-inside:auto}}
 </style></head><body><div class="print-hint">請在瀏覽器列印選單選擇「另存為 PDF」。公開影片只會保留連結，無法印出影片畫面。</div>${sections}</body></html>`;
}
function convertPrintableEmbeds(html){
 const div=document.createElement('div');div.innerHTML=html;
 for(const pdf of div.querySelectorAll('.journal-pdf-embed')){const link=pdf.querySelector('a[href]');const p=document.createElement('div');p.className='journal-print-pdf';p.dataset.pdfUrl=pdf.dataset.pdfUrl||'';p.textContent=link?.textContent||'PDF 附件';pdf.replaceWith(p);}
 for(const frame of div.querySelectorAll('iframe')){const a=document.createElement('a');try{const u=new URL(frame.src,location.href);if(['www.youtube-nocookie.com','www.youtube.com','youtube.com'].includes(u.hostname)){const id=u.pathname.split('/').filter(Boolean).pop();a.href='https://www.youtube.com/watch?v='+encodeURIComponent(id);a.textContent='YouTube 影片：'+a.href;}else{a.href=u.href;a.textContent='外部影片：'+u.href;}}catch{a.textContent='外部影片';}frame.replaceWith(a);}
 for(const video of div.querySelectorAll('video')){const a=document.createElement('a');a.href=video.currentSrc||video.getAttribute('src')||'#';a.textContent='影片附件：'+a.href;video.replaceWith(a);}
 return div.innerHTML;
}
async function expandPrintablePdfs(tab){
 let totalPages=0;
 for(const block of [...tab.document.querySelectorAll('.journal-print-pdf')]){
  const raw=block.dataset.pdfUrl;
  const prefix='/api/journal-media/files/';
  if(!raw.startsWith(prefix))throw Error('PDF 附件路徑不正確');
  const name=decodeURIComponent(raw.slice(prefix.length));
  const response=await fetch('/api/journal-media/pdf-pages/'+encodeURIComponent(name));
  const data=await response.json();
  if(!response.ok)throw Error(data.detail||'無法讀取 PDF 頁數');
  if(data.pages>60)throw Error('PDF「'+name+'」共有 '+data.pages+' 頁，超過 60 頁列印上限；請分割 PDF 後再嵌入。');
  totalPages+=data.pages;if(totalPages>80)throw Error('本次匯出的 PDF 附件合計超過 80 頁，請減少選取的日記後再試。');
  const container=tab.document.createElement('section');container.className='journal-print-pdf-pages';
  const title=tab.document.createElement('h3');title.textContent='PDF 附件：'+name+'（'+data.pages+' 頁）';container.append(title);
  for(let i=0;i<data.pages;i++){
   const img=tab.document.createElement('img');img.src='/api/journal-media/pdf-pages/'+encodeURIComponent(name)+'/'+i;img.alt='PDF 第 '+(i+1)+' 頁';img.className='journal-print-pdf-page';
   container.append(img);
  }
  block.replaceWith(container);
 }
}
async function loadPrintableJournal(id){
 const j=await api('/'+encodeURIComponent(id));
 const rendered=await api('/preview','POST',{body:j.body});
 return {...j,html:convertPrintableEmbeds(rendered.html)};
}
$('journalPdfAction').onclick=async()=>{
 if(exportBusy)return;
 const mode=exportQueue.length===1?'merged':(document.querySelector('input[name="journalPdfMode"]:checked')?.value||'merged');
 const ids=mode==='merged'?exportQueue:exportQueue.slice(exportIndex,exportIndex+1);
 if(!ids.length){$('journalPdfProgress').textContent='所有日記已開啟完畢。';return;}
 // Create immediately in a user gesture; otherwise the browser will block it after fetch.
 const printTab=window.open('','_blank');
 if(!printTab){$('journalPdfProgress').textContent='瀏覽器封鎖了列印視窗，請允許此網站開啟彈出視窗。';return;}
 printTab.document.write('<!doctype html><html lang="zh-Hant"><meta charset="utf-8"><title>正在準備日記列印…</title><body><p>正在載入日記…</p></body></html>');printTab.document.close();
 exportBusy=true;$('journalPdfAction').disabled=true;
 try{
  const journals=[];for(const id of ids)journals.push(await loadPrintableJournal(id));
  printTab.document.open();printTab.document.write(printWindowMarkup(journals));printTab.document.close();
  await expandPrintablePdfs(printTab);
  printTab.focus();
  // Do not print an incomplete PDF attachment if an image is still loading or failed.
  const imgs=[...printTab.document.images];
  const loaded=Promise.all(imgs.map(img=>{
   if(img.complete)return img.naturalWidth>0?Promise.resolve():Promise.reject(Error('PDF 列印圖片載入失敗'));
   return new Promise((done,fail)=>{img.onload=done;img.onerror=()=>fail(Error('PDF 列印圖片載入失敗'));});
  }));
  let timer;
  try{await Promise.race([loaded,new Promise((_,fail)=>{timer=setTimeout(()=>fail(Error('PDF 附件圖片尚未完全載入，請稍後再試或減少 PDF 頁數')),45000);})]);}
  finally{clearTimeout(timer);}
  if(!printTab.closed)printTab.print();
  if(mode==='separate'){
   exportIndex++;
   $('journalPdfProgress').textContent=`已開啟 ${exportIndex} / ${exportQueue.length} 篇；每篇請分別選「另存為 PDF」。`;
   $('journalPdfAction').textContent=exportIndex<exportQueue.length?'開啟下一篇':'已全部開啟';
  }else $('journalPdfProgress').textContent='已開啟合併列印頁；請選「另存為 PDF」。';
 }catch(e){if(!printTab.closed)printTab.close();$('journalPdfProgress').textContent='準備 PDF 列印失敗：'+(e.message||String(e));}
 finally{exportBusy=false;$('journalPdfAction').disabled=mode==='separate'&&exportIndex>=exportQueue.length;}
};
function updateExportButton(){const b=$('dBatchExport');b.disabled=selectedJournalIds.size===0;b.textContent='匯出選取（'+selectedJournalIds.size+'）';}
function render(items){const box=$('dResults');box.replaceChildren();if(!items.length)box.append(C.el('p','沒有符合條件的日記。可按「新增日記」開始記錄。','text-secondary'));for(const j of items){const row=C.el('article',undefined,'journal-list-row');const pick=document.createElement('input');pick.type='checkbox';pick.className='form-check-input journal-list-select';pick.checked=selectedJournalIds.has(j.id);pick.setAttribute('aria-label','選取日記：'+j.title);pick.addEventListener('change',()=>{if(pick.checked){if(selectedJournalIds.size>=50){pick.checked=false;return say('單次最多可匯出 50 篇日記。',true);}selectedJournalIds.add(j.id);}else selectedJournalIds.delete(j.id);updateExportButton();});const title=C.btn(j.title,()=>openJournal(j.id),'btn btn-link journal-list-title p-0 text-decoration-none');title.setAttribute('aria-label','閱讀日記：'+j.title);row.append(pick,title,C.el('time',j.journal_date,'journal-list-date text-secondary'));row.lastChild.dateTime=j.journal_date;box.append(row);}updateExportButton();}
async function fetchPage(n){const g=++generation,q=new URLSearchParams(query||filters());q.set('offset',n);$('dPrev').disabled=$('dNext').disabled=true;try{const data=await api('?'+q);if(g!==generation)return;offset=n;more=data.has_more;render(data.items);$('journalMsg').hidden=true;}catch(e){if(g===generation)err(e);}finally{if(g===generation){$('dPrev').disabled=offset===0;$('dNext').disabled=!more;}}}
$('dSearch').onsubmit=e=>{e.preventDefault();if(val('dStart')&&val('dEnd')&&val('dStart')>val('dEnd'))return say('起始日期不能晚於結束日期。',true);query=filters();fetchPage(0);};$('dClear').onclick=()=>{for(const id of ['dAccount','dHistory','dStart','dEnd','dKeyword','dTag'])$(id).value='';$('dSort').value='desc';loadRuns('d').catch(err);query=filters();fetchPage(0);};$('dSort').onchange=()=>{query=filters();fetchPage(0);};$('dTag').onchange=()=>{query=filters();fetchPage(0);};$('dAccount').onchange=()=>loadRuns('d').catch(err);$('dRun').onchange=()=>loadTrades('d').catch(err);$('dPrev').onclick=()=>{if(offset)fetchPage(Math.max(0,offset-25));};$('dNext').onclick=()=>{if(more)fetchPage(offset+25);};
// Even uninterrupted typing gets a checkpoint. Browser unload still warns while changes are pending.
setInterval(()=>{if(dirty&&!saving&&!uploading&&!autosaveBlocked&&!$('dEditor').hidden)saveJournal(false).catch(err);},180000);
document.addEventListener('visibilitychange',()=>{if(document.hidden&&dirty&&!saving&&!uploading&&!autosaveBlocked&&!$('dEditor').hidden)saveJournal(false).catch(err);});
window.addEventListener('beforeunload',e=>{if(dirty||uploading){e.preventDefault();e.returnValue='';}});
(async()=>{try{accounts=await C.api('accounts');await refreshTags();for(const p of ['d','l'])C.options($(p+'Account'),accounts.map(a=>[a.id,a.name]),p==='d'?'全部帳號':'選擇帳號');const aid=q0.get('account_id');if(aid&&accounts.some(a=>String(a.id)===aid)){$('dAccount').value=aid;$('lAccount').value=aid;}await loadRuns('d',q0.get('run_id'),q0.get('trade_id'));await loadRuns('l');if(q0.get('history_date'))$('dHistory').value=q0.get('history_date');toggleLink();query=filters();if(q0.get('link_kind'))query.set('link_kind',q0.get('link_kind'));await fetchPage(0);if(q0.get('id'))await openJournal(encodeURIComponent(q0.get('id')));}catch(e){err(e);}finally{initializing=false;}})();
})();
