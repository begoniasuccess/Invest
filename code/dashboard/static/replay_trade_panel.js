(()=>{
'use strict';
const $=id=>document.getElementById(id), C=window.PaperCommon;
const panel=$('ptPanel'), header=$('ptDragHandle'), content=$('ptPanelContent'), show=$('ptPanelShow');
const prefix='investDashboard.paperTrade.panel.';
const tabs=[['ptTabOrder','paperTicket'],['ptTabOpen','paperPositions'],['ptTabOrders','ptOrdersPane'],['ptTabPnl','ptPnlPane']];
const margin=8, minW=340, minH=300, maxW=900, maxH=1000;
let floating=C.read(prefix+'mode')!=='dock'&&(C.read(prefix+'mode')==='float'||window.innerWidth>=768), minimized=false, drag=null, resizing=null;
function pair(key,a,b){try{const p=JSON.parse(C.read(prefix+key));if(p&&Number.isFinite(p[a])&&Number.isFinite(p[b]))return p;}catch{}return null;}
let pos=pair('position','x','y'), size=pair('size','w','h');
if(size&&(size.w<=0||size.h<=0))size=null;
const clamp=(n,lo,hi)=>Math.max(lo,Math.min(n,hi));
function limits(){const w=Math.max(1,Math.min(maxW,window.innerWidth-2*margin)),h=Math.max(1,Math.min(maxH,window.innerHeight-2*margin));return {w,h,minW:Math.min(minW,w),minH:Math.min(minH,h)};}
function applySize(){if(!floating){panel.style.width='';panel.style.height='';return;}const l=limits();panel.style.width=(size?clamp(size.w,l.minW,l.w):Math.min(510,l.w))+'px';panel.style.height=!minimized&&size?clamp(size.h,l.minH,l.h)+'px':'';}
function place(x,y,save=false){if(!floating)return;const w=panel.offsetWidth,h=panel.offsetHeight;const maxX=Math.max(margin,window.innerWidth-w-margin),maxY=Math.max(margin,window.innerHeight-h-margin);pos={x:Math.round(clamp(x,margin,maxX)),y:Math.round(clamp(y,margin,maxY))};panel.style.left=pos.x+'px';panel.style.top=pos.y+'px';panel.style.right='auto';if(save)C.save(prefix+'position',JSON.stringify(pos));}
function fit(){if(floating){applySize();const p=pos||{x:window.innerWidth-panel.offsetWidth-16,y:88};place(p.x,p.y);}}
function mode(){panel.classList.toggle('pt-floating',floating);$('ptDock').textContent=floating?'回到頁面':'浮動';applySize();if(floating)fit();else{panel.style.left='';panel.style.top='';panel.style.right='';}}
function select(id){for(const [tab,pane] of tabs){const on=tab===id;$(tab).setAttribute('aria-selected',String(on));$(tab).tabIndex=on?0:-1;$(pane).hidden=!on;}C.save(prefix+'tab',id);fit();}
for(const [tab] of tabs){$(tab).onclick=()=>select(tab);$(tab).addEventListener('keydown',e=>{const i=tabs.findIndex(t=>t[0]===tab);let n;if(e.key==='ArrowRight')n=(i+1)%tabs.length;else if(e.key==='ArrowLeft')n=(i+tabs.length-1)%tabs.length;else if(e.key==='Home')n=0;else if(e.key==='End')n=tabs.length-1;else return;e.preventDefault();select(tabs[n][0]);$(tabs[n][0]).focus();});}
function minimize(v){minimized=v;content.hidden=v;panel.classList.toggle('pt-minimized',v);$('ptMinimize').textContent=v?'+':'−';$('ptMinimize').setAttribute('aria-expanded',String(!v));$('ptMinimize').title=v?'展開':'最小化';show.setAttribute('aria-expanded',String(!v));fit();}
$('ptDock').onclick=()=>{floating=!floating;C.save(prefix+'mode',floating?'float':'dock');mode();if(!floating)panel.scrollIntoView({block:'nearest'});};
$('ptMinimize').onclick=()=>minimize(!minimized);show.onclick=()=>{minimize(false);if(!floating)panel.scrollIntoView({block:'nearest'});else fit();};
header.addEventListener('pointerdown',e=>{if(!floating||e.button!==0||e.target.closest('button'))return;const r=panel.getBoundingClientRect();drag={id:e.pointerId,dx:e.clientX-r.left,dy:e.clientY-r.top};header.setPointerCapture(e.pointerId);panel.classList.add('pt-dragging');e.preventDefault();});
header.addEventListener('pointermove',e=>{if(drag&&e.pointerId===drag.id)place(e.clientX-drag.dx,e.clientY-drag.dy);});
function end(e){if(!drag||e.pointerId!==drag.id)return;drag=null;panel.classList.remove('pt-dragging');if(pos)C.save(prefix+'position',JSON.stringify(pos));}
for(const event of ['pointerup','pointercancel','lostpointercapture'])header.addEventListener(event,end);
function resizeFrom(r,dx,dy,left){const l=limits();const roomW=left?r.right-margin:window.innerWidth-r.left-margin;const roomH=window.innerHeight-r.top-margin;const w=clamp(r.width+(left?-dx:dx),l.minW,Math.max(l.minW,Math.min(l.w,roomW)));const h=clamp(r.height+dy,l.minH,Math.max(l.minH,Math.min(l.h,roomH)));size={w:Math.round(w),h:Math.round(h)};applySize();place(left?r.right-w:r.left,r.top);}
function saveSize(){if(size)C.save(prefix+'size',JSON.stringify(size));if(pos)C.save(prefix+'position',JSON.stringify(pos));}
for(const [id,left] of [['ptResizeLeft',true],['ptResizeRight',false]]){const handle=$(id);handle.addEventListener('pointerdown',e=>{if(!floating||minimized||e.button!==0)return;resizing={id:e.pointerId,x:e.clientX,y:e.clientY,r:panel.getBoundingClientRect(),left};handle.setPointerCapture(e.pointerId);panel.classList.add('pt-resizing');e.preventDefault();});handle.addEventListener('pointermove',e=>{if(resizing&&e.pointerId===resizing.id)resizeFrom(resizing.r,e.clientX-resizing.x,e.clientY-resizing.y,resizing.left);});for(const event of ['pointerup','pointercancel','lostpointercapture'])handle.addEventListener(event,e=>{if(!resizing||e.pointerId!==resizing.id)return;resizing=null;panel.classList.remove('pt-resizing');saveSize();});handle.addEventListener('keydown',e=>{if(!floating||minimized)return;const d={ArrowLeft:[-20,0],ArrowRight:[20,0],ArrowUp:[0,-20],ArrowDown:[0,20]}[e.key];if(!d)return;e.preventDefault();resizeFrom(panel.getBoundingClientRect(),d[0],d[1],left);saveSize();});}
const settings=panel.querySelector('.pt-account-settings');
if(settings){settings.open=C.read(prefix+'accountSettings')!=='false';settings.addEventListener('toggle',()=>{C.save(prefix+'accountSettings',settings.open);fit();});}
window.addEventListener('resize',fit);if(window.ResizeObserver)new ResizeObserver(fit).observe(panel);
// Ignore old hidden-state preference: the panel can no longer be closed.
panel.hidden=false;C.save(prefix+'visible',true);
select(tabs.some(t=>t[0]===C.read(prefix+'tab'))?C.read(prefix+'tab'):'ptTabOrder');mode();minimize(false);
})();
