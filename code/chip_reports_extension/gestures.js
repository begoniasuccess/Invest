"use strict";
// No timer when idle. Send a signal only, never page data.
const attached=new WeakSet();
let settle;
let moving=false;
function start(){
  clearTimeout(settle);
  if(!moving && chrome.runtime?.id)chrome.runtime.sendMessage({type:"chart-moving"}).catch(()=>{});
  moving=true;
}
function signal(){
  start();
  settle=setTimeout(()=>{
    moving=false;
    if(location.pathname==="/chips-report"&&chrome.runtime?.id)
      chrome.runtime.sendMessage({type:"chart-settled"}).catch(()=>{});
  },180);
}
function attach(){
  try{
    const doc=document.querySelector("iframe")?.contentDocument;
    if(!doc||attached.has(doc))return;
    attached.add(doc);
    doc.addEventListener("pointerdown",start,true);
    for(const event of ["pointercancel","pointerup","wheel","keyup"])doc.addEventListener(event,signal,{capture:true,passive:true});
  }catch{/* Cross-origin frames are not supported. */}
}
document.addEventListener("pointerup",()=>{if(moving)signal()},true);
document.addEventListener("click",signal,true);
document.addEventListener("load",e=>{if(e.target.tagName==="IFRAME"){attach();signal()}},true);
document.addEventListener("change",()=>{attach();signal()},true);
window.addEventListener("resize",signal);
attach();
