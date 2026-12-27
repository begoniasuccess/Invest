"use strict";
// No timer when idle. Send a signal only, never page data.
const attached=new WeakSet();
let settle;
function signal(){
  clearTimeout(settle);
  settle=setTimeout(()=>{
    if(location.pathname==="/chips-report"&&chrome.runtime?.id)
      chrome.runtime.sendMessage({type:"chart-settled"}).catch(()=>{});
  },300);
}
function attach(){
  try{
    const doc=document.querySelector("iframe")?.contentDocument;
    if(!doc||attached.has(doc))return;
    attached.add(doc);
    for(const event of ["pointerup","wheel","keyup"])doc.addEventListener(event,signal,{capture:true,passive:true});
  }catch{/* Cross-origin frames are not supported. */}
}
document.addEventListener("load",e=>{if(e.target.tagName==="IFRAME"){attach();signal()}},true);
document.addEventListener("change",()=>{attach();signal()},true);
window.addEventListener("resize",signal);
attach();
