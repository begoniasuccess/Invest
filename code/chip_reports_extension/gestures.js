"use strict";
// No timer when idle. Send a signal only, never page data.
const attached=new WeakSet();
let settle;
let moving=false;
function manual(event){
  if(event.isTrusted&&chrome.runtime?.id)chrome.runtime.sendMessage({type:"chart-manual"}).catch(()=>{});
}
document.addEventListener("pointerdown",manual,true);
document.addEventListener("visibilitychange",event=>{if(document.hidden){manual(event);start()}else signal()});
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
    if(!doc)return false;
    if(attached.has(doc))return true;
    attached.add(doc);
    for(const type of ["pointerdown","wheel","keydown"])doc.addEventListener(type,manual,true);
    doc.addEventListener("pointerdown",start,true);
    doc.addEventListener("keydown",start,true);
    for(const event of ["pointercancel","pointerup","wheel","keyup"])doc.addEventListener(event,signal,{capture:true,passive:true});
    return true;
  }catch{/* Cross-origin frames are not supported. */}
}
chrome.runtime.onMessage.addListener((msg,sender,reply)=>{
  if(sender.id===chrome.runtime.id&&msg?.type==="check-chart")
    reply(location.pathname==="/chips-report"&&attach()===true);
});
window.addEventListener("pagehide",start);
window.addEventListener("pageshow",signal);
document.addEventListener("pointerup",()=>{if(moving)signal()},true);
document.addEventListener("click",signal,true);
document.addEventListener("keydown",start,true);
document.addEventListener("keyup",signal,true);
document.addEventListener("load",e=>{if(e.target.tagName==="IFRAME"){attach();signal()}},true);
document.addEventListener("change",()=>{attach();signal()},true);
window.addEventListener("resize",signal);
attach();
