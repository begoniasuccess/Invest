"use strict";
importScripts("format.js");
async function download({url,report,stamp}){
  const filename="Invest-Chips-Reports/"+report+"/"+report+"-"+stamp+".json";
  const id=await chrome.downloads.download({url,filename,saveAs:false,conflictAction:"uniquify"});
  for(let n=0;n<90;n++){
    const [file]=await chrome.downloads.search({id});
    if(file?.state==="complete")return true;
    if(!file||file.state==="interrupted")break;
    await new Promise(resolve=>setTimeout(resolve,500));
  }
  return false;
}
chrome.runtime.onMessage.addListener((msg,sender,reply)=>{
  if(sender.id!==chrome.runtime.id||sender.url!==chrome.runtime.getURL("devtools.html")||
    !reports.includes(msg?.report)||!Number.isSafeInteger(msg.stamp)||
    typeof msg.url!=="string"||!msg.url.startsWith("blob:"+chrome.runtime.getURL("")))return;
  download(msg).then(reply,()=>reply(false));
  return true;
});
