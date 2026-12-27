"use strict";
importScripts("format.js");
async function download({url,report,stamp}){
  const filename="Invest-Chips-Reports/"+report+"/"+report+"-"+stamp+".json";
  const id=await chrome.downloads.download({url,filename,saveAs:false,conflictAction:"uniquify"});
  for(let n=0;n<90;n++){
    const [file]=await chrome.downloads.search({id});
    if(file?.state==="complete"){notifyImport();return true}
    if(!file||file.state==="interrupted")break;
    await new Promise(resolve=>setTimeout(resolve,500));
  }
  return false;
}
chrome.runtime.onMessage.addListener((msg,sender,reply)=>{
  if(sender.id!==chrome.runtime.id||sender.url!==chrome.runtime.getURL("devtools.html"))return;
  if(msg?.type==="check-chart"&&Number.isInteger(msg.tabId)){
    chrome.tabs.sendMessage(msg.tabId,{type:"check-chart"},{frameId:0})
      .then(ok=>reply(ok===true),()=>reply(false));
    return true;
  }
  if(!reports.includes(msg?.report)||!Number.isSafeInteger(msg.stamp)||
    typeof msg.url!=="string"||!msg.url.startsWith("blob:"+chrome.runtime.getURL("")))return;
  download(msg).then(reply,()=>reply(false));
  return true;
});
// Keep download acknowledgement independent of import errors (never redownload).
function notifyImport(){
  const status=ok=>{
    if(!ok)chrome.runtime.sendMessage({type:"chips-import-error"}).catch(()=>{});
    chrome.action?.setBadgeText({text:ok?"":"!"});
    chrome.action?.setTitle({title:ok?"Invest · 已處理下載通知":"已下載，請在 Dashboard 檢查或手動匯入"});
  };
  try{
    const port=chrome.runtime.connectNative("local.invest.download");
    let answered=false;
    port.onMessage.addListener(ok=>{answered=true;status(ok===true);port.disconnect()});
    port.onDisconnect.addListener(()=>{void chrome.runtime.lastError;if(!answered)status(false)});
    port.postMessage("chips");
  }catch{status(false)}
}
