"use strict";
// DevTools owns the blob until this worker confirms the matching download.
async function downloadFile({url,prefix,batch}){
    const id=await chrome.downloads.download({url,filename:prefix+batch+".json",saveAs:false,conflictAction:"uniquify"});
    for(let i=0;i<120;i++){
      const [item]=await chrome.downloads.search({id});
      if(item?.state==="complete")return {ok:true};
      if(!item || item.state==="interrupted")throw Error("下載中斷");
      await new Promise(resolve=>setTimeout(resolve,500));
    }
    throw Error("下載逾時");
 }
chrome.runtime.onMessage.addListener((msg,sender,reply)=>{
  if(sender.id!==chrome.runtime.id||sender.url!==chrome.runtime.getURL("devtools.html")||
     msg?.type!=="txExport"||typeof msg.url!=="string"||
     !msg.url.startsWith("blob:"+chrome.runtime.getURL(""))||
     !["invest-tx-inbox-","invest-tx-1m-","invest-tx-day-"].includes(msg.prefix)||
     !Number.isSafeInteger(msg.batch)||!/^\d{13}$/.test(String(msg.batch)))return;
  downloadFile(msg).then(reply,()=>reply({ok:false,reason:"Chrome 下載中斷、逾時或權限不足"}));
  return true;
});
