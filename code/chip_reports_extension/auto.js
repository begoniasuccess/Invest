"use strict";
// Run only on the inspected report. Drag the plot right to expose older bars.
function panHistory(report){
  const valid=()=>location.origin==="https://alpha.futures-ai.com"&&location.pathname==="/chips-report"&&
    !document.hidden&&document.querySelector("h2")?.innerText.trim()===report;
  if(!valid())return false;
  const iframe=document.querySelector("iframe"),w=iframe?.contentWindow,d=iframe?.contentDocument;
  const plot=[...d.querySelectorAll("canvas")].find(c=>c.clientWidth>180);
  if(!plot)return false;
  const rect=plot.getBoundingClientRect(),x=rect.left+rect.width*.2,y=rect.top+rect.height*.4;
  const canvas=d.elementFromPoint(x,y);
  if(canvas?.tagName!=="CANVAS"||rect.height<100)return false;
  let i=0;
  function fire(type){
    const opts={view:w,bubbles:true,clientX:x+rect.width*i/40,clientY:y,button:0,buttons:type==="up"?0:1};
    canvas.dispatchEvent(new w.PointerEvent("pointer"+type,opts));
    canvas.dispatchEvent(new w.MouseEvent("mouse"+type,opts));
  }
  function step(){
    if(!valid()||!canvas.isConnected||i===20){fire("up");return}
    i++;fire("move");setTimeout(step,20);
  }
  fire("down");setTimeout(step,20);
  return true;
}

// One user-started run per visible panel. No timer when idle.
let autoRun=null,autoStatus="尚未啟動",readyFrame=null;
function showAuto(){
  const button=ui?.getElementById("auto");
  if(!button)return;
  button.textContent=autoRun?"立即暫停":"自動往前拉";
  button.disabled=!autoRun&&!readyFrame;
  const extra=autoRun?.emptyIndicators.size?" ｜ 附圖空回應 "+autoRun.emptyIndicators.size+" 種":"";
  ui.getElementById("autoStatus").textContent=autoStatus+extra;
}
function stopAuto(reason){
  if(!autoRun)return;
  clearTimeout(autoRun.next);clearTimeout(autoRun.timeout);
  autoStatus=reason+" · 已確認 "+autoRun.count+" / 20";
  autoRun=null;showAuto();
}
function waitAuto(){
  readyFrame=null;
  if(autoRun){
    clearTimeout(autoRun.next);
    if(!autoRun.timeout)autoRun.timeout=setTimeout(()=>stopAuto("等待綠燈逾時"),30000);
  }
  showAuto();
}
function nextAuto(run){
  if(run!==autoRun||!readyFrame)return;
  if(Date.now()>run.until||failures)return stopAuto("下載異常或等候逾時");
  if(saving||pending||busy.size||batches.size){
    run.next=setTimeout(()=>nextAuto(run),1000);
    return;
  }
  const frame=readyFrame;
  run.timeout=setTimeout(()=>stopAuto("檢查畫面逾時"),30000);
  sample().then(now=>{
    if(run!==autoRun||frame!==readyFrame)return;
    if(JSON.stringify(now)!==JSON.stringify(frame)){
      stopAuto("畫面已改變");invalidate();scheduleBodies();return;
    }
    run.previous=frame;
    clearTimeout(run.timeout);run.timeout=null;
    invalidate();
    autoStatus="平移中 · 已確認 "+run.count+" / 20";showAuto();
    chrome.devtools.inspectedWindow.eval("("+panHistory.toString()+")("+JSON.stringify(frame.report)+")",(ok,error)=>{
      if(run===autoRun&&(error||ok!==true))stopAuto("無法平移，請確認分頁可見");
    });
  }).catch(()=>{if(run===autoRun)stopAuto("無法檢查圖表")});
}
function acceptAuto(frame){
  readyFrame=frame;
  const run=autoRun;
  if(!run)return showAuto();
  if(frame.report!==run.report)return stopAuto("報表已切換");
  if(run.previous){
    if(JSON.stringify(frame)===JSON.stringify(run.previous)){
      if(run.rechecking)return stopAuto(run.mainEmpty?
        "主圖回傳空列且複查未前進，可能已到可取得的起點":"主圖複查仍未前進，請檢查圖表");
      // Re-read the same viewport once, without another drag or history request.
      run.rechecking=true;
      invalidate();
      autoStatus="主圖未前進 · 等待 3 秒再核對";showAuto();
      run.next=setTimeout(()=>{if(autoRun===run)scheduleBodies()},3000);
      return;
    }
    run.rechecking=false;
    // The older view's right edge must overlap the previous left edge.
    const a=run.previous.bodies,b=frame.bodies;
    const overlap=a.some((_,i)=>i>=Math.max(8,Math.floor(a.length*.25))&&i<=b.length&&
      a.slice(0,i).every((row,k)=>row[2]===b[b.length-i+k][2]));
    if(!overlap)return stopAuto("相鄰色階未確認重疊");
    run.previous=null;
    if(++run.count>=20)return stopAuto("本輪完成");
  }
  clearTimeout(run.timeout);clearTimeout(run.next);
  run.timeout=null;run.until=Date.now()+45000;
  autoStatus="已確認 "+run.count+" / 20 · 等待 5 秒及下載完成";showAuto();
  run.next=setTimeout(()=>nextAuto(run),5000);
}
function toggleAuto(){
  if(autoRun)return stopAuto("已手動暫停");
  if(!readyFrame)return;
  autoRun={report:readyFrame.report,count:0,mainEmpty:false,emptyIndicators:new Set()};
  acceptAuto(readyFrame);
}
