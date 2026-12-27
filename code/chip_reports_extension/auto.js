"use strict";
// Run only on the inspected report. Drag the plot right to expose older bars.
function panHistory(report,action="pan"){
  const valid=()=>location.origin==="https://alpha.futures-ai.com"&&location.pathname==="/chips-report"&&
    !document.hidden&&document.querySelector("h2")?.innerText.trim()===report;
  if(!valid())return false;
  const iframe=document.querySelector("iframe"),w=iframe?.contentWindow,d=iframe?.contentDocument;
  const plot=[...d.querySelectorAll("canvas")].find(c=>c.clientWidth>180);
  if(!plot)return false;
  const zoom=action==="zoom",distance=action==="nudge" ? .12 : .5;
  const rect=plot.getBoundingClientRect(),x=rect.left+rect.width*(zoom ? .55 : .2),y=rect.top+rect.height*.4;
  const canvas=d.elementFromPoint(x,y);
  if(canvas?.tagName!=="CANVAS"||rect.height<100)return false;
  if(action==="deselect"){
    if(!d.body||d.activeElement!==d.body||d.querySelector('[role="dialog"]'))return false;
    for(const type of ["keydown","keyup"])d.body.dispatchEvent(new w.KeyboardEvent(type,{
      key:"Escape",code:"Escape",keyCode:27,which:27,bubbles:true,cancelable:true
    }));
    return true;
  }
  if(zoom){
    canvas.dispatchEvent(new w.WheelEvent("wheel",{view:w,bubbles:true,cancelable:true,
      clientX:x,clientY:y,deltaY:-120}));
    return true;
  }
  let i=0;
  function fire(type){
    const opts={view:w,bubbles:true,clientX:x+rect.width*distance*i/20,clientY:y,button:0,buttons:type==="up"?0:1};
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
    if(!autoRun.timeout)autoRun.timeout=setTimeout(()=>lamp("error","等待綠燈逾時"),30000);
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
// Retain the last verified frame and the same watchdog across all adjustments.
function retryPosition(blocked=false){
  const run=autoRun;
  if(!run?.previous||run.rechecking||moving||pending)return false;
  const action=blocked&&!run.deselected?"deselect":!run.nudged?"nudge":"zoom";
  if(run.adjustments>=3||run.totalAdjustments>=6||action==="zoom"&&run.totalZooms>=4){
    lamp("error","已達微調或放大上限，請檢查目前色階");
    return true;
  }
  run.adjustments++;run.totalAdjustments++;
  if(action==="deselect")run.deselected=true;
  if(action==="nudge")run.nudged=true;
  if(action==="zoom")run.totalZooms++;
  invalidate();
  const token=generation;
  const label=action==="deselect"?"取消圖表選取":action==="nudge"?"水平微調":"放大";
  autoStatus="自動"+label+" · 本步 "+run.adjustments+" / 3 · 本輪 "+run.totalAdjustments+" / 6";showAuto();
  chrome.devtools.inspectedWindow.eval("("+panHistory.toString()+")("+JSON.stringify(run.report)+","+JSON.stringify(action)+")",(ok,error)=>{
    if(autoRun!==run||generation!==token)return;
    if(error||ok!==true)return lamp("error","無法"+label+"，請確認圖表可見");
    // Normally the gesture listener reschedules sampling. Cover a missed event too.
    run.next=setTimeout(()=>{
      if(autoRun===run&&generation===token)scheduleBodies();
    },1000);
  });
  return true;
}

// A uniform gray sequence alone cannot prove continuity. Compare original body
// positions under a positive linear change of the vertical scale; never infer colors.
function alignedOverlap(a,b){
  let hits=0;
  for(let n=Math.max(8,Math.ceil(a.length/4));n<Math.min(a.length,b.length);n++){
    const tail=b.slice(-n);
    if(!tail.every((v,i)=>v[2]===a[i][2]))continue;
    const x=a.slice(0,n).flatMap(v=>v.slice(0,2)),y=tail.flatMap(v=>v.slice(0,2));
    const mean=v=>v.reduce((s,k)=>s+k,0)/v.length;
    const mx=mean(x),my=mean(y);
    const scale=x.reduce((s,k,i)=>s+(k-mx)*(y[i]-my),0)/x.reduce((s,k)=>s+(k-mx)**2,0);
    if(!(scale>0)||Math.max(...x)-Math.min(...x)<8||Math.max(...y)-Math.min(...y)<8)continue;
    if(x.every((k,i)=>Math.abs((k-mx)*scale+my-y[i])<=1.5*(1+scale)))hits++;
    if(hits>1)return false;
  }
  return hits===1;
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
    const uniform=b.every(row=>row[2]===b[0][2]);
    if(!overlap||((run.adjustments||uniform)&&!alignedOverlap(a,b)))
      return lamp("error","相鄰色階未確認重疊，已暫停");
    run.adjustments=0;
    run.deselected=run.nudged=false;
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
  autoRun={report:readyFrame.report,count:0,adjustments:0,totalAdjustments:0,totalZooms:0,mainEmpty:false,emptyIndicators:new Set()};
  acceptAuto(readyFrame);
}
