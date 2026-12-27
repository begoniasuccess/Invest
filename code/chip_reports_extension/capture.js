"use strict";
const batches=new Map(), busy=new Set();
let ui, active="", note="", skipped=0, pending=0;
// One canonical export per physical series, even on different report tabs.
function bucket(symbol,url,name){
  if(symbol==="TXAM-1")return reports[new URL(url).searchParams.get("resolution")==="60"?9:7];
  if(symbol.startsWith("TXAM-1#options_oi|"))return reports[0];
  const id=symbol.split("#")[1]||"";
  if(id==="iv")return reports[2];
  if(id.startsWith("foreigner_")||id==="temperature")return reports[3];
  if(id.startsWith("large_trader_"))return reports[4];
  if(id.startsWith("retail_"))return reports[5];
  if(id.startsWith("stock_moving_average_stats|"))return reports[6];
  return null;
}
const labels=new Map([[reports[0],"買賣方熱度共用（含價平和）"],[reports[7],"日盤日 K 共用（振幅、壓盤）"],[reports[9],"高低檔及 MA · 60 分 K"]]);
async function signature(period,symbol,bar){
  const input=new TextEncoder().encode(JSON.stringify([period,symbol,bar]));
  return Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256",input)),x=>x.toString(16).padStart(2,"0")).join("");
}
const day=t=>new Date(t).toISOString().slice(0,10);
// Keep a timestamp on the inspected document only. No fetch interception or page reload.
function inspect(){
  if(location.origin!=="https://alpha.futures-ai.com"||location.pathname!=="/chips-report")return null;
  const key=Symbol.for("invest.chips.header.1");
  const read=()=>[...document.querySelectorAll("h2")].filter(h=>h.getClientRects().length)
    .map(h=>h.textContent.trim().replace(/\s/g,"")).join("");
  if(!window[key]){
    const state={name:read(),since:Date.now()};
    window[key]=state;
    const check=()=>{
      const name=location.pathname==="/chips-report"?read():"";
      if(name!==state.name){state.name=name;state.since=Date.now()}
    };
    new MutationObserver(check).observe(document.documentElement,{childList:true,subtree:true,characterData:true});
  }
  return {name:read(),since:window[key].since};
}
function context(){
  return new Promise(resolve=>chrome.devtools.inspectedWindow.eval(
    "("+inspect.toString()+")()", (value,error)=>{
      const match=!error && reports.includes(value?.name) && Number.isSafeInteger(value.since);
      active=match?value.name:"";
      resolve(match?value:null);
    }));
}
function render(){
  if(!ui)return;
  ui.getElementById("status").textContent=(active?"監看中 · "+active:"請開啟期天籌碼日報，再按確認")+
    " ｜ 處理中 "+pending+" ｜ 略過異常或跨頁 "+skipped+" ｜ 本次下載 "+completed+" 筆 ｜ 略過重複 "+omitted+" 筆";
  ui.getElementById("notice").textContent=note;
  const list=ui.getElementById("reports");
  list.replaceChildren();
  for(const [name,groups] of batches){
    const box=ui.createElement("article"), head=ui.createElement("section"), title=ui.createElement("b");
    const button=ui.createElement("button");
    title.textContent=labels.get(name)||name;
    button.disabled=busy.has(name)||!!pending;
    button.textContent=failures?"立即重試":"立即下載";
    button.onclick=()=>drain(name);
    head.append(title,button); box.append(head);
    for(const [symbol,items] of groups){
      if(symbol==="canvas"){
        box.append("色階待核對 "+items.size+" 組");continue;
      }
      const times=[...new Set(Array.from(items.values(),b=>b.time))].sort((a,b)=>a-b);
      const line=ui.createElement("p");
      line.textContent=(symbol==="TXAM-1"?"日盤主圖 ": "")+symbol+" · "+times.length+" 筆 · "+day(times[0])+" ～ "+day(times.at(-1))+
        (items.size>times.length?" · 異值版本 +"+(items.size-times.length):"");
      box.append(line);
    }
    if(name!==reports[7]&&name!==reports[9]&&groups.size===1&&groups.has("TXAM-1")){
      button.disabled=true;
      box.append("目前只有主圖，還未收到日報附圖。");
    }
    list.append(box);
  }
  if(!batches.size)list.textContent="尚無待匯出的資料";
}
const LIMIT=2000;
let timer, first=0, failures=0, omitted=0, completed=0;
const locked=fn=>navigator.locks.request("invest-chips-download",fn);
const seed=(async()=>{
  try{
    const res=await fetch(chrome.runtime.getURL("local-index.json"));
    if(res.ok)return new Set(await res.json());
  }catch{/* Optional bootstrap for already imported versions. */}
  return new Set();
})();
function schedule(delay=3500){
  clearTimeout(timer);
  if(failures>=3)return;
  if(!first)first=Date.now();
  timer=setTimeout(()=>drain(),Math.min(delay,Math.max(0,first+20000-Date.now())));
}
function append(key,item){
  const {report,symbol,bar}=item;
  if(!batches.has(report))batches.set(report,new Map());
  const groups=batches.get(report);
  if(!groups.has(symbol))groups.set(symbol,new Map());
  groups.get(symbol).set(key,bar);
}
async function restore(){
  const saved=await chrome.storage.local.get(null);
  batches.clear();
  for(const [key,item] of Object.entries(saved)){
    if(item?.queued===1&&reports.includes(item.report))append(key,item);
  }
  render();
}
async function enqueue(report,symbol,rows){
  const period=report===reports[9]?"60":"1D";
  const keys=await Promise.all(rows.map(bar=>signature(period,symbol,bar)));
  const known=await seed;
  await locked(async()=>{
    const saved=await chrome.storage.local.get(keys), changes={};
    rows.forEach((bar,i)=>{
      const key=keys[i];
      if(known.has(key)||saved[key]||changes[key]){omitted++;return}
      changes[key]={queued:1,report,symbol,bar:{...bar,seenAt:Date.now()}};
    });
    if(!Object.keys(changes).length){note="內容已入列或已下載，略過";return}
    await chrome.storage.local.set(changes);
    for(const [key,item] of Object.entries(changes))append(key,item);
    note="已保存，等待自動分批下載";
    schedule();
  });
}
async function drain(preferred){
  clearTimeout(timer);
  first=0;
  if(preferred)failures=0;
  if(failures>=3)return;
  try{
    await locked(async()=>{
      await restore();
      const report=batches.has(preferred)?preferred:batches.keys().next().value;
      if(!report)return;
      const groups=new Map(), done={};
      let count=0;
      const queue=batches.get(report);
      for(const [symbol,items] of queue){
        if(symbol==="canvas"&&queue.size>1)continue;
        const part=new Map();
        for(const [key,row] of items){
          part.set(key,row);done[key]=1;
          if(++count>=LIMIT||symbol==='canvas')break;
        }
        groups.set(symbol,part);
        if(count>=LIMIT)break;
      }
      busy.add(report);
      const snapshot=groups.has("canvas")?
        {schema:"invest.colors.v1",exportedAt:Date.now(),...groups.get("canvas").values().next().value}:
        pack(report,groups);
      const url=URL.createObjectURL(new Blob([JSON.stringify(snapshot)],{type:"application/json"}));
      note="自動下載中，請保持 F12 開啟";render();
      try{
        const ok=await chrome.runtime.sendMessage({report,url,stamp:snapshot.exportedAt});
        if(!ok)throw Error();
        await chrome.storage.local.set(done);
        if(!snapshot.bodies)completed+=count;
        failures=0;
        note=snapshot.bodies?report+" · "+snapshot.bodies.length+" 根色階已送核":(labels.get(report)||report)+" 已儲存 "+count+" 筆，等待本機匯入";
        await restore();
      }finally{URL.revokeObjectURL(url);busy.delete(report)}
    });
    if(batches.size)schedule(1800);
  }catch{
    stopAuto("下載未確認");failures++;
    note=failures>=3?"已暫停，請檢查下載權限並按立即重試":"下載未確認，保留待送列，稍後重試";
    schedule(10000*failures);
  }finally{render()}
}
locked(restore).then(()=>{if(batches.size)schedule()}).catch(()=>{note="無法讀取本機佇列";render()});
chrome.devtools.network.onRequestFinished.addListener(async req=>{
  if(req.request.method!=="GET")return;
  const symbol=source(req.request.url);
  if(!symbol)return;
  pending++;
  invalidate();
  try{
    const state=await context();
    if(!state){stopAuto("無法確認報表");return}
    const start=Date.parse(req.startedDateTime);
    if(!(start>=state.since)||req.response.status!==200)throw Error();
    const rows=await new Promise((resolve,reject)=>req.getContent((body,encoding)=>{
      try{resolve(decode(body,encoding))}catch{reject(Error())}
    }));
    const after=await context();
    if(after?.name!==state.name||after.since!==state.since)throw Error();
    const name=bucket(symbol,req.request.url,state.name);
    if(!name&&rows.length)throw Error();
    const main=symbol==="TXAM-1";
    if(autoRun&&autoRun.report===state.name){
      if(main&&name===(state.name===reports[9]?reports[9]:reports[7]))autoRun.mainEmpty=!rows.length;
      if(!main&&!rows.length)autoRun.emptyIndicators.add(symbol);
      showAuto();
    }
    if(!rows.length){
      note=main?"主圖本次無資料，仍檢查畫面是否前進":"附圖本次無資料，繼續核對色階";
      return;
    }
    try{await enqueue(name,symbol,rows)}
    catch{stopAuto("歷史資料處理異常");skipped++;note="本機暫存寫入失敗，請檢查可用空間"}
  }catch{stopAuto("歷史資料處理異常");skipped++;note="已略過未確認回應。請等報告載入完，再往歷史方向平移。"}
  finally{pending--;render();scheduleBodies()}
});
chrome.devtools.panels.create("Invest 日報","","panel.html",panel=>{
  panel.onShown.addListener(async win=>{
    ui=win.document;invalidate();showCounts();
    ui.getElementById("auto").onclick=toggleAuto;
    ui.getElementById("refresh").onclick=async()=>{stopAuto("已手動確認");moving=false;invalidate();await context();render();scheduleBodies()};
    await context();render();scheduleBodies();
  });
  panel.onHidden.addListener(()=>{stopAuto("已離開面板");ui=null});
});
context();
// Only evaluate the public chart surface after a chart gesture or a report response.
let bodyTimer, generation=0;
const sample=()=>new Promise(resolve=>chrome.devtools.inspectedWindow.eval(
  "("+readBodies.toString()+")()", (data,error)=>resolve(error?null:data)));
let moving=false, captured=0, repeated=0, saving=0, failedFrames=0;
function showCounts(){
  const node=ui?.getElementById("captures");
  if(node)node.textContent="本次成功擷取 "+captured+" 個新畫面 ｜ 已收過 "+repeated+
    " 次 ｜ 寫入中 "+saving+" ｜ 寫入失敗 "+failedFrames;
}
async function saveFrame(frame){
  // A verified pair belongs to the queue even if another gesture starts while waiting.
  saving++;showCounts();
  try{
    const key=await signature(frame.period,frame.report,frame.bodies);
    return await locked(async()=>{
      if((await chrome.storage.local.get(key))[key]){repeated++;return true}
      const item={queued:1,report:frame.report,symbol:"canvas",bar:frame};
      await chrome.storage.local.set({[key]:item});
      captured++;
      append(key,item);
      schedule();
      return false;
    });
  }catch(error){failedFrames++;throw error}
  finally{saving--;showCounts()}
}
chrome.devtools.network.onNavigated?.addListener(()=>{
  stopAuto("頁面已切換");moving=false;invalidate();
  active="";
  render();
  lamp("wait","頁面已切換 · 等待圖表或按確認目前報告");
});
function lamp(state,text){
  if(state==="error")stopAuto(text);
  if(state!=="ready")waitAuto();
  const node=ui?.getElementById("signal");
  if(node){node.dataset.state=state;node.textContent="● "+text}
}
function invalidate(){
  if(bodyTimer!==undefined)clearTimeout(bodyTimer);
  generation++;
  lamp("wait","請稍候 · 等待圖表穩定");
}
function scheduleBodies(attempt=0){
  invalidate();
  if(typeof readBodies!=="function"||moving||pending)return;
  const token=generation;
  const current=()=>token===generation&&!pending&&!moving;
  function retry(blocked=false){
    if(!current())return;
    if(attempt<2)scheduleBodies(attempt+1);
    else if(!retryPosition(blocked))lamp("error",blocked?"請取消 K 棒選取後重新確認":"未確認色階 · 請放大 K 棒後按「確認目前報告」");
  }
  bodyTimer=setTimeout(async()=>{
    if(!current())return;
    try{
      const first=await sample();
      if(!current())return;
      if(!first||!reports.includes(first.report))return retry(first?.selectionBlocked===true);
      await new Promise(resolve=>setTimeout(resolve,500));
      if(!current())return;
      const frame=await sample();
      if(!current())return;
      if(!frame||JSON.stringify(first)!==JSON.stringify(frame))return retry(frame?.selectionBlocked===true);
      if(frame.emptyGray){
        lamp("wait","整屏灰棒且附圖無有效讀值 · 3 秒後複查");
        await new Promise(resolve=>setTimeout(resolve,3000));
        if(!current())return;
        const check=await sample();
        if(!current())return;
        if(JSON.stringify(check)!==JSON.stringify(frame))return retry(false);
        const reason=frame.report+" · 連續 "+frame.bodies.length+" 根灰棒且附圖無有效讀值，疑似資料起點，已停止";
        stopAuto(reason);
        lamp("wait",reason);
        return;
      }
      const saved=await saveFrame(frame);
      if(!current())return;
      // Old tabs can retain a disconnected content script after extension reload.
      const linked=await chrome.runtime.sendMessage({
        type:"check-chart",tabId:chrome.devtools.inspectedWindow.tabId
      }).catch(()=>false);
      if(!current())return;
      if(!linked)return lamp("error","已收錄，但滑動監聽未連線 · 請重新開啟籌碼日報分頁及 F12");
      lamp("ready","可往左滑 · "+frame.report+" "+frame.bodies.length+" 根色階"+(saved?"已收過":"已暫存"));
      acceptAuto(frame);
    }catch{stopAuto("色階暫存失敗");if(current())lamp("error","色階暫存失敗 · 請檢查圖表和本機空間")}
  },attempt?800:450);
}
chrome.runtime.onMessage?.addListener((msg,sender)=>{
  if(sender.id===chrome.runtime.id&&msg?.type==="chips-import-error")stopAuto("本機匯入通知異常");
  if(sender.id!==chrome.runtime.id||sender.tab?.id!==chrome.devtools.inspectedWindow.tabId)return;
  if(msg?.type==="chart-manual")stopAuto("手動操作圖表");
  if(msg?.type==="chart-moving"){moving=true;invalidate()}
  if(msg?.type==="chart-settled"){moving=false;scheduleBodies()}
});
