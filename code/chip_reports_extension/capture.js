"use strict";
const batches=new Map(), busy=new Set();
let ui, active="", note="", skipped=0, pending=0;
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
    " ｜ 處理中 "+pending+" ｜ 略過異常或跨頁 "+skipped;
  ui.getElementById("notice").textContent=note;
  const list=ui.getElementById("reports");
  list.replaceChildren();
  for(const [name,groups] of batches){
    const box=ui.createElement("article"), head=ui.createElement("section"), title=ui.createElement("b");
    const button=ui.createElement("button");
    title.textContent=name;
    button.disabled=busy.has(name)||!!pending;
    button.textContent="匯出這份日報";
    button.onclick=()=>send(name,groups);
    head.append(title,button); box.append(head);
    for(const [symbol,items] of groups){
      const times=[...new Set(Array.from(items.values(),b=>b.time))].sort((a,b)=>a-b);
      const line=ui.createElement("p");
      line.textContent=(symbol==="TXAM-1"?"日盤主圖 ": "")+symbol+" · "+times.length+" 筆 · "+day(times[0])+" ～ "+day(times.at(-1))+
        (items.size>times.length?" · 異值版本 +"+(items.size-times.length):"");
      box.append(line);
    }
    if(groups.size===1&&groups.has("TXAM-1")){
      button.disabled=true;
      box.append("目前只有主圖，還未收到日報附圖。");
    }
    list.append(box);
  }
  if(!batches.size)list.textContent="尚無待匯出的資料";
}
async function send(report,groups){
  if(busy.has(report)||pending)return;
  busy.add(report);
  const snapshot=pack(report,groups);
  const url=URL.createObjectURL(new Blob([JSON.stringify(snapshot)],{type:"application/json"}));
  note="下載中，請保持 F12 開啟";render();
  try{
    const ok=await chrome.runtime.sendMessage({report,url,stamp:snapshot.exportedAt});
    if(!ok)throw Error();
    for(const {symbol,bars} of snapshot.series){
      const items=groups.get(symbol);
      for(const {seenAt,...bar} of bars)items.delete(JSON.stringify(bar));
      if(!items.size)groups.delete(symbol);
    }
    if(!groups.size)batches.delete(report);
    note=report+" 已下載至 Invest-Chips-Reports／"+report;
  }catch{note="下載未確認，暫存已保留，請檢查 Chrome 下載紀錄"}
  finally{URL.revokeObjectURL(url);busy.delete(report);render()}
}
chrome.devtools.network.onRequestFinished.addListener(async req=>{
  if(req.request.method!=="GET")return;
  const symbol=source(req.request.url);
  if(!symbol)return;
  pending++;
  try{
    const state=await context();
    if(!state)return;
    const start=Date.parse(req.startedDateTime);
    if(!(start>=state.since)||req.response.status!==200)throw Error();
    const rows=await new Promise((resolve,reject)=>req.getContent((body,encoding)=>{
      try{resolve(decode(body,encoding))}catch{reject(Error())}
    }));
    const after=await context();
    if(after?.name!==state.name||after.since!==state.since)throw Error();
    if(!rows.length){note="本次未收到歷史列";return}
    if(!batches.has(state.name))batches.set(state.name,new Map());
    const groups=batches.get(state.name);
    if(!groups.has(symbol))groups.set(symbol,new Map());
    merge(groups.get(symbol),rows,Date.now());
  }catch{skipped++;note="已略過未確認回應。請等報告載入完，再往歷史方向平移。"}
  finally{pending--;render()}
});
chrome.devtools.panels.create("Invest 日報","","panel.html",panel=>{
  panel.onShown.addListener(async win=>{
    ui=win.document;
    ui.getElementById("refresh").onclick=async()=>{await context();render()};
    await context();render();
  });
  panel.onHidden.addListener(()=>{ui=null});
});
context();
