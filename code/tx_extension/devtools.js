"use strict";
const recent=Object.fromEntries(keys.map(k=>[k,new Map()]));
const stats=Object.fromEntries(keys.map(k=>[k,{count:0,lo:Infinity,hi:0}]));
const failed=[];
let pending=0, sending=false, stopped=false, queued=0, sent=0, timer, dirty=true;
let notice="等待 TX-1 一分鐘歷史回應", failures=0, dirtySince=0;
let chain=Promise.resolve(), changed=false;
const logs=[];
function log(key,message){
  const line=localTime(Date.now())+" "+key+" "+message;
  logs.unshift(line);
  logs.length=Math.min(logs.length,100);
  record(line).catch(()=>{notice="異常紀錄無法寫入，請檢查本機空間"});
}
function safe(error){
  return error?.constructor===Error&&/^(跨批數值衝突|沒有分鐘資料|Chrome 下載|下載未確認|本機|檔案超過)/.test(error.message)?error.message.slice(0,120):"回應格式或瀏覽器操作異常";
}
function schedule(delay=4500){
  if(stopped)return;
  if(sending){changed=true;return}
  if(failures&&delay<=4500)return;
  dirtySince ||= Date.now();
  clearTimeout(timer);
  timer=setTimeout(drain,Math.min(delay,Math.max(0,60000-(Date.now()-dirtySince))));
}
async function drain(){
  if(sending||stopped)return;
  clearTimeout(timer);
  dirtySince=0;
  sending=true;
  changed=false;
  let delay=1200;
  try{
    await navigator.locks.request("invest-tx-download",async()=>{
      const parts=await waiting();
      if(!parts.length)return;
      const batch=Date.now();
      const count=await sendOne(parts,batch);
      sent++;
      failures=0;
      notice="已下載 "+count+" 筆，等待 Dashboard 核對入庫";
    });
    queued=await countWaiting();
  }catch(e){
    failures++;
    stopped=failures>=3;
    delay=failures===1?15000:60000;
    notice=stopped?"已暫停，請檢查下載權限或空間後按重試":"下載未確認，保留佇列，稍後重試";
    log("佇列",safe(e)+" "+notice+" (第 "+failures+" 次)");
  }finally{
    sending=false;
    if(queued||failures||changed)schedule(delay);
  }
}
async function store(key,rows,contested=[]){
  if(!rows.length&&!contested.length)return;
  const parts=[...split(key,contested),...split(key,rows)];
  try{
    await saveParts(parts);
  }catch{
    failed.push(...parts);
    stopped=true;
    notice="本機儲存失敗，請勿關閉 F12，請清出空間後重試";
    log(key,notice+" "+localTime((rows[0]||contested[0]).time)+" 共 "+rows.length+" 筆");
    return;
  }
  queued+=parts.length;
  if(key.startsWith("1d/")){
    dailyCounts[key.slice(3)]+=rows.length;
    schedule(queued>=MAX_CHUNKS?0:4500);
    return;
  }
  if(!rows.length){schedule();return}
  const map=recent[key],s=stats[key];
  for(const row of rows){
    map.set(row.time,row);
    if(map.size>24000)map.delete(map.keys().next().value);
    s.lo=Math.min(s.lo,row.time);
    s.hi=Math.max(s.hi,row.time);
  }
  s.count+=rows.length;
  mark(key,rows);
  dirty=true;
  schedule(queued>=MAX_CHUNKS?0:4500);
}
const dailyCounts=Object.fromEntries(keys.map(k=>[k,0]));
async function storeDaily(key,text){
  const input=JSON.parse(text).bars;
  if(!Array.isArray(input)){log(key,"日線格式待確認");return}
  if(!input.length){if(keys.slice(0,4).includes(key))log(key,"日線無歷史列");return}
  const rows=[];
  let invalid=0,open=0;
  for(const bar of input){
    const t=bar?.time;
    if(!Number.isSafeInteger(t)||t%86400000){invalid++;continue}
    if(t<Date.UTC(2010,0,1))continue;
    if(t+20700000>Date.now()){open++;continue} // 13:45 Taipei
    const row={time:t};
    for(const col of columns)if(Object.hasOwn(bar,col))row[col]=bar[col];
    if(Object.values(row).some(v=>v!==null&&(!Number.isFinite(v)||Math.abs(v)>1e15))){
      invalid++;continue;
    }
    rows.push(row);
  }
  if(invalid)log(key,"日 K 時間或格式待確認 "+invalid+" 列");
  if(open)notice="未收盤日 K 暫不收錄";
  if(!rows.length)return;
  await store("1d/"+key,rows);
}
chrome.devtools.network.onRequestFinished.addListener(req=>{
  if(req.request.method!=="GET")return;
  let key,daily;
  try{
    daily=source(req.request.url,true);
    key=daily||source(req.request.url);
  }catch{return}
  if(!key||(!daily&&!activeKeys().includes(key)))return;
  if(req.response.status!==200){log(key,"HTTP "+req.response.status);return}
  pending++;
  let timedOut=false;
  const timeout=setTimeout(()=>{timedOut=true;pending--;log(key,"讀取超過 30 秒，請核對缺段")},30000);
  try{
    req.getContent((body,encoding)=>{
      clearTimeout(timeout);
      if(timedOut)pending++;
      chain=chain.then(async()=>{
        const text=encoding==="base64"?atob(body):body;
        if(daily)return storeDaily(key,text);
        const snapshot=typeof localPlan==="function"?await localPlan():null;
        const contested=[],skipped=[];
        const rows=collect(recent[key],text,key,msg=>log(key,msg),(old,row)=>contested.push(old,row),t=>{
          if(typeof acceptMinute!=="function"||acceptMinute(snapshot,key,t))return true;
          skipped.push({time:t});
          return false;
        });
        if(skipped.length){mark(key,skipped);dirty=true}
        await store(key,rows,contested);
        if(typeof autoWake==="function")autoWake();
      }).catch(e=>log(key,safe(e))).finally(()=>pending--);
    });
  }catch{clearTimeout(timeout);pending--;log(key,"無法讀取回應")}
});
async function flush(){
  await chain;
  failures=0;
  stopped=false;
  const retry=failed.splice(0);
  for(const part of retry)await store(part.key,part.rows);
  if(!stopped)await drain();
}
async function manual(last){
  try{
    const payload=last?await previousBatch()||await recover():pack(await waiting());
    if(!payload||!Object.values(payload).some(a=>a.length)){notice="無可另存資料";return}
    await download(payload,"invest-tx-1m-",Date.now());
    notice="已另存副本，未變更自動佇列";
  }catch{log("另存","無法匯出，請檢查下載權限及磁碟空間")}
}
chrome.devtools.panels.create("Invest TX","","panel.html",view=>{
  let refresh;
  view.onShown.addListener(win=>{
    const el=id=>win.document.getElementById(id);
    bindRepair(el);
    el("scope").value=coreOnly?"core":"all";
    el("scope").onchange=()=>{
      coreOnly=el("scope").value==="core";
      localStorage.setItem("tx-scope",el("scope").value);
      dirty=true;
      autoWake();
    };
    el("deliver").onclick=flush;
    el("save").onclick=()=>manual(false);
    el("recover").onclick=()=>manual(true);
    dirty=true;
    function update(){
      el("dayCount").textContent=keys.map((k,i)=>labels[i]+" "+dailyCounts[k]).join(" · ");
      el("planStatus").textContent=planSummary();
      el("manualCheck").hidden=coreOnly;
      el("autoStatus").textContent=coreOnly?"第一階段 · 只收主圖、主散方向、攻擊力道、掛單能量。七組讀圖核對暫停。":autoStatus;
      el("stats").textContent=activeKeys().map((k,j)=>{
        const s=stats[k];
        return labels[j]+"  "+s.count+(s.count?"  "+localTime(s.lo)+" ～ "+localTime(s.hi):"");
      }).join("\n");
      el("status").textContent=(stopped?"暫停":sending?"下載中":"自動分批開啟")+
        " · 讀取中 "+pending+" · 待送塊數 "+queued+" · 已下載 "+sent+" 批 · 暫存失敗 "+failed.length;
      el("deliver").disabled=sending;
      el("notice").textContent=notice;
      el("log").textContent=logs.join("\n")||"沒有異常";
      if(dirty){
        const rows=gaps();
        el("gaps").textContent=rows.join("\n")||(sessions.size?"已觀察時段內暫無缺段":"尚無資料");
        dirty=false;
      }
    }
    clearInterval(refresh);
    update();
    refresh=setInterval(update,1000);
  });
  view.onHidden.addListener(()=>clearInterval(refresh));
});
async function resume(){
  try{
    logs.push(...(await readLog()).reverse());
    queued=await countWaiting();
    if(queued)schedule(1000);
  }catch{stopped=true;notice="佇列讀取失敗，請檢查本機儲存空間"}
}
resume();
