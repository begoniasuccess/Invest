"use strict";
// The only network destination here is the local, read-only gap calendar.
let autoStatus="等待期天經典看盤",autoRanges=null,lastSync=0,autoBusy=false;
let lastFailure=0,recovered=0,observed=0,watchTimer,autoTimer,lastMove=0,attempts=0;
const gapUrl="http://127.0.0.1:8050/tx-data/capture-plan";
const delayAuto=ms=>new Promise(r=>setTimeout(r,ms));
function gapIndex(raw){
  const ranges={};
  for(const k of keys){
    if(!Array.isArray(raw[k]))throw Error("缺段清單不完整");
    ranges[k]=raw[k].map(([a,b])=>{
      if(!Number.isSafeInteger(a)||!Number.isSafeInteger(b)||a>b||a%60000||b%60000)
        throw Error("缺段時間格式異常");
      return [a,b];
    }).sort(([a],[b])=>a-b);
  }
  return ranges;
}
function wanted(ranges,t){
  let lo=0,hi=ranges.length;
  while(lo<hi){
    const mid=(lo+hi)>>1;
    if(ranges[mid][0]<=t)lo=mid+1;else hi=mid;
  }
  return lo>0&&t<=ranges[lo-1][1];
}
// Index only chunk locations. A matching time alone never authorizes a download.
const sentRepairs=new Set();
async function backupRefs(times){
  const refs=Object.fromEntries(keys.map(k=>[k,new Map()]));
  for(const k of keys)for(const t of times)
    if(recent[k].has(t))refs[k].set(t,recent[k].get(t));
  for(const [db,name] of [[await queueDB,"jobs"],[await historyDB,"chunks"]]){
    if(!db)continue;
    const index=JSON.parse(localStorage.getItem("tx-locations-"+name)||"[]");
    const hits=index.filter(([,a,b])=>a<=times.at(-1)&&b>=times[0]);
    if(hits.length>120)throw Error("備份重疊過多");
    for(const [id] of hits){
      const part=await new Promise((resolve,reject)=>{
        const req=db.transaction(name).objectStore(name).get(id);
        req.onsuccess=()=>resolve(req.result);
        req.onerror=()=>reject(Error("備份讀取失敗"));
      });
      if(!part||!keys.includes(part.key))continue;
      const bars=part.rows.filter(r=>times.includes(r.time));
      if(!bars.length)continue;
      const target=refs[part.key];
      const rows=collect(target,JSON.stringify({bars}),part.key,msg=>{throw Error(msg)});
      for(const row of rows)target.set(row.time,row);
    }
  }
  return refs;
}
function readSlice(db,name,after,until){
  return new Promise((resolve,reject)=>{
    const tx=db.transaction(name),store=tx.objectStore(name);
    const req=store.openCursor(IDBKeyRange.bound(after,until,true,false));
    const parts=[];
    let last=after,read=0;
    tx.onabort=()=>reject(Error("讀取備份失敗"));
    req.onsuccess=()=>{
      const c=req.result;
      if(!c){resolve({last:until,parts});return}
      const {key,rows,state,repair}=c.value;
      if(state==="pending"){
        resolve({last,parts,hold:true});return;
      }
      last=c.primaryKey;
      read+=rows.length;
      if(!repair&&keys.includes(key)&&rows.length){
        let a=Infinity,b=-Infinity;
        for(const r of rows){a=Math.min(a,r.time);b=Math.max(b,r.time)}
        parts.push([last,a,b]);
      }
      if(read>=40000)resolve({last,parts});
      else c.continue();
    };
  });
}
async function indexLocal(db,name){
  if(!db)return;
  const marker="tx-locations-"+name;
  let index=JSON.parse(localStorage.getItem(marker)||"[]");
  let after=index.at(-1)?.[0]||0;
  const end=await new Promise((resolve,reject)=>{
    const req=db.transaction(name).objectStore(name).openKeyCursor(null,"prev");
    req.onsuccess=()=>resolve(req.result?.primaryKey||0);
    req.onerror=()=>reject(Error("無法檢查備份"));
  });
  if(after>end){after=0;index=[]}
  while(after<end&&!stopped){
    if(pending||queued>24)return;
    const {last,parts,hold}=await readSlice(db,name,after,end);
    index.push(...parts);
    if(last>after&&index.at(-1)?.[0]!==last)index.push([last,0,0]);
    if(last>after)localStorage.setItem(marker,JSON.stringify(index.slice(-12000)));
    if(hold||last<=after)return;
    after=last;
    await delayAuto(180);
  }
}
const planLifetime=75*60000; // Idle worker checks once per hour.
let plan=null,loadingPlan=null,retryPlan=0;
const totals={seen:0,skip:0,gap:0,fresh:0,fallback:0};
function parsePlan(raw){
  const age=Date.now()-raw.at*1000;
  if(raw.version!==1||!Number.isSafeInteger(raw.at)||age< -60000||age>planLifetime||
     !Array.isArray(raw.sessions))throw Error("清單過期");
  let prev=0;
  for(const [a,b] of raw.sessions){
    if(!Number.isSafeInteger(a)||!Number.isSafeInteger(b)||a<=prev||a%60000||
       ![299,839].includes((b-a)/60000))throw Error("時段異常");
    prev=b;
  }
  return {sessions:raw.sessions,gaps:gapIndex(raw.gaps),expires:raw.at*1000+planLifetime};
}
async function localPlan(){
  const now=Date.now();
  if(plan&&now<plan.expires&&now-lastSync<300000)return plan;
  if(loadingPlan)return loadingPlan;
  if(now<retryPlan)return null;
  loadingPlan=(async()=>{
    try{
      const r=await fetch(gapUrl,{credentials:"omit",cache:"no-store",redirect:"error",signal:AbortSignal.timeout(4000)});
      if(!r.ok)throw Error();
      plan=parsePlan(await r.json());
      autoRanges=plan.gaps;
      lastSync=Date.now();
      attempts=0;
      return plan;
    }catch{
      plan=autoRanges=null;
      retryPlan=Date.now()+60000;
      return null;
    }
  })();
  try{return await loadingPlan}finally{loadingPlan=null}
}
function acceptMinute(snapshot,key,t){
  totals.seen++;
  if(!snapshot){totals.fallback++;return true}
  if(!wanted(snapshot.sessions,t)){totals.fresh++;return true}
  if(wanted(snapshot.gaps[key],t)){totals.gap++;return true}
  totals.skip++;
  return false;
}
function planSummary(){
  const mode=plan&&Date.now()<plan.expires?"智慧補缺":"一般收集（等待有效清單）";
  return mode+" · 有效來源列 "+totals.seen+" · 略過 "+totals.skip+" ("+
    (100*totals.skip/(totals.seen||1)).toFixed(1)+"%) · 缺段 "+totals.gap+
    " · 未建檔 "+totals.fresh+" · 未篩選 "+totals.fallback;
}
function chartActivity(){
  if(location.origin!=="https://alpha.futures-ai.com"||location.pathname!=="/quote")return null;
  const doc=[...document.querySelectorAll("iframe")].find(f=>
    f.getBoundingClientRect().width>250&&f.contentDocument?.location.pathname.includes("/charting_library"))?.contentDocument;
  if(!doc)return null;
  if(!doc.__investTXSlide){
    const state={at:Date.now(),x:null};
    doc.__investTXSlide=state;
    doc.addEventListener("pointerdown",e=>{if(e.isTrusted)state.x=e.clientX},true);
    doc.addEventListener("pointerup",e=>{
      if(e.isTrusted&&state.x!==null&&Math.abs(e.clientX-state.x)>15)state.at=Date.now();
      state.x=null;
    },true);
    doc.addEventListener("wheel",e=>{if(e.isTrusted)state.at=Date.now()},{capture:true,passive:true});
  }
  return doc.__investTXSlide.at;
}
async function checkVisible(){
  if(!autoRanges||pending||stopped)return;
  const id="investTX"+crypto.randomUUID().replaceAll("-","");
  const err=await evaluateChart("("+sampleVisible.toString()+")("+JSON.stringify(id)+",3)");
  if(err)return;
  for(let n=0;n<32;n++){
    await delayAuto(500);
    const result=await evaluateChart("window."+id+"?.done ? window."+id+" : null");
    if(!result)continue;
    if(result.error)return;
    const times=result.rows.map(s=>Date.parse(s.stamp.replace(" ","T")+"+08:00"));
    if(!keys.some(k=>times.some(t=>wanted(autoRanges[k],t))))return;
    return submitVerified(result.rows,await backupRefs(times));
  }
}
async function submitVerified(samples,refs){
    const report=compareRepair(samples,refs,3);
    if(!report.payload)return;
    observed+=3;
    const parts=activeKeys().flatMap(k=>split(k,report.payload[k].filter(row=>
      wanted(autoRanges[k],row.time)&&!recent[k].has(row.time)&&!sentRepairs.has(k+":"+row.time))));
    if(parts.length){
      await saveParts(parts.map(p=>({...p,repair:true})));
      for(const p of parts)for(const row of p.rows){
        sentRepairs.add(p.key+":"+row.time);
        recovered++;
      }
      queued+=parts.length;
      schedule();
    }
}
function autoWake(){
  clearTimeout(autoTimer);
  autoTimer=setTimeout(autoRun,6500);
}
async function autoRun(){
  if(stopped||autoBusy||pending)return;
  autoBusy=true;
  try{
    const at=await evaluateChart("("+chartActivity.toString()+")()");
    if(!at)return;
    if(!await localPlan())throw Error("本機清單無法讀取");
    if(coreOnly){lastMove=at;return}
    autoStatus="比對本機備份中，正常滑動即可";
    await navigator.locks.request("invest-tx-auto",{ifAvailable:true},async lock=>{
      if(!lock)return;
      await indexLocal(await queueDB,"jobs");
      await indexLocal(await historyDB,"chunks");
    });
    if(at!==lastMove&&Date.now()-at>=5000&&!pending){
      if(at!==await evaluateChart("("+chartActivity.toString()+")()"))return;
      lastMove=at;
      try{await checkVisible()}catch{ /* A moving or zoomed chart is not a verified source. */ }
    }
    autoStatus="自動補缺開啟 · 備份送核 "+recovered+" 列 · 圖表核對 "+observed+" 分鐘 · 實補數見 Dashboard";
  }catch{
    autoStatus="備份比對暫停，請確認本機 Dashboard。一般下載仍運作。";
    lastFailure=Date.now();lastSync=0;
    if(++attempts<3)autoTimer=setTimeout(autoRun,attempts*60000);
  }finally{autoBusy=false}
}
async function watchSlide(){
  if(!stopped&&!autoBusy&&!pending){
    try{
      const at=await evaluateChart("("+chartActivity.toString()+")()");
      if(at&&at!==lastMove&&Date.now()-at>=5000&&(!attempts||at>lastFailure))await autoRun();
    }catch{/* DevTools may be switching tabs. */}
  }
  watchTimer=setTimeout(watchSlide,12000);
}
autoWake();
watchTimer=setTimeout(watchSlide,12000);
