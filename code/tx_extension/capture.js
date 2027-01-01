"use strict";
const series = new Set(["TX1","bs_indicator_acc","bs_indicator","trade_info","opof","iv"]);
// Sweep only retired records from older installations, before any export.
function removeRetired(db,name){
  const flag="tx-retired-money-v1:"+name;
  if(localStorage.getItem(flag))return Promise.resolve();
  return new Promise((resolve,reject)=>{
    const tx=db.transaction(name,"readwrite");
    tx.oncomplete=()=>{localStorage.setItem(flag,"1");resolve()};
    tx.onabort=()=>reject(tx.error);
    const request=tx.objectStore(name).openCursor();
    request.onsuccess=()=>{
      const row=request.result;
      if(!row)return;
      if(["opmf_acc","1d/opmf_acc"].includes(row.value.key))row.delete();
      row.continue();
    };
  });
}
function source(url,daily=false) {
  const u = new URL(url);
  const p = u.searchParams;
  if (u.origin !== "https://tv-signalr.cht.futures-ai.com" || u.pathname !== "/history" ||
      p.get("agent") !== "futuresai" || p.get("product") !== "web" ||
      !(daily?["D","1D"]:["1"]).includes(p.get("resolution")) || p.has("intraday")) return;
  const s = p.get("symbol") || "";
  const key = s === "TX-1" ? "TX1" : s.startsWith("TX-1#") ? s.slice(5) : "";
  if (series.has(key) && key !== "iv") return key;
}

const localTime=t=>new Date(t+28800000).toISOString().slice(0,16).replace("T"," ");
const columns=["open","high","low","close","volume"];
const required=[columns,["low","high","open"],["close","volume"],["open","low","high"],
                ["low"]];
const labels=["主圖","主散方向","攻擊力道","掛單能量","訂單流"];
// Keep legacy queued versions exportable, but never request IV for new batches.
const keys=[...series].filter(k=>k!=="iv");
let coreOnly=typeof localStorage==="undefined" || localStorage.getItem("tx-scope")!=="all";
const activeKeys=()=>coreOnly?keys.slice(0,4):keys;
function collect(target,text,key,warn,onConflict=()=>{},accept=()=>true){
  const rows=JSON.parse(text).bars;
  if(!Array.isArray(rows)||!rows.length)throw Error("沒有分鐘資料");
  const staged=new Map();
  const fields=required[keys.indexOf(key)];
  let skipped=0,first="";
  for(const row of rows){
    const t=row?.time;
    let reason="";
    if(!Number.isSafeInteger(t)||t%60000||t<Date.UTC(2010,0,1)||t>=Math.floor(Date.now()/60000)*60000){
      reason="無效或未結束分鐘";
    }else{
      const item={time:t};
      for(const field of columns){
        if(!Object.hasOwn(row,field))continue;
        const n=row[field];
        if(n!==null&&(!Number.isFinite(n)||Math.abs(n)>1e15))reason="數值異常";
        item[field]=n;
      }
      if(fields.some(k=>!Object.hasOwn(item,k)))reason="缺必要欄位";
      if(key==="TX1"&&(fields.some(k=>item[k]===null)||item.volume<0||
          item.low>Math.min(item.open,item.close)||item.high<Math.max(item.open,item.close)))reason="主圖價格或成交量異常";
      if(!reason&&!accept(t))continue;
      const old=staged.get(t)||target.get(t);
      if(!reason&&old&&JSON.stringify(old)!==JSON.stringify(item)){
        onConflict(old,item);
        reason="重複分鐘數值衝突，另送隔離";
      }
      if(!reason&&!old)staged.set(t,item);
      if(reason)reason+=" "+localTime(t);
    }
    if(reason){skipped++;first ||= reason}
  }
  if(skipped)warn(first+" 等 "+skipped+" 筆未收");
  return [...staged.values()];
}

// A bit per source per minute. Retain coverage across automatic exports.
const sessions=new Map();
function mark(key,rows){
  const bit=1<<keys.indexOf(key);
  for(const {time} of rows){
    const m=(time/60000+480)%1440;
    const day=m>=525&&m<825;
    if(!day&&m>=300&&m<900)continue;
    const offset=day?m-525:(m+540)%1440;
    const start=time-offset*60000;
    if(!sessions.has(start))sessions.set(start,new Uint8Array(day?300:840));
    sessions.get(start)[offset]|=bit;
  }
}
function gaps(now=Date.now()){
  const result=[];
  for(const [start,masks] of [...sessions].sort(([a],[b])=>b-a)){
    const limit=Math.min(masks.length,Math.floor((now-start)/60000));
    for(let i=0;i<limit;){
      const mask=masks[i],a=i++;
      while(i<limit&&masks[i]===mask)i++;
      const full=(1<<activeKeys().length)-1;
      if((mask&full)===full)continue;
      const missing=labels.slice(0,activeKeys().length).filter((_,j)=>!(mask&(1<<j)));
      result.push(localTime(start+a*60000)+" ～ "+localTime(start+(i-1)*60000).slice(11)+
        " 缺 "+(!mask?"全部":mask===1?(coreOnly?"三組附圖":"四組附圖"):missing.join("、"))+" ("+(i-a)+")");
    }
  }
  return result;
}
