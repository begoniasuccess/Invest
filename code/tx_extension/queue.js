"use strict";
// Separate from the v1 recovery store. Never expire an unconfirmed download.
const CHUNK = 2000, MAX_CHUNKS = 12;
const empty = () => Object.fromEntries([...series].map(k=>[k,[]]));
function split(key, rows) {
  const parts=[];
  for(let i=0;i<rows.length;i+=CHUNK)
    parts.push({key,rows:rows.slice(i,i+CHUNK),state:"pending"});
  return parts;
}
function pack(parts) {
  const payload=empty();
  const seen=Object.fromEntries([...series].map(k=>[k,new Map()]));
  for(const {key,rows} of parts){
    if(!series.has(key))continue;
    for(const row of rows){
      const old=seen[key].get(row.time);
      // Preserve both variants for per-minute quarantine in the local worker.
      if(old && JSON.stringify(old)!==JSON.stringify(row))payload[key].push(row);
      if(!old){seen[key].set(row.time,row);payload[key].push(row)}
    }
  }
  if (!payload.iv.length) delete payload.iv; // Preserve legacy pending IV jobs only.
  return payload;
}
const queueDB=new Promise((resolve,reject)=>{
  const open=indexedDB.open("invest-tx-outbox",1);
  open.onupgradeneeded=()=>{
    const jobs=open.result.createObjectStore("jobs",{keyPath:"id",autoIncrement:true});
    jobs.createIndex("state","state");
    jobs.createIndex("batch","batch");
    open.result.createObjectStore("log",{autoIncrement:true});
  };
  open.onerror=()=>reject(Error("本機佇列無法開啟"));
  open.onsuccess=()=>removeRetired(open.result,'jobs').then(()=>resolve(open.result),reject);
});
async function transaction(name,mode,work){
  const db=await queueDB;
  return new Promise((resolve,reject)=>{
    const tx=db.transaction(name,mode);
    const request=work(tx.objectStore(name));
    tx.oncomplete=()=>resolve(request?.result);
    tx.onabort=()=>reject(Error("本機儲存失敗，請檢查磁碟空間"));
  });
}
function saveParts(parts){return transaction("jobs","readwrite",store=>{
  for(const part of parts)store.add(part);
})}
function waiting(){return transaction("jobs","readonly",s=>s.index("state").getAll("pending",MAX_CHUNKS))}
function countWaiting(){return transaction("jobs","readonly",s=>s.index("state").count("pending"))}
async function confirmBatch(parts,batch){
  await transaction("jobs","readwrite",store=>{
    for(const part of parts)store.put({...part,state:"sent",batch});
    const cursor=store.index("batch").openKeyCursor(IDBKeyRange.upperBound(batch-7*86400000));
    cursor.onsuccess=()=>{
      const c=cursor.result;
      if(c){store.delete(c.primaryKey);c.continue()}
    };
  });
}
async function previousBatch(){
  const last=await transaction("jobs","readonly",s=>s.index("batch").openKeyCursor(null,"prev"));
  if(!last)return null;
  return pack(await transaction("jobs","readonly",s=>s.index("batch").getAll(last.key)));
}
function record(line){
  return transaction("log","readwrite",s=>{
    const req=s.add(line);
    req.onsuccess=()=>{if(req.result>100)s.delete(IDBKeyRange.upperBound(req.result-100))};
  });
}
const readLog=()=>transaction("log","readonly",s=>s.getAll());
async function download(payload,prefix,batch){
  const blob=new Blob([JSON.stringify(payload)],{type:"application/json"});
  if(blob.size>32*1024*1024)throw Error("檔案超過 32 MiB");
  const url=URL.createObjectURL(blob);
  try{
    const result=await chrome.runtime.sendMessage({type:"txExport",url,prefix,batch});
    if(!result?.ok)throw Error(result?.reason||"下載未確認");
  }finally{URL.revokeObjectURL(url)}
}
async function sendOne(parts,batch,write=download,ack=confirmBatch){
  const daily=parts[0].key.startsWith("1d/");
  parts=parts.filter(p=>p.key.startsWith("1d/")===daily);
  const payload=pack(daily?parts.map(p=>({...p,key:p.key.slice(3)})):parts);
  await write(daily?{period:"1d",symbol:"TX-1",bars:payload}:payload,
    daily?"invest-tx-day-":"invest-tx-inbox-",batch);
  await ack(parts,batch);
  return Object.values(payload).reduce((n,v)=>n+v.length,0);
}
