"use strict";
const data = Object.fromEntries([...series].map(k=>[k,new Map()]));
let errors = 0, pending = 0;
let sending = false, notice = "";

const snapshot = ()=>Object.fromEntries(Object.entries(data).map(([k,v])=>[k,[...v.values()]]));
const localTime = t=>new Date(t+28800000).toISOString().slice(0,16).replace("T"," ");

function deliver(download){
  if(sending || pending)return;
  sending=true;
  try {
    const count=Object.values(data).reduce((n,m)=>n+m.size,0);
    if(!count)return;
    const next=Math.max(Date.now(),session+1);
    download(snapshot(),"invest-tx-inbox-");
    if(storageFailed || saved!==count){
      notice="已請 Chrome 下載，備份不完整，保留本批。請先核對下載結果。";
      return;
    }
    notice="已請 Chrome 下載 "+count+" 筆"+(errors?"（異常 "+errors+" 次，請核對缺段）":"")+
      "。已開始新批次，請於 Dashboard 確認入庫。";
    session=next;
    for(const group of Object.values(data))group.clear();
    saved=errors=0;
  }catch{
    notice="無法下載或超過 32 MB，請另存 JSON。";
  }finally{sending=false}
}

let saved = 0, storageFailed = false;
// Each batch keeps its own recovery key, including within one DevTools session.
let session = Date.now();
const historyDB = typeof indexedDB === "undefined" ? null : new Promise(resolve=>{
  const open = indexedDB.open("invest-tx-minute",1);
  open.onupgradeneeded = ()=>open.result.createObjectStore("chunks",{autoIncrement:true})
    .createIndex("session","session");
  open.onerror = ()=>{ storageFailed=true; resolve(null); };
  open.onsuccess = ()=>resolve(open.result);
});

async function persist(key, rows){
  pending++;
  try {
    const db = await historyDB;
    if(!db)throw Error();
    await new Promise((resolve,reject)=>{
      const tx = db.transaction("chunks","readwrite");
      const store = tx.objectStore("chunks");
      store.add({session,key,rows});
      // Retain at most the last seven days of local recovery records.
      const old = store.index("session").openKeyCursor(IDBKeyRange.upperBound(session-7*86400000));
      old.onsuccess = ()=>{
        const cursor=old.result;
        if(cursor){store.delete(cursor.primaryKey);cursor.continue()}
      };
      tx.oncomplete = resolve;
      tx.onabort = reject;
    });
    saved += rows.length;
  } catch { storageFailed=true; }
  finally { pending--; }
}

async function recover(){
  const db = await historyDB;
  if(!db) throw Error();
  return new Promise((resolve,reject)=>{
    const idx = db.transaction("chunks").objectStore("chunks").index("session");
    const last = idx.openKeyCursor(IDBKeyRange.bound(session-7*86400000,session,false,true),"prev");
    last.onerror = reject;
    last.onsuccess = ()=>{
      if(!last.result){resolve(null);return}
      const read = idx.getAll(last.result.key);
      read.onerror = reject;
      read.onsuccess = ()=>{
        const groups = Object.fromEntries([...series].map(k=>[k,[]]));
        for(const entry of read.result)groups[entry.key].push(...entry.rows);
        resolve(groups);
      };
    };
  });
}
chrome.devtools.network.onRequestFinished.addListener(req=>{
  if (req.request.method !== "GET") return;
  let key;
  try { key = source(req.request.url); } catch { return; }
  if (!key) return;
  if (req.response.status !== 200) { errors++; return; }
  pending++;
  req.getContent((body, encoding)=>{
    try {
      const rows=collect(data[key], encoding === "base64" ? atob(body) : body);
      if(rows.length && historyDB)persist(key,rows);
    }
    catch { errors++; }
    finally { pending--; }
  });
});
chrome.devtools.panels.create("Invest TX", "", "panel.html", panel=>{
  let timer;
  panel.onShown.addListener(win=>{
    const doc = win.document;
    const save = doc.querySelector("#save");
    const send = doc.querySelector("#deliver");
    send.onclick = ()=>{deliver(download);update()};
    let last="";
    function update(){
      const entries = Object.entries(data);
      const sizes=entries.map(([,v])=>v.size).join(",");
      if(sizes!==last){
        last=sizes;
        doc.querySelector("pre").textContent = entries.map(([k,v])=>{
          const times=[...v.keys()];
          return k.padEnd(18)+String(v.size).padStart(6)+(times.length?
            "  "+localTime(Math.min(...times))+" ～ "+localTime(Math.max(...times)):"");
        }).join("\n");
      }
      doc.querySelector("output").textContent=notice;
      doc.querySelector("p").textContent = "讀取中 "+pending+"　異常 "+errors+"　暫存 "+saved+" 筆"+
        (entries.some(([,v])=>v.size>=22000) ? "　接近每組 30,000 筆上限，請先送出再往前載入。" : "")+
        (storageFailed ? "　暫存失敗，關閉前請先匯出。" : "")+
        (errors ? "　部分回應未收錄，請核對缺段。" : "");
      save.disabled = send.disabled = sending || !!pending || !entries.some(([,v])=>v.size);
    }
    function download(payload,prefix="invest-tx-1m-"){
      const a = doc.createElement("a");
      const blob=new Blob([JSON.stringify(payload)],{type:"application/json"});
      if(prefix==="invest-tx-inbox-" && blob.size>32*1024*1024)throw Error();
      a.href = win.URL.createObjectURL(blob);
      a.download = prefix+Date.now()+".json";
      a.click();
      setTimeout(()=>win.URL.revokeObjectURL(a.href),10000);
    }
    save.onclick = ()=>download(snapshot());
    doc.querySelector("#recover").onclick = async()=>{
      try {
        const payload=await recover();
        if(payload)download(payload);
        notice = payload ? "已匯出上次暫存" : "七天內無上次暫存";
      } catch { notice="暫存無法讀取"; }
    };
    clearInterval(timer);
    update();
    timer = setInterval(update,1000);
  });
  panel.onHidden.addListener(()=>clearInterval(timer));
});
