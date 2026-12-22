"use strict";
const data = Object.fromEntries([...series].map(k=>[k,new Map()]));
let errors = 0, pending = 0;
let saved = 0, storageFailed = false;
const session = Date.now();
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
    const save = doc.querySelector("button");
    function update(){
      const entries = Object.entries(data);
      doc.querySelector("pre").textContent = entries.map(([k,v])=>k.padEnd(20)+v.size).join("\n");
      doc.querySelector("p").textContent = "讀取中 "+pending+"　異常 "+errors+"　暫存 "+saved+" 筆"+
        (storageFailed ? "　暫存失敗，關閉前請先匯出。" : "")+
        (errors ? "　部分回應未收錄，請核對缺段。" : "");
      save.disabled = !!pending || !entries.some(([,v])=>v.size);
    }
    function download(payload){
      const a = doc.createElement("a");
      a.href = win.URL.createObjectURL(new Blob([JSON.stringify(payload)],{type:"application/json"}));
      a.download = "invest-tx-1m-"+Date.now()+".json";
      a.click();
      setTimeout(()=>win.URL.revokeObjectURL(a.href),10000);
    }
    save.onclick = ()=>download(Object.fromEntries(Object.entries(data).map(([k,v])=>[k,[...v.values()]])));
    doc.querySelector("#recover").onclick = async()=>{
      const msg = doc.querySelector("output");
      try {
        const payload=await recover();
        if(payload)download(payload);
        msg.textContent = payload ? "已匯出上次暫存" : "七天內無上次暫存";
      } catch { msg.textContent="暫存無法讀取"; }
    };
    clearInterval(timer);
    update();
    timer = setInterval(update,1000);
  });
  panel.onHidden.addListener(()=>clearInterval(timer));
});
