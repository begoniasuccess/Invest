"use strict";
const data = Object.fromEntries([...series].map(k=>[k,new Map()]));
let errors = 0, pending = 0;
let sending = false, notice = "";
const folder = "Invest-TX-Inbox";
const snapshot = ()=>Object.fromEntries(Object.entries(data).map(([k,v])=>[k,[...v.values()]]));
const localTime = t=>new Date(t+28800000).toISOString().slice(0,16).replace("T"," ");

function downloadFinished(id){
  return new Promise((resolve,reject)=>{
    const limit=Date.now()+120000;
    async function check(){
      try {
        const [file]=await chrome.downloads.search({id});
        if(!file || file.state==="interrupted" || Date.now()>limit)throw Error();
        if(file.state==="complete"){
          const parts=file.filename.replaceAll("\\","/").split("/");
          if(parts.at(-2)!==folder || !/^invest-tx-1m-\d{13}\.json$/.test(parts.at(-1)))throw Error();
          resolve();
        } else setTimeout(check,750);
      }catch{reject(Error())}
    }
    check();
  });
}

async function deliver(permissions=chrome.permissions){
  if(sending || pending)return;
  sending=true;
  notice="正在儲存…";
  let url;
  try {
    if(!await permissions.request({permissions:["downloads"]})){
      notice="未授權。可另存 JSON 後自行放入收件匣。";
      return;
    }
    if(pending){notice="新回應仍在讀取，請稍後再送出。";return}
    const payload=snapshot();
    const blob=new Blob([JSON.stringify(payload)],{type:"application/json"});
    if(blob.size>32*1024*1024){notice="檔案過大，請先另存並分批處理。";return}
    url=URL.createObjectURL(blob);
    const id=await chrome.downloads.download({url,filename:folder+"/invest-tx-1m-"+Date.now()+".json",
      conflictAction:"uniquify",saveAs:false});
    await downloadFinished(id);
    for(const [key,rows] of Object.entries(payload)){
      for(const row of rows)if(data[key].get(row.time)===row)data[key].delete(row.time);
    }
    notice="已存入下載目錄的收件匣。請到 Dashboard 確認入庫結果。";
  }catch{notice="未確認檔案進入指定資料夾，已保留本批。請核對下載紀錄。"}
  finally{if(url)URL.revokeObjectURL(url);sending=false}
}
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
    const save = doc.querySelector("#save");
    const send = doc.querySelector("#deliver");
    send.onclick = ()=>deliver(win.chrome.permissions);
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
    function download(payload){
      const a = doc.createElement("a");
      a.href = win.URL.createObjectURL(new Blob([JSON.stringify(payload)],{type:"application/json"}));
      a.download = "invest-tx-1m-"+Date.now()+".json";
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
