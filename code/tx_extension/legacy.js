"use strict";
const historyDB = typeof indexedDB === "undefined" ? null : new Promise(resolve=>{
  const open = indexedDB.open("invest-tx-minute",1);
  open.onupgradeneeded = ()=>open.result.createObjectStore("chunks",{autoIncrement:true})
    .createIndex("session","session");
  open.onerror = ()=>{ resolve(null); };
  open.onsuccess = ()=>removeRetired(open.result,'chunks').then(()=>resolve(open.result),()=>resolve(null));
});

async function recover(){
  const session=Date.now();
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
        for(const entry of read.result)groups[entry.key]?.push(...entry.rows);
        resolve(groups);
      };
    };
  });
}
