"use strict";
const data = Object.fromEntries([...series].map(k=>[k,new Map()]));
let errors = 0, pending = 0;
chrome.devtools.network.onRequestFinished.addListener(req=>{
  if (req.request.method !== "GET") return;
  let key;
  try { key = source(req.request.url); } catch { return; }
  if (!key) return;
  if (req.response.status !== 200) { errors++; return; }
  pending++;
  req.getContent((body, encoding)=>{
    try { collect(data[key], encoding === "base64" ? atob(body) : body); }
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
      doc.querySelector("p").textContent = "讀取中 "+pending+"　異常 "+errors+
        (errors ? "　部分回應未收錄，請核對缺段。" : "");
      save.disabled = !!pending || !entries.some(([,v])=>v.size);
    }
    save.onclick = ()=>{
      const payload = Object.fromEntries(Object.entries(data).map(([k,v])=>[k,[...v.values()]]));
      const a = doc.createElement("a");
      a.href = win.URL.createObjectURL(new Blob([JSON.stringify(payload)],{type:"application/json"}));
      a.download = "invest-tx-1m-"+Date.now()+".json";
      a.click();
      setTimeout(()=>win.URL.revokeObjectURL(a.href),10000);
    };
    clearInterval(timer);
    update();
    timer = setInterval(update,1000);
  });
  panel.onHidden.addListener(()=>clearInterval(timer));
});
