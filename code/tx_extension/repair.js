"use strict";
// Read only the visible TX chart. No requests, panning, volume synthesis or page storage.
function sampleVisible(id,count){
  if(location.origin!=="https://alpha.futures-ai.com"||location.pathname!=="/quote")return "請開啟期天經典看盤";
  const frames=[...document.querySelectorAll("iframe")].filter(f=>
    f.getBoundingClientRect().width>250 && f.contentDocument?.location.pathname.includes("/charting_library"));
  if(frames.length!==1)return "找不到唯一的圖表窗格";
  const doc=frames[0].contentDocument,win=doc.defaultView;
  const rect=c=>c.getBoundingClientRect();
  const canvases=[...doc.querySelectorAll("canvas")].filter(c=>rect(c).width>220&&rect(c).height>10);
  const plot=canvases.find(c=>rect(c).height>75);
  if(!plot)return "請展開主圖";
  const box=rect(plot);
  const title=["台指期","Volume","主散方向","攻擊力道","掛單能量","選擇權金流","選擇權訂單流","隱含波動率","價平時間價值"];
  const cleanText=s=>s.replace(/[\u200b-\u200f\u202a-\u202e\u2066-\u2069]/g,"").replace(/−/g,"-").trim();
  function legends(){
    const walker=doc.createTreeWalker(doc.body,4),texts=[];
    while(walker.nextNode()){
      const node=walker.currentNode,text=cleanText(node.data);
      if(text&&node.parentElement?.getClientRects().length)texts.push(text);
    }
    if(![...doc.querySelectorAll("input")].some(n=>n.value==="TX-1")&&!texts.includes("TX-1"))
      throw Error("只支援 TX-1");
    const start=texts.findIndex((t,j)=>t.includes(title[0])&&texts.slice(j,j+9).join("").includes("TFE"));
    if(start<0||!/台指期[^0-9]{0,8}1[^0-9]{0,8}TFE/.test(texts.slice(start,start+9).join("")))
      throw Error("請確認台指期 1 分 K");
    const fields=["開=","高=","低=","收="];
    const result=[fields.map(k=>{
      const i=texts.indexOf(k,start);
      if(i<0||i>start+22)throw Error("未讀到主圖 "+k);
      return texts[i+1];
    })];
    for(let i=1;i<title.length;i++){
      const pos=texts.indexOf(title[i],start);
      const nums=texts.slice(pos+1,pos+1+[0,1,3,2,3,4,1,1,1][i]);
      if(pos<0||!nums.every(n=>/^-?[\d,]+(?:\.\d+)?[KMB]?$/.test(n)))
        throw Error("未讀到 "+title[i]+"，請展開全部附圖");
      result.push(nums);
    }
    return result;
  }
  const result={rows:[],done:false};
  const target=doc.elementFromPoint(box.left+box.width/2,box.top+box.height*.72);
  if(!target)return "找不到十字游標";
  const restore=[];
  let stamp="",cancelled=false;
  const stop=()=>{cancelled=true};
  function finish(reason){
    if(result.done)return;
    for(const undo of restore)undo();
    doc.removeEventListener("mousemove",interrupt,true);
    result.error=reason;
    result.done=true;
    setTimeout(()=>{delete window[id]},30000);
  }
  function interrupt(e){if(e.isTrusted)stop()}
  window[id]=result;
  try{
    // Observe only date strings painted on visible chart canvases; always restore the instance method.
    for(const canvas of canvases){
      const ctx=canvas.getContext("2d");
      if(!ctx)continue;
      const original=ctx.fillText,own=Object.hasOwn(ctx,"fillText");
      const observe=function(input,...args){
        let value=input;
        if(typeof value==="string")value=cleanText(value);
        if(typeof value==="string"&&/^20\d\d-\d\d-\d\d\s+\d\d:\d\d$/.test(value.trim()))
          stamp=value.trim().replace(/\s+/g," ");
        return original.call(this,input,...args);
      };
      ctx.fillText=observe;
      restore.push(()=>{if(ctx.fillText===observe){if(own)ctx.fillText=original;else delete ctx.fillText}});
    }
    doc.addEventListener("mousemove",interrupt,true);
    const options={bubbles:true,view:win,clientX:Math.floor(box.left+box.width/2),clientY:Math.floor(box.top+box.height*.72)};
    for(const type of ["mouseover","mouseenter"])target.dispatchEvent(new win.MouseEvent(type,options));
    const pause=ms=>new Promise(resolve=>setTimeout(resolve,ms));
    setTimeout(()=>finish("讀取逾時"),15000);
    (async()=>{
      let last="",blank=0;
      for(let dx=0;dx<Math.min(120,box.width*.4)&&result.rows.length<count;dx++){
        if(result.done||cancelled)throw Error("游標移動，請重新核對");
        stamp="";
        target.dispatchEvent(new win.MouseEvent("mousemove",{bubbles:true,view:win,
          clientX:Math.floor(box.left+box.width/2)+dx,clientY:Math.floor(box.top+box.height*.72)}));
        await pause(90);
        if(!stamp){
          if(++blank>14)throw Error("無法確認時間軸標記");
          continue;
        }
        blank=0;
        if(stamp===last)continue;
        const first=stamp,values=legends();
        await pause(45);
        if(cancelled||stamp!==first||JSON.stringify(legends())!==JSON.stringify(values))
          throw Error("游標或數值未穩定");
        result.rows.push({stamp:first,values});
        last=first;
      }
      finish(result.rows.length===count?"":"樣本不足");
    })().catch(e=>finish(e.message));
  }catch{finish("圖表未支援時間核對")}
  return "";
}

function compareRepair(samples,refs,count,now=Date.now()){
  if(!Array.isArray(samples)||samples.length!==count||count<3||count>10)throw Error("樣本不足");
  const payload=empty(),details=[];
  let prev=0,matched=0;
  for(const {stamp,values} of samples){
    if(!/^20\d\d-\d\d-\d\d \d\d:\d\d$/.test(stamp))throw Error("時間格式錯誤");
    const time=Date.parse(stamp.replace(" ","T")+"+08:00");
    if(!Number.isFinite(time)||localTime(time)!==stamp||time+60000>now||prev&&time!==prev+60000)
      throw Error("時間不連續或尚未收盤，請放大圖表並避開休市時段");
    prev=time;
    const sizes=[4,1,3,2,3,4,1,1,1];
    if(values.length!==sizes.length||sizes.some((n,i)=>!Array.isArray(values[i])||values[i].length!==n))
      throw Error("圖例欄位缺漏");
    const row=values.flat();
    if(row.length!==required.flat().length)throw Error("欄位數不符");
    const issues=[];
    let index=0;
    for(const [i,key] of keys.entries()){
      const raw=refs[key].get(time);
      if(!raw||raw.time!==time){issues.push(labels[i]+"缺 API");index+=required[i].length;continue}
      for(const col of required[i]){
        const s=String(row[index++]).replace(/,/g,"");
        const m=s.match(/^(-?\d+(?:\.\d+)?)([KMB]?)$/);
        const number=m?Number(m[1]+"e"+({"":0,K:3,M:6,B:9}[m[2]])):NaN;
        if(!Number.isFinite(raw[col])||number!==raw[col])issues.push(labels[i]+"."+col);
        else matched++;
      }
      payload[key].push(raw);
    }
    details.push(stamp+" "+(issues.length?issues.join("、"):"全部符合"));
  }
  return {matched,details,payload:matched===count*required.flat().length?payload:null};
}

function evaluateChart(code){
  return new Promise((resolve,reject)=>chrome.devtools.inspectedWindow.eval(code,(value,error)=>{
    if(error)reject(Error("圖表讀取失敗"));
    else resolve(value);
  }));
}
// Only retain raw rows matching requested timestamps. Cap work on each explicit check.
async function repairSources(samples,deep=false){
  const refs=Object.fromEntries(keys.map(k=>[k,new Map()]));
  const stamps=new Set(samples.map(s=>Date.parse(s.stamp.replace(" ","T")+"+08:00")));
  for(const key of keys)for(const time of stamps){
    if(recent[key].has(time))refs[key].set(time,recent[key].get(time));
  }
  const complete=()=>keys.every(k=>refs[k].size===stamps.size);
  if(!complete()){
    for(const [db,name] of [[await queueDB,"jobs"],[await historyDB,"chunks"]]){
      if(!db)continue;
      await new Promise((resolve,reject)=>{
        let n=0;
        const tx=db.transaction(name);
        const req=tx.objectStore(name).openCursor(null,"prev");
        tx.onabort=()=>reject(Error("無法讀取本機備份"));
        req.onsuccess=()=>{
          const cursor=req.result;
          if(!cursor)return resolve();
          const {key,rows}=cursor.value;
          if(keys.includes(key))for(const row of rows){
            if(!stamps.has(row.time))continue;
            const old=refs[key].get(row.time);
            if(old&&columns.some(k=>old[k]!==row[k]))return reject(Error("備份與本次 API 不一致，請核對"));
            refs[key].set(row.time,row);
          }
          n+=rows.length;
          if(complete()||n>=(deep?5000000:120000))return resolve();
          cursor.continue();
        };
      });
      if(complete())break;
    }
  }
  return refs;
}

function bindRepair(el){
  let approved=null;
  const test=el("checkChart"),send=el("sendChart"),out=el("comparison");
  test.onclick=async()=>{
    approved=null;
    test.disabled=send.disabled=true;
    const id="investTX"+crypto.randomUUID().replaceAll("-","");
    const count=Number(el("samples").value);
    out.textContent="讀取圖中央，請勿移動圖表…";
    try{
      if(![3,5,10].includes(count))throw Error("樣本數錯誤");
      const error=await evaluateChart("("+sampleVisible.toString()+")("+JSON.stringify(id)+","+count+")");
      if(error)throw Error(error);
      for(let i=0;i<66;i++){
        await new Promise(r=>setTimeout(r,250));
        const result=await evaluateChart("window."+id+"?.done ? window."+id+" : null");
        if(!result)continue;
        if(result.error)throw Error(result.error);
        await chain;
        const deep=el("deepRepair").checked;
        el("deepRepair").checked=false;
        out.textContent=deep?"逐批核對本機備份，請稍候…":"核對近期 API…";
        const refs=await repairSources(result.rows,deep);
        const report=compareRepair(result.rows,refs,count);
        out.textContent=report.details.join("\n")+"\n符合 "+report.matched+" / "+count*required.flat().length+
          (report.payload?"，可交回原始 API":"，未送出");
        approved=report.payload;
        send.disabled=!approved;
        return;
      }
      throw Error("逾時或分頁已變更");
    }catch(e){out.textContent=String(e.message).slice(0,120)+"，未送出"}
    finally{test.disabled=false}
  };
  send.onclick=async()=>{
    if(!approved||send.disabled||stopped)return;
    send.disabled=test.disabled=true;
    try{
      const parts=activeKeys().flatMap(k=>split(k,approved[k]));
      if(parts.some(part=>part.rows.some(row=>Object.keys(row).some(k=>k!=="time"&&!columns.includes(k)))))
        throw Error("備份包含無關欄位");
      await saveParts(parts);
      approved=null;
      out.textContent+="\n已交付核對一致的 API 原始列，請至 Dashboard 確認。";
      queued=await countWaiting();
      schedule(0);
    }catch{out.textContent+="\n請檢查待送佇列和磁碟空間"}
    finally{test.disabled=false}
  };
}
