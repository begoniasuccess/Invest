"use strict";
const $ = id => document.getElementById(id);
const colors = ["#007970","#a35409","#3454be","#ad375f","#655490"];
const fmt = val => val == null ? "—" : val.toLocaleString("zh-TW",{maximumFractionDigits:2});
let data, left, size, panels=[], sequence=0;

let average="20";
const viewKey="tx-report-view-v1";
let saved={};
try{saved=JSON.parse(localStorage.getItem(viewKey))||{}}catch{}
const windows=new Map();
for(const [key,value] of Object.entries(saved.windows||{})){
  if(/^[0-9]$/.test(key)&&typeof value?.from==="string"&&typeof value.to==="string"){
    windows.set(Number(key),value);
  }
}
const hiddenPlots=new Set(Array.isArray(saved.hidden)?saved.hidden.filter(k=>typeof k==="string"):[]);
if(["5","20","60"].includes(saved.average))average=saved.average;
if(saved.paint==="classic")$("paint").value="classic";
const initialReport=Number.isInteger(saved.report)&&saved.report>=0&&saved.report<10?saved.report:0;

function remember(){
  if(!data?.dates.length)return;
  const report=Number($("report").value);
  windows.set(report,{from:data.dates[left],to:data.dates[left+size-1]});
  try{
    localStorage.setItem(viewKey,JSON.stringify({report,average,paint:$("paint").value,
      hidden:[...hiddenPlots],windows:Object.fromEntries(windows)}));
  }catch{}
}
function savedRange(dates,interval){
  if(interval){
    const first=dates.findIndex(t=>t>=interval.from);
    const last=dates.findLastIndex(t=>t<=interval.to);
    if(first>=0&&last>=first)return [first,last-first+1];
  }
  const count=Math.min(100,dates.length);
  return [dates.length-count,count];
}
function zoomRange(total,start,count,fraction,inward){
  const n=inward?Math.max(1,Math.min(count-1,Math.round(count*.8))):
    Math.min(total,Math.max(count+1,Math.round(count*1.25)));
  const anchor=start+Math.floor(fraction*count);
  const offset=Math.max(0,Math.min(total-n,anchor-Math.floor(fraction*n)));
  return [offset,n,anchor];
}
function bindChart(canvas){
  let drag=null;
  const width=()=>Math.max(1,canvas.clientWidth-92);
  const fraction=e=>Math.max(0,Math.min(1-Number.EPSILON,
    (e.clientX-canvas.getBoundingClientRect().left)/width()));
  canvas.addEventListener("wheel",e=>{
    const delta=e.deltaY||e.deltaX;
    if(!e.shiftKey||e.ctrlKey||e.metaKey||!delta||drag||!data?.dates.length)return;
    e.preventDefault();
    range(...zoomRange(data.dates.length,left,size,fraction(e),delta<0));
  },{passive:false});
  canvas.onpointerdown=e=>{
    if(e.button!==0||drag||!data?.dates.length||size===data.dates.length)return;
    canvas.setPointerCapture(e.pointerId);
    drag={id:e.pointerId,x:e.clientX,start:left};
    canvas.classList.add("panning");
  };
  canvas.onpointermove=e=>{
    if(!data?.dates.length)return;
    const index=Math.floor(fraction(e)*size);
    if(!drag)return show(left+index);
    if(drag.id!==e.pointerId)return;
    const next=Math.max(0,Math.min(data.dates.length-size,
      drag.start+Math.round((drag.x-e.clientX)*size/width())));
    if(next!==left)range(next,size,next+index);
    else show(left+index);
  };
  canvas.onlostpointercapture=()=>{
    drag=null;
    canvas.classList.remove("panning");
  };
}
$("toolTabs").onclick=e=>{
  const target=e.target.closest("button");
  if(!target)return;
  for(const button of $("toolTabs").querySelectorAll("button")){
    const panel=$(button.getAttribute("aria-controls"));
    panel.hidden=button!==target||!panel.hidden;
    button.setAttribute("aria-expanded",String(!panel.hidden));
    if(panel.id==="auditPanel"&&!panel.hidden&&data?.dates.length)palette();
  }
};
function setAverage(value){
  average=value;
  for(const button of $("avg").children){
    button.classList.toggle("active",button.value===value);
    button.setAttribute("aria-pressed",String(button.value===value));
  }
}
$("avg").onclick=e=>{
  if(e.target.value&&e.target.value!==average){
    setAverage(e.target.value);
    refresh();
  }
};
function addPlotToggle(box,title,id){
  const key=id+":"+title, button=document.createElement("button");
  button.textContent=title;
  function sync(){
    box.hidden=hiddenPlots.has(key);
    button.classList.toggle("active",!box.hidden);
    button.setAttribute("aria-pressed",String(!box.hidden));
    button.title=(box.hidden?"顯示":"隱藏")+title;
  }
  button.onclick=()=>{
    if(box.hidden)hiddenPlots.delete(key);
    else hiddenPlots.add(key);
    sync();
    remember();
    show(left+size-1);
  };
  sync();
  $("panes").append(button);
}
function enableRange(enabled){
  for(const el of ["start","end","latest","minus","plus","all","range"])$(el).disabled=!enabled;
  if(!enabled){
    $("start").value=$("end").value="";
    $("all").classList.remove("active");
  }
}
async function refresh(){
  const seq=++sequence, id=$("report").length?Number($("report").value):initialReport;
  $("averageTools").hidden=id>=6;
  $("barCount").textContent="讀取本機資料中…";
  $("info").textContent=$("alert").textContent="";
  $("panes").replaceChildren();
  enableRange(false);
  $("charts").replaceChildren();
  $("palette").replaceChildren();
  $("legend").textContent="";
  data=null;
  try{
    const res=await fetch("/tx-chips/reports/data?report="+id+"&window="+average);
    if(!res.ok)throw Error();
    const d=await res.json();
    if(seq!==sequence)return;
    data=d;
    if(!$("report").length)d.names.forEach((n,i)=>$("report").add(new Option(n,i)));
    $("report").value=String(id);
    $("barCount").textContent="";
    const issues=[];
    if(d.conflicts)issues.push("來源衝突 "+d.conflicts+" 筆，已留白");
    const conflicts=d.colors.filter(c=>c==="conflict").length;
    if(conflicts)issues.push("色碼衝突 "+conflicts+" 根");
    if(d.pending)issues.push("待配對 "+d.pending+" 組");
    $("alert").textContent=issues.join("　");
    $("info").textContent=(id===9?"60 分 K":"日 K")+" · "+d.dates.length+" 個時間標籤 · "+
      d.conflicts+" 筆同週期來源衝突已留白　"+d.note;
    if(!d.dates.length){$("legend").textContent="尚無資料，請先匯出並匯入。";return}
    enableRange(true);
    panels=[];
    let col=5;
    for(const [title,keys] of [["台指期",[]],...Object.entries(d.plots)]){
      const box=document.createElement("article"), head=document.createElement("b"), canvas=document.createElement("canvas");
      head.textContent=title;
      box.append(head,canvas);
      $("charts").append(box);
      if(keys.length){
        const valid=d.values.flatMap((r,i)=>r[col]!=null?[i]:[]);
        const coverage=document.createElement("small");
        coverage.textContent=valid.length?"　"+d.dates[valid[0]]+" – "+d.dates[valid.at(-1)]+" · "+valid.length+" 筆":"　尚無有效值";
        box.append(coverage);
      }
      const labels=keys.map((key,i)=>{
        const el=document.createElement("span");
        el.style.color=colors[i];
        box.insertBefore(el,canvas);
        return {el,key,index:col++};
      });
      panels.push({canvas,labels});
      addPlotToggle(box,title,id);
      bindChart(canvas);
    }
    range(...savedRange(d.dates,windows.get(id)));
  }catch{
    if(seq!==sequence)return;
    $("barCount").textContent="";
    $("alert").textContent="無法讀取日報，請檢查本機資料庫。";
  }
}
const validColor=s=>/^[a-f0-9]{6}$/.test(s);
function palette(){
  const panel=$("palette");
  panel.replaceChildren();
  if($("paint").value!=="site")return;
  const all=data.colors.filter(validColor);
  const visible=data.colors.slice(left,left+size).filter(validColor).length;
  panel.textContent="本段已核對 "+visible+" / "+size+" 根 · 全報表 "+all.length+" 根";
  for(const hex of new Set(all)){
    const dot=document.createElement("i");
    dot.title="#"+hex;
    dot.style.cssText="width:15px;height:15px;border-radius:3px;background:#"+hex;
    panel.append(dot);
  }
  const note=document.createElement("small");
  note.textContent="空心表示未核對或有衝突 · 待配對 "+data.pending+" 組 · 色碼衝突 "+
    data.colors.filter(c=>c==="conflict").length+" 根";
  panel.append(note);
}
$("paint").onchange=()=>range(left,size);
function range(start,count,cursor){
  if(!data?.dates.length)return;
  size=Math.max(1,Math.min(count,data.dates.length));
  left=Math.max(0,Math.min(start,data.dates.length-size));
  $("range").max=data.dates.length-size;
  $("range").value=left;
  $("range").disabled=$("minus").disabled=size===data.dates.length;
  $("plus").disabled=size===1;
  $("latest").disabled=left+size===data.dates.length;
  $("all").classList.toggle("active",size===data.dates.length);
  $("barCount").textContent=(+$("report").value===9?"60 分 K":"日 K")+" · "+fmt(size)+" 根";
  $("start").value=data.dates[left].slice(0,10);
  $("end").value=data.dates[left+size-1].slice(0,10);
  if(!$("auditPanel").hidden)palette();
  show(cursor??left+size-1);
  remember();
}
function show(pos){
  const current=data.values[pos], rows=data.values.slice(left,left+size);
  const date=document.createElement("b");
  date.textContent=data.dates[pos];
  $("legend").replaceChildren(date,"　"+["開","高","低","收","量"].map((s,i)=>s+" "+fmt(current[i])).join("　"));
  if($("paint").value==="site"){
    const color=data.colors[pos];
    $("legend").append("　"+(validColor(color)?"#"+color.toUpperCase():color==="conflict"?"色碼衝突":"尚無核對色碼"));
  }
  for(const {canvas,labels} of panels){
    if(canvas.parentElement.hidden)continue;
    labels.forEach(({key,index,el})=>el.textContent=key+" "+fmt(current[index]));
    const w=canvas.clientWidth,h=labels.length?128:212,ratio=window.devicePixelRatio||1;
    canvas.style.height=h+"px";
    canvas.width=w*ratio;canvas.height=h*ratio;
    const ctx=canvas.getContext("2d");
    ctx.scale(ratio,ratio);
    const cols=labels.length?labels.map(l=>l.index):[1,2];
    const vals=rows.flatMap(r=>cols.map(i=>r[i])).filter(Number.isFinite);
    if(!vals.length){ctx.fillText("目前區間無有效值",10,40);continue}
    const low=Math.min(...vals), high=Math.max(...vals), step=(w-92)/size;
    const x=i=>(i+.5)*step, y=v=>12+(high-v)*(h-44)/(high-low||1);
    ctx.font="11px system-ui";
    ctx.fillStyle="#536575";
    for(let j=0;j<=3;j++){
      const v=low+(high-low)*j/3;
      ctx.fillText(fmt(v),w-86,y(v)+4);
      ctx.fillStyle="#e3ebef";ctx.fillRect(0,y(v),w-92,1);ctx.fillStyle="#536575";
    }
    for(let j=0;j<Math.min(size,Math.max(1,Math.floor((w-92)/130)));j++){
      const i=Math.floor(j*size/Math.max(1,Math.floor((w-92)/130)));
      ctx.fillText(data.dates[left+i],x(i),h-5);
    }
    if(!labels.length){
      rows.forEach(([o,hi,lo,c],i)=>{
        if(o==null)return;
        const site=$("paint").value==="site", hex=data.colors[left+i];
        ctx.fillStyle=site?"#4a5568":c>=o?"#d44558":"#00816c";
        ctx.fillRect(x(i),y(hi),1,Math.max(1,y(lo)-y(hi)));
        const box=[Math.round(x(i)-step*.32),Math.round(y(Math.max(o,c))),Math.max(1,Math.round(step*.64)),Math.max(1,Math.round(Math.abs(y(o)-y(c))))];
        if(site&&!validColor(hex)){
          ctx.fillStyle="white";ctx.fillRect(...box);
          ctx.strokeStyle="#95a4b5";ctx.strokeRect(...box);
        }else{
          if(site)ctx.fillStyle="#"+hex;
          ctx.fillRect(...box);
        }
      });
    }else labels.forEach(({index},k)=>{
      ctx.strokeStyle=colors[k];ctx.lineWidth=1.6;ctx.beginPath();
      rows.forEach((row,i)=>{
        if(row[index]==null)return;
        if(rows[i-1]?.[index]==null)ctx.moveTo(x(i),y(row[index]));
        ctx.lineTo(x(i)+.2,y(row[index]));
      });
      ctx.stroke();
      if(current[index]!=null){
        ctx.fillStyle=colors[k];ctx.beginPath();ctx.arc(x(pos-left),y(current[index]),3,0,Math.PI*2);ctx.fill();
      }
    });
    ctx.fillStyle="#19375280";ctx.fillRect(x(pos-left),0,1,h-23);
  }
}
$("start").onchange=$("end").onchange=()=>{
  if(!data)return;
  const a=data.dates.findIndex(d=>d.slice(0,10)>=$("start").value);
  const b=data.dates.findLastIndex(d=>d.slice(0,10)<=$("end").value);
  if(a>=0&&b>=a)range(a,b-a+1);
  else range(left,size);
};
$("range").oninput=()=>range(+$("range").value,size);
$("all").onclick=()=>range(0,Infinity);
for(const [id,scale] of [["minus",2],["plus",.5]]){
  $(id).onclick=()=>{const count=Math.max(1,Math.floor(size*scale));range(left+size-count,count)};
}
$("sync").onclick=async()=>{
  $("sync").disabled=true;
  $("status").textContent="核對下載檔中…";
  try{
    const res=await fetch("/tx-chips/reports/sync",{method:"POST",headers:{"X-Invest-Local":"1"}});
    if(!res.ok)throw Error();
    const r=await res.json();
    $("status").textContent="匯入 "+r.files+" 份，新加入 "+r.added+" 筆來源列。"+r.errors.join("、");
    await refresh();
  }catch{$("status").textContent="匯入失敗，原檔保留。"}
  finally{$("sync").disabled=false}
};
$("report").onchange=()=>refresh();
$("refresh").onclick=()=>refresh();
$("latest").onclick=()=>range(data.dates.length-size,size);
setAverage(average);
window.onresize=()=>{if(data?.dates.length)show(left+size-1)};
refresh();
