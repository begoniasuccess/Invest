"use strict";
const $=id=>document.getElementById(id);
const el=(tag,value)=>{const node=document.createElement(tag);if(value!=null)node.textContent=value;return node};
const count=n=>n+" 天";
let dataset, selected=-1;
function nextDate(r){
  const columns=[r.colors,...Object.values(r.sources)];
  const i=r.dates.findLastIndex((_,j)=>columns.some(col=>"缺" in col[j]||"缺欄" in col[j]));
  if(i>=0)return r.dates[i].replaceAll("-","/");
  if(!r.dates.length)return "尚無主圖";
  if(r.notices.length||columns.some(col=>col.some(v=>"衝突" in v||"待入庫" in v)))return "待核對";
  return "目前範圍已齊";
}
function summarize(r){
  const indices=r.dates.map((_,i)=>i).filter(i=>
    (!$("from").value||r.dates[i]>=$("from").value)&&(!$("to").value||r.dates[i]<=$("to").value));
  const entries=[], missing=new Set(), flagged=new Set(), sources=[];
  function section(name,records,type){
    const isGap=v=>"缺" in v||"缺欄" in v;
    const received=v=>!isGap(v)&&!("衝突" in v||"待入庫" in v);
    const partial=v=>Object.values(v).some(t=>t.length>0);
    const observed=v=>!isGap(v)||partial(v);
    const first=records.findIndex(observed),last=records.findLastIndex(observed);
    for(const i of indices){
      for(const [reason,time] of Object.entries(records[i])){
        const gap=reason==="缺"||reason==="缺欄";
        let kind=reason==="原始空值"?reason:"待核對";
        if(gap){
          kind=first<0?"尚無資料":i<first?"較早未收":i>last?"近期未收":"區間缺段";
          if(kind==="區間缺段")missing.add(i);
        }else flagged.add(i);
        entries.push({i,type,kind,label:name+(reason==="缺"?"":" · "+reason)+(time?" "+time:"")});
      }
    }
    const ok=indices.filter(i=>received(records[i]));
    sources.push({name,ok});
    return ok;
  }
  const apiSources=Object.entries(r.sources).map(([name,v])=>new Set(section(name,v,"api")));
  const api=indices.filter(i=>apiSources.every(s=>s.has(i)));
  const color=section("K 棒色階",r.colors,"color");
  return {r,indices,api,color,entries,sources,missing,flagged};
}
function span(dates,ok){
  if(!ok.length)return "—";
  return dates[ok[0]]+(ok.length>1?" ～ "+dates[ok.at(-1)]:"");
}
function meter(s,ok){
  const td=el("td"), total=s.indices.length;
  if(!total){td.textContent="無適用日期";return td}
  const bar=el("progress");bar.max=total;bar.value=ok.length;
  td.append(bar,ok.length+" / "+total+" · "+(100*ok.length/total).toFixed(1)+"%",
    el("small",span(s.r.dates,ok)));
  return td;
}
function select(i){
  selected=i;
  [...$("list").children].forEach((tr,j)=>tr.classList.toggle("active",j===i));
  $("detail").hidden=i<0;
  if(i<0)return;
  $("title").textContent=dataset.reports[i].name+" · 明細";
  const invalid=$("from").value&&$("to").value&&$("from").value>$("to").value;
  $("metrics").replaceChildren();
  $("issues").replaceChildren();
  $("days").replaceChildren();
  if(invalid){$("summary").textContent="起日不得晚於迄日";return}
  const s=summarize(dataset.reports[i]),row=el("tr");
  row.append(el("td",s.r.name),meter(s,s.api),meter(s,s.color),el("td",count(s.missing.size)),el("td",count(s.flagged.size)));
  $("metrics").append(row);
  const groups=new Map(),scope=$("scope").value,filter=$("filter").value;
  for(const e of s.entries){
    if((scope!=="all"&&scope!==e.type)||(filter&&filter!==e.kind))continue;
    if(!groups.has(e.kind))groups.set(e.kind,new Map());
    const days=groups.get(e.kind);
    if(!days.has(e.i))days.set(e.i,[]);
    days.get(e.i).push(e.label);
  }
  const ranges=[],order=["區間缺段","近期未收","較早未收","尚無資料","待核對","原始空值"];
  for(const kind of order){
    const days=groups.get(kind);
    if(!days)continue;
    for(const [idx,labels] of [...days].sort((a,b)=>b[0]-a[0])){
      const label=labels.join("、"), prev=ranges.at(-1);
      if(prev&&prev.kind===kind&&prev.label===label&&prev.days.at(-1)===idx+1)prev.days.push(idx);
      else ranges.push({kind,label,days:[idx]});
    }
  }
  $("summary").textContent=[...new Set(s.r.notices),...order.filter(k=>groups.has(k)).map(k=>k+" "+count(groups.get(k).size))].join("　")||"目前篩選沒有待列日期";
  $("issues").replaceChildren();
  for(const {kind,label,days} of ranges){
    const tr=el("tr"),cell=el("td"),box=el("details");
    box.append(el("summary",span(s.r.dates,days.reverse())));
    box.ontoggle=()=>{if(box.open&&box.children.length===1){
      const p=el("p",days.map(i=>s.r.dates[i]).join("、"));
      p.style.cssText="max-width:345px;white-space:normal";box.append(p);
    }};
    cell.append(box);
    tr.append(cell,el("td",days.length),el("td",kind),el("td",label));
    $("issues").append(tr);
  }
  $("days").replaceChildren(...s.sources.map(({name,ok})=>
    el("p",name+"　"+ok.length+" / "+s.indices.length+" 天　"+span(s.r.dates,ok))));
}
function render(){
  if(!dataset)return;
  $("message").textContent="每張報表顯示 API 或色階最近缺少的交易日。點選報表可查看詳情。";
  $("list").replaceChildren();
  dataset.reports.forEach((r,i)=>{
    const tr=el("tr"),cell=el("td"),btn=el("button","查看 ↓");
    btn.setAttribute("aria-label","查看"+r.name+"明細");
    cell.append(btn);
    tr.append(el("td",r.name),el("td",nextDate(r)),cell);
    tr.onclick=()=>{
      $("scope").value="all";$("filter").value="";
      select(i);$("detail").scrollIntoView({block:"start"});
    };
    $("list").append(tr);
  });
  select(selected);
}
async function load(refresh=false){
  $("update").disabled=true;
  $("message").textContent="核對本機資料中…";
  try{
    const result=await fetch("/tx-chips/reports/progress/data"+(refresh?"?refresh=true":""),{cache:"no-store"});
    if(!result.ok)throw Error();
    dataset=await result.json();
    render();
  }catch{$("message").textContent="無法更新，請檢查本機資料庫與交易日曆。若仍有清單，為上次讀取結果。"}
  finally{$("update").disabled=false}
}
$("close").onclick=()=>{select(-1);$("overview").scrollIntoView({block:"start"})};
$("from").onchange=$("to").onchange=()=>select(selected);
$("reset").onclick=()=>{$("from").value=$("to").value="";select(selected)};
$("scope").onchange=$("filter").onchange=()=>select(selected);
$("update").onclick=()=>load(true);
load();
