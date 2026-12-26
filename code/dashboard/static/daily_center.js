const el = id => document.getElementById(id);
const labels = {done:"已完成",pending:"待補",skip:"免執行",failed:"失敗",unknown:"待核實",running:"執行中",later:"尚未到期",empty:"無回報"};
const taipeiHour=()=>Number(new Intl.DateTimeFormat("en-GB",{timeZone:"Asia/Taipei",hour:"2-digit",hourCycle:"h23"}).format(new Date()));
function dueNote(key,day,today,hour){
  const morning=key==="night"||key==="morning";
  if(morning && (day===today || (Date.parse(today)-Date.parse(day)===86400000 && hour<6)))return "隔晨 06:00 後更新，結果記在本日報。";
  if(!morning && day===today && hour<16)return "今日 16:00 後才開始盤後作業。";
  return "";
}
const time = t => t ? t.slice(5,16).replace("T"," ") : "—";
function node(tag,text,cls=""){
  const n=document.createElement(tag);
  n.className=cls;
  n.textContent=text;
  return n;
}
function row(name,e={}){
  const r=node("div","","entry"), state=e.state||"unknown";
  r.append(node("b",name),node("span",labels[state],"pill "+state),node("small",time(e.at)),node("div",e.note||"—"));
  return r;
}
function render(data){
  const {latest,tasks,local,events,history,day,today}=data;
  const names={...tasks,request:"手動要求",check:"排程檢查",holiday:"休市確認"};
  el("day").value=day;
  el("day").max=today;
  const keys=Object.keys(tasks);
  const hour=taipeiHour();
  const status=k=>{
    if(latest[k])return latest[k];
    if(latest.holiday?.state==="skip")return {state:"skip",note:"休市"};
    const note=dueNote(k,day,today,hour);
    return note?{state:"later",note}:{state:"empty",note:"此日尚無這項工作紀錄，無法判定完成度。"};
  };
  const active=keys.filter(k=>!["skip","later"].includes(status(k).state));
  const complete=active.filter(k=>latest[k]?.state==="done").length;
  el("count").textContent=latest.holiday?.state==="skip"?"休市":active.length?complete+" / "+active.length:"尚未到期";
  el("bar").max=active.length||1;
  el("bar").value=complete;
  el("last").textContent=time(latest.check?.at);
  el("retry").textContent=data.limited?"已達上限":data.retry&&Date.parse(data.retry)<Date.now()?"等待下輪":time(data.retry);
  const w=data.worker;
  const steps={idle:"無新行情工作",busy:"已有更新",completed:"已執行",recovered:"已核對斷電前工作",cooldown:"冷卻中",retry_limit:"重試達上限",paused:"暫停"};
  el("worker").textContent=w?.last?
    `今日接電檢查 ${w.count} 次，行情更新完成 ${w.completed} 次，累計 ${w.seconds} 秒。最近一次 ${time(w.last.at)} · ${steps[w.last.step]||"請檢查執行紀錄"}（${w.last.seconds} 秒）`:"今日尚無本機排程紀錄";
  el("tasks").replaceChildren(...keys.map(k=>row(tasks[k],status(k))));
  el("reportHeading").textContent=day+" 日報進度";
  el("events").replaceChildren(...events.map(e=>row(names[e.task],e)));
  if(!events.length) el("events").textContent="這天還沒有回報紀錄";
  el("local").textContent="本機資料更新 • "+(local.running?"執行中 "+local.completed_modules.length+" / "+local.total_modules:
    data.failed?"更新失敗，請查看資料更新中心":local.finished_at?"已結束 "+time(local.finished_at):"本次啟動後尚無紀錄");
  el("go").disabled=local.running||hour<6;
  el("go").textContent=local.running?"行情更新中":"一鍵補抓行情";
  el("days").replaceChildren(...history.map(h=>{
    const due=h.gaps.filter(name=>!dueNote(keys.find(k=>tasks[k]===name),h.day,today,hour));
    const b=node("button",h.day.slice(5)+" · "+(h.holiday?"休市":h.day===today&&hour<16?"盤後前":!h.recorded?"無紀錄":due.length?due.length+" 項待核":h.gaps.length?"待隔晨":"完成"),h.day===day?"selected":"");
    b.onclick=()=>{el("day").value=h.day;load()};
    return b;
  }));
  const current=history.find(h=>h.day===day);
  const open=active.filter(k=>status(k).state!=="done").map(k=>tasks[k]);
  el("gaps").textContent=current?.holiday?"已確認休市":!active.length?"尚未到執行時間":open.length?"到期未確認完成："+open.join("、"):"已到期工作均完成";
  el("sync").textContent="頁面更新 "+new Date().toLocaleTimeString("zh-TW");
}
let seq=0, manual=false;
async function load(){
  const id=++seq;
  try{
    const r=await fetch("/api/daily-center"+(manual&&el("day").value?"?day="+el("day").value:""),{cache:"no-store"});
    if(!r.ok)throw Error();
    let data=await r.json();
    if(!manual && taipeiHour()<16 && !data.latest.request && !Object.keys(data.tasks).some(k=>data.latest[k])){
      const prev=data.history.find(h=>h.day<data.today && h.recorded && !h.holiday && h.gaps.length<Object.keys(data.tasks).length);
      if(prev){
        const res=await fetch("/api/daily-center?day="+prev.day,{cache:"no-store"});
        if(!res.ok)throw Error();
        data=await res.json();
      }
    }
    if(id===seq){render(data);el("notice").textContent=""}
  }catch{el("notice").textContent="讀取失敗，頁面可能仍顯示上次結果";el("go").disabled=true}
}
el("refresh").onclick=load;
el("day").onchange=()=>{manual=!!el("day").value;load()};
el("days").addEventListener("click",()=>{manual=true},true);
el("autoDay").onclick=()=>{manual=false;load()};
el("go").onclick=async()=>{
  if(!confirm("立即啟動本機排程補抓到期行情？不會呼叫 AI 或寫入試算表。"))return;
  el("go").disabled=true;
  try{
    const r=await fetch("/api/daily-center/run",{method:"POST",headers:{"X-Daily-Action":"run"}});
    if(!r.ok)throw Error((await r.json()).detail);
    el("feedback").textContent="已通知 Windows 排程，請查看最近排程回報。";
    await load();
  }catch(e){el("notice").textContent=e.message;el("go").disabled=false}
};
el("brief").onclick=async()=>{
  const box=el("prompt"), msg=el("feedback");
  box.hidden=true;
  try{
    const r=await fetch("/api/daily-center/brief",{cache:"no-store"});
    if(!r.ok)throw Error();
    const data=await r.json();
    box.value="執行日報。依專案日報 Skill 先核對最新狀態，只補已到期缺項，保留已完成內容。行情交由本機排程。待核對清單 "+JSON.stringify(data);
    try{
      await navigator.clipboard.writeText(box.value);
      msg.textContent="已複製，請貼到 Codex 執行日報。";
    }catch{
      box.hidden=false;
      box.select();
      msg.textContent="請手動複製下方指令。";
    }
  }catch{msg.textContent="無法取得最新清單，請稍後重試。"}
};
load();
setInterval(()=>{if(!document.hidden&&document.activeElement!==el("day"))load()},15000);
