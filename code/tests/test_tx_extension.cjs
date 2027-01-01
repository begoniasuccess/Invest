const assert=require("node:assert/strict");
const fs=require("node:fs"),vm=require("node:vm"),path=require("node:path");
let listener,receive,scheduled,interrupted=false;
const files=[],pendingJobs=[],log=[];
const context=vm.createContext({URL,Blob,console,
  setTimeout:(fn,ms)=>{if(ms!==30000)scheduled=fn;return 1},clearTimeout(){},
  indexedDB:{open:()=>({})},navigator:{locks:{request:(_,fn)=>fn()}},
  chrome:{runtime:{id:"test",getURL:path=>"nodedata:"+path,onMessage:{addListener:fn=>listener=fn},
    sendMessage:msg=>new Promise(resolve=>{
      assert.equal(listener(msg,{id:"test",url:"nodedata:devtools.html"},resolve),true);
    })},devtools:{network:{onRequestFinished:{addListener:f=>receive=f}},panels:{create(){}}},
    downloads:{download:async opts=>{
      assert.match(opts.filename,/^invest-tx-inbox-\d{13}\.json$/);
      files.push(await (await fetch(opts.url)).json());
      return 1;
    },search:async()=>[{state:interrupted?"interrupted":"complete"}]}}
});
const run=code=>vm.runInContext(code,context);
for(const name of ["capture","queue","downloads","devtools"])
  run(fs.readFileSync(path.join(__dirname,"../tx_extension/"+name+".js"),"utf8"));
Object.assign(context,{saveParts:async parts=>pendingJobs.push(...parts),
  waiting:async()=>pendingJobs.slice(0,12),countWaiting:async()=>pendingJobs.length,
  confirmBatch:async parts=>pendingJobs.splice(0,parts.length),record:async line=>log.push(line)});
const start=Date.UTC(2025,0,6,0,45);
const bar=i=>({time:start+i*60000,open:1,high:2,low:0,close:1,volume:0,extra:"omit"});
let calls=0;
function send(symbol,bars,method="GET",resolution=1,host="tv-signalr.cht.futures-ai.com",status=200){
  const url="https://"+host+"/history?agent=futuresai&product=web&symbol="+encodeURIComponent(symbol)+"&resolution="+resolution;
  receive({request:{method,url},response:{status},getContent(callback){calls++;callback(JSON.stringify({bars}))}});
  return run("chain");
}
process.exitCode=1;
(async()=>{
  send("TX-1",[],"OPTIONS");
  send("TX-1#advance_decline",[]);
  send("TX-1",[],"GET",5);
  send("TX-1",[],"GET",1,"invalid.example");
  assert.equal(calls,0);
  await send("TX-1#iv",[bar(0)]);
  await send("TX-1#opmf_acc",[bar(0)]);
  await send("TX-1#opof",[bar(0)]);
  assert.equal(calls,0);
  assert.equal(run("activeKeys().join()"),"TX1,bs_indicator_acc,bs_indicator,trade_info");
  run("coreOnly=false");
  await send("TX-1#opmf_acc",[bar(0)]);
  await send("TX-1#opmf_acc",[bar(0)],"GET","1D");
  assert.equal(calls,0);
  const day=Array.from({length:300},(_,i)=>bar(i));
  await send("TX-1",day);
  await send("TX-1",day);
  assert.equal(run("stats.TX1.count"),300);
  assert.match(run("gaps()[0]"),/四組附圖/);
  for(const k of run("keys.slice(1)"))
    await send("TX-1#"+k,k==="opof"?day.filter((_,i)=>i!==25):day);
  run("coreOnly=true");
  assert.equal(run("gaps().length"),0);
  run("coreOnly=false");
  assert.match(run("gaps()[0]"),/09:10.*訂單流/);
  await send("TX-1#opof",[{...bar(25),low:null}]);
  assert.equal(run("gaps().length"),0);
  await scheduled();
  assert.equal(files[0].opof.at(-1).low,null);
  assert.ok(!("extra" in files[0].TX1[0]));
  assert.equal(Object.keys(files[0]).length,5);
  await send("TX-1",[{...bar(25),close:2}]);
  assert.match(log.at(-1),/衝突/);
  assert.equal(pendingJobs.length,1);
  await scheduled();
  const conflict=files.pop();
  assert.deepEqual(conflict.TX1.map(r=>r.close),[1,2]);
  await send("TX-1",[],"GET",1,undefined,429);
  assert.match(log.at(-1),/HTTP 429/);
  assert.ok(!log.join("").includes("https:"));
  const rows=Array.from({length:62001},(_,i)=>bar(i+300));
  await send("TX-1",rows.slice(0,29000));
  await send("TX-1",rows.slice(29000));
  assert.equal(run("stats.TX1.count"),62301);
  interrupted=true;
  await scheduled();
  assert.equal(pendingJobs.length,32);
  files.pop();
  interrupted=false;
  while(pendingJobs.length)await scheduled();
  const output=files.slice(1).flatMap(f=>f.TX1);
  assert.equal(output.length,62001);
  assert.deepEqual(output.map(x=>x.time),rows.map(x=>x.time));
  assert.ok(files.every(f=>f.TX1.length<=24000));
  assert.equal(run("pending"),0);
  await send("TX-1",[bar(70000)]);
  interrupted=true;
  for(let i=0;i<3;i++)await scheduled();
  assert.equal(run("stopped"),true);
  assert.equal(pendingJobs.length,1);
  interrupted=false;
  await run("flush()");
  assert.equal(pendingJobs.length,0);
  assert.equal(listener({type:"txExport",url:"https://invalid.example"},{id:"test"},()=>{}),undefined);
  const base=bar(80000).time;
  const gaps=Object.fromEntries(run("keys").map(k=>[k,[]]));
  gaps.opof=[[base,base]];
  const manifest={version:1,at:Math.floor(Date.now()/1000),sessions:[[base,base+299*60000]],gaps};
  Object.assign(context,{AbortSignal,fetch:async url=>{
    assert.equal(url,"http://127.0.0.1:8050/tx-data/capture-plan");
    return {ok:true,json:async()=>manifest};
  }});
  run(fs.readFileSync(path.join(__dirname,"../tx_extension/auto.js"),"utf8"));
  await send("TX-1",[bar(80000),{...bar(80000),close:2},bar(80300)]);
  await send("TX-1#opof",[{...bar(80000),open:null},bar(80001)]);
  assert.equal(pendingJobs.length,2);
  assert.deepEqual(pendingJobs.map(p=>p.rows[0].time),[bar(80300).time,base]);
  assert.equal(pendingJobs[1].rows[0].open,null);
  assert.equal(run("totals.skip"),3);
  assert.equal(run("totals.gap"),1);
  assert.equal(run("totals.fresh"),1);
  assert.throws(()=>context.parsePlan({...manifest,at:1}));
  run("lastSync=0");
  context.fetch=async()=>{throw Error("offline")};
  await send("TX-1",[bar(80002)]);
  assert.equal(pendingJobs.length,3);
  assert.equal(run("totals.fallback"),1);
  const daily=run("split('1d/iv',[{time:Date.UTC(2025,0,6),open:1,volume:2}])");
  const mixed=[...daily,...run("split('TX1',[{time:123}])")];
  await context.sendOne(mixed,1,(payload,prefix)=>{
    assert.equal(prefix,"invest-tx-day-");
    assert.equal(payload.bars.iv.length,1);
    assert.equal(payload.bars.TX1.length,0);
  },parts=>assert.equal(parts.length,1));
  run("coreOnly=true");
  await send("TX-1#iv",[{...bar(0),time:Date.UTC(2025,0,6)}],"GET","1D");
  assert.ok(!pendingJobs.some(p=>p.key==="1d/iv"));
  const before=calls;
  run("coreOnly=false");
  await send("TX-1#iv",[bar(1)]);
  assert.equal(calls,before);
  process.exitCode=0;
  console.log("OK: source filters, gap fill, Null, conflict, HTTP, 62001 rows, retry and batch limits");
})().catch(e=>{console.error(e);process.exitCode=1});
