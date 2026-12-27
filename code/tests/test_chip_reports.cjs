const assert=require("node:assert/strict"), fs=require("node:fs"), vm=require("node:vm");
const read=name=>fs.readFileSync(require.resolve("../chip_reports_extension/"+name),"utf8");
const {source,decode,reports}=require("../chip_reports_extension/format");
const url="https://tv-signalr.cht.futures-ai.com/history?resolution=1D&symbol=";
const symbol="TXAM-1#options_oi|contract_type@Fri|strike_range@ATM";
const path=url+encodeURIComponent(symbol);
assert.equal(source(path),symbol);
for(const bad of [path.replace("1D","1"),path.replace("TXAM","TX"),path.replace("cht","other"),path+"&symbol=TXAM-1"])
  assert.equal(source(bad),undefined);
assert.throws(()=>decode('{"bars":[{"time":123}]}'));
assert.equal(new Set(reports).size,10);
let active=reports[0], receive, success=false, sent;
const saved={};
let callback;
const ctx=vm.createContext({setTimeout(fn){callback=fn},clearTimeout(){callback=null},navigator:{locks:{request:(_,fn)=>fn()}},fetch:async()=>({ok:true,json:async()=>[]}),URL,Blob,atob,TextEncoder,crypto:require("node:crypto").webcrypto,chrome:{
 storage:{local:{get:async()=>saved,set:async rows=>Object.assign(saved,rows)}},
 devtools:{inspectedWindow:{eval:(expr,cb)=>cb({name:active,since:1000})},
 panels:{create(){}},network:{onRequestFinished:{addListener(fn){receive=fn}}}},
 runtime:{getURL:s=>s,async sendMessage(msg){sent=JSON.parse(await (await fetch(msg.url)).text());return success}}
}});
vm.runInContext(read("format.js"),ctx);
vm.runInContext(read("capture.js"),ctx);
const run=code=>vm.runInContext(code,ctx);
function feed(value,link=path,start=2000){
 return receive({request:{method:"GET",url:link},response:{status:200},startedDateTime:new Date(start).toISOString(),
 getContent:cb=>cb(JSON.stringify({bars:[{time:1704067200000,open:value,low:null,other:"discard"}]}))});
}
(async()=>{
 await feed(9,path,500);
 assert.equal(run("batches.size"),0);
 for(const report of reports){active=report;await feed(1);await feed(1)}
 assert.equal(run("batches.size"),1);
 active=reports[0];await feed(2);await feed(3,path.replace("Fri","Wed"));
 const send=()=>run("drain(reports[0])");
 await send();
 assert.equal(run("batches.size"),1);
 assert.equal(sent.series.length,2);
 assert.equal(sent.series[0].bars.length,2);
 assert.equal(sent.series[0].bars[0].low,null);
 assert(!JSON.stringify(sent).includes("discard"));
 success=true;await send();
 assert.equal(run("batches.size"),0);
 active=reports[1];await feed(1);
 assert.equal(run("batches.size"),0);
 await feed(4);assert.equal(run("batches.size"),1);
 const hour=url.replace("1D","60")+"TXAM-1";
 assert.equal(source(path.replace("1D","60")),undefined);
 await feed(2,hour);await feed(2,url+"TXAM-1");
 assert.equal(run("batches.size"),3);
 await run("drain(reports[9])");
 assert.equal(sent.period,"60");
 await run("drain(reports[7])");
 assert.equal(sent.period,"1D");
 await callback();
 assert.equal(sent.period,"1D");
 assert.equal(run("batches.size"),0);
 await run("enqueue(reports[7],'TXAM-1',Array.from({length:4201},(_,i)=>({time:1704067200000+i*86400000,open:5})))");
 run("batches.clear()");
 for(const count of [2000,2000,201]){
   await callback();
   assert.equal(sent.series[0].bars.length,count);
 }
 assert.equal(run("batches.size"),0);
 assert.equal(run("completed"),4207);
 success=false;
 await feed(7);
 for(let i=0;i<3;i++)await callback();
 assert.equal(callback,null);
 assert.equal(run("batches.size"),1);
 success=true;await send();
 assert.equal(run("batches.size"),0);
 const frame={period:"1D",report:reports[0],bodies:[[10,20,"ff3333"]]};
 const other={...frame,report:reports[1]};
 for(const item of [frame,other]){
   const key=await run("signature('1D',"+JSON.stringify(item.report)+",[[10,20,'ff3333']])");
   saved[key]={report:item.report,queued:1,symbol:"canvas",bar:item};
 }
 for(const report of reports.slice(0,2)){
   await run("drain("+JSON.stringify(report)+")");
   assert.equal(sent.report,report);
   assert.equal(sent.schema,"invest.colors.v1");
   assert.deepEqual(sent.bodies,frame.bodies);
 }
 assert.equal(run("batches.size"),0);
 // Simulate delayed canvas checks independently of download timers.
 const light={dataset:{}};
 ctx.uiStub={getElementById:()=>light};
 run("ui=uiStub;function readBodies(){}");
 let samples=[],delay;
 ctx.chrome.devtools.inspectedWindow.eval=(_,cb)=>cb(samples.shift());
 ctx.setTimeout=(fn,ms)=>{callback=fn;delay=ms;return 1};
 async function check(a,b,interrupt=false){
   samples=[a,b];
   run("scheduleBodies()");
   assert.equal(delay,450);
   const done=callback();
   await Promise.resolve();
   assert.equal(delay,500);
   const finish=callback;
   if(interrupt)run("invalidate()");
   finish();
   await done;
   return light.dataset.state;
 }
 const fresh={...frame,bodies:[[3,12,"ff3333"]]};
 assert.equal(await check(fresh,other),"wait");
 assert.equal(delay,800);
 assert.equal(await check(fresh,fresh,true),"wait");
 assert.equal(run("batches.size"),0);
 assert.equal(await check(fresh,fresh),"ready");
 assert.match(light.textContent,/已暫存/);
 assert.equal(await check(fresh,fresh),"ready");
 assert.match(light.textContent,/已收過/);
 ctx.chrome.storage.local.set=async()=>{throw Error()};
 assert.equal(await check({...fresh,report:reports[2]},{...fresh,report:reports[2]}),"error");
 console.log("OK stable, moving, changed, duplicate and failed color storage");
 console.log("OK automatic batches, restart, capped retry, shared data, hourly and daily partitions, resolution, stale, duplicates, conflicts, nulls, failed and completed downloads");
})().catch(e=>{console.error(e);process.exitCode=1});
