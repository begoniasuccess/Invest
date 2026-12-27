const assert=require("node:assert/strict"), fs=require("node:fs"), vm=require("node:vm");
const read=name=>fs.readFileSync(require.resolve("../chip_reports_extension/"+name),"utf8");
const {source,decode,reports}=require("../chip_reports_extension/format");
// Synthetic chart: settlement line splits a five-pixel rectangle into two pairs.
function canvasFrame(marker=true,wrong=false,handle=null){
 const width=210,height=64,data=new Uint8ClampedArray(width*height*4);
 const put=(x,y,k)=>data.set([k>>16,(k>>8)&255,k&255,255],4*(y*width+x));
 for(let j=0;j<25;j++){
   const x=3+8*j;
   for(let dx=0;dx<5;dx++)for(let y=5+j;y<=5+j+(j===9?0:3);y++)
     put(x+dx,y,j===9?0x999999:0xff3333);
 }
 for(let y=0;y<height;y++)put(77,y,marker?0xdddede:0xfbfcfd);
 if(wrong)put(79,14,0xff3333);
 if(handle!==null){
   for(let y=5;y<=21;y++)put(3,y,y<7||y>=18?0x999999:0xfbfcfd);
   if(handle)for(let y=9;y<13;y++)put(4,y,0x3f99e8);
 }
 const canvas={width,height,clientWidth:width,getContext:()=>({getImageData:()=>({data})})};
 const doc={body:{innerText:"三大法人市場熱度 台指期(日盤)1天TFE"},querySelectorAll:()=>[canvas]};
 const document={querySelector:q=>q==="h2"?{innerText:reports[3]}:{contentDocument:doc}};
 const location={origin:"https://alpha.futures-ai.com",pathname:"/chips-report"};
 return vm.runInNewContext(read("bodies.js")+";readBodies()",{document,location});
}
assert.equal(canvasFrame(true,false,true).selectionBlocked,true);
assert.equal(canvasFrame(true,false,false),undefined);
const result=canvasFrame();
assert.equal(result.bodies.length,25);
assert.deepEqual([...result.bodies[9]],[14,14,"999999"]);
assert.equal(canvasFrame(false),undefined);
assert.equal(canvasFrame(true,true),undefined);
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
vm.runInContext(read("auto.js"),ctx);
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
 const light={dataset:{}},counter={};
 let linked=true;
 ctx.chrome.runtime.sendMessage=async msg=>msg.type==="check-chart"&&linked;
 ctx.uiStub={getElementById:id=>id==="captures"?counter:id==="signal"?light:null};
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
 assert.match(counter.textContent,/成功擷取 1 個新畫面 .*已收過 1 次/);
 linked=false;
 assert.equal(await check(fresh,fresh),"error");
 assert.match(light.textContent,/監聽未連線/);
 linked=true;
 // Block the previous frame on a download lock and start the next gesture.
 const request=ctx.navigator.locks.request;
 let release,entered;
 const blocked=new Promise(resolve=>{entered=resolve});
 ctx.navigator.locks.request=(_,fn)=>new Promise(resolve=>{
   release=()=>resolve(fn());entered();
 });
 const middle={...fresh,report:reports[3]};
 const waiting=check(middle,middle);
 await blocked;
 assert.equal(run("saving"),1);
 run("invalidate()");
 release();
 assert.equal(await waiting,"wait");
 assert.equal(run("saving"),0);
 assert.equal(run("captured"),2);
 assert.equal(run("batches.size"),2);
 ctx.navigator.locks.request=request;
 assert.equal(await check(middle,middle),"ready");
 assert.match(light.textContent,/已收過/);
 ctx.chrome.storage.local.set=async()=>{throw Error()};
 assert.equal(await check({...fresh,report:reports[2]},{...fresh,report:reports[2]}),"error");
 assert.equal(run("failedFrames"),1);
 assert.equal(run("captured"),2);
 // Verify the service worker checks the exact inspected tab and the current iframe.
 let worker,listener,doc=null;
 const runtime={id:"local",getURL:name=>"local/"+name,onMessage:{addListener:fn=>{worker=fn}}};
 const tabs={sendMessage:async(id,msg,opt)=>{
   assert.equal(id,42);assert.equal(opt.frameId,0);
   return new Promise(resolve=>listener(msg,{id:"local"},resolve));
 }};
 vm.runInNewContext(read("download.js"),{chrome:{runtime,tabs},importScripts(){}});
 vm.runInNewContext(read("gestures.js"),{
   chrome:{runtime:{...runtime,onMessage:{addListener:fn=>{listener=fn}}}},
   document:{querySelector:()=>({contentDocument:doc}),addEventListener(){}},
   window:{addEventListener(){}},location:{pathname:"/chips-report"}
 });
 const ping=()=>new Promise(resolve=>worker({type:"check-chart",tabId:42},
   {id:"local",url:"local/devtools.html"},resolve));
 assert.equal(await ping(),false);
 let hooks=0;
 doc={addEventListener(){hooks++}};
 assert.equal(await ping(),true);
 const initial=hooks;
 assert.ok(initial>0);
 assert.equal(await ping(),true);
 assert.equal(hooks,initial);
 doc={addEventListener(){hooks++}};
 assert.equal(await ping(),true);
 assert.equal(hooks,initial*2);
 tabs.sendMessage=async()=>{throw Error()};
 assert.equal(await ping(),false);
 // Exercise automatic mode with a virtual clock, without sending any site requests.
 run("ui=null;batches.clear();failures=0;pending=0");
 const view=n=>({...frame,bodies:Array.from({length:40},(_,i)=>[1,2,String(n+i)])});
 ctx.view=view;
 let moves=0;
 ctx.chrome.devtools.inspectedWindow.eval=(expr,cb)=>{
   if(expr.includes("panHistory")){moves++;cb(true)}
   else cb(run("readyFrame"));
 };
 run("acceptAuto(view(1000));toggleAuto()");
 assert.equal(delay,5000);
 run("batches.set('busy',new Map())");
 callback();
 assert.equal(moves,0);
 run("batches.clear()");
 for(let i=1;i<=20;i++){
   callback();await Promise.resolve();await Promise.resolve();
   assert.equal(moves,i);
   run("acceptAuto(view("+(1000-20*i)+"))");
 }
 assert.equal(run("autoRun"),null);
 assert.match(run("autoStatus"),/本輪完成/);
 run("toggleAuto();lamp('error','test')");
 assert.equal(run("autoRun"),null);
 for(const next of [0,100]){
   run("acceptAuto(view(0));toggleAuto()");
   callback();await Promise.resolve();await Promise.resolve();
   run("acceptAuto(view("+next+"))");
   if(next===0){
     assert.equal(delay,3000);
     assert.equal(run("autoRun.rechecking"),true);
     run("acceptAuto(view(0))");
   }
   assert.equal(run("autoRun"),null);
   assert.match(run("autoStatus"),next?/重疊/:/未前進/);
 }
 run("acceptAuto(view(0));toggleAuto();invalidate()");
 assert.equal(delay,30000);
 callback();
 assert.equal(run("autoRun"),null);
 run("acceptAuto(view(0));toggleAuto();toggleAuto()");
 assert.equal(run("autoRun"),null);
 // Dispatch real drag code into a simulated chart and verify the recovery order.
 ctx.gray=(start,scale=1)=>({...frame,bodies:Array.from({length:40},(_,i)=>{
   const y=((i+start)**2%41)*scale;
   return [y,y+scale,"999999"];
 })});
 const actions=[];
 class EventStub{constructor(type,opts){this.type=type;Object.assign(this,opts)}}
 let down;
 const canvas={tagName:"CANVAS",clientWidth:700,isConnected:true,getBoundingClientRect:()=>({width:700,height:300,left:0,top:0}),
   dispatchEvent(e){
     if(e.type==="mousedown")down=e.clientX;
     if(e.type==="mouseup")actions.push(e.clientX-down);
     if(e.type==="wheel")actions.push(e.deltaY);
   }};
 const chart={contentDocument:{querySelectorAll:()=>[canvas],elementFromPoint:()=>canvas},
   contentWindow:{PointerEvent:EventStub,MouseEvent:EventStub,WheelEvent:EventStub}};
 const page={document:{querySelector:q=>q==="h2"?{innerText:reports[0]}:chart},
   location:{origin:"https://alpha.futures-ai.com",pathname:"/chips-report"},setTimeout:fn=>fn()};
 ctx.chrome.devtools.inspectedWindow.eval=(expr,cb)=>cb(expr.includes("panHistory")?vm.runInNewContext(expr,page):null);
 assert.equal(run("retryPosition()"),false);
 run("acceptAuto(gray(80));toggleAuto();autoRun.previous=gray(80);scheduleBodies(2)");
 await callback();
 assert.deepEqual(actions,[84]);
 assert.equal(run("autoRun.count"),0);
 assert.equal(run("autoRun.previous.bodies.length"),40);
 run("acceptAuto(gray(60,2))");
 assert.equal(run("autoRun.count"),1);
 assert.equal(run("autoRun.adjustments"),0);
 assert.equal(run("autoRun.totalAdjustments"),1);
 run("autoRun.previous=gray(60,2);retryPosition();retryPosition();retryPosition();retryPosition()");
 assert.deepEqual(actions,[84,84,-120,-120]);
 assert.equal(run("autoRun"),null);
 assert.equal(run("readyFrame"),null);
 for(const limit of ["totalAdjustments=6","totalZooms=4;autoRun.adjustments=1;autoRun.nudged=true"]){
   run("acceptAuto(gray(80));toggleAuto();autoRun.previous=gray(80);autoRun."+limit+";retryPosition()");
   assert.equal(run("autoRun"),null);
   assert.equal(actions.length,4);
 }
 run("acceptAuto(gray(80));toggleAuto();autoRun.previous=gray(80);retryPosition();acceptAuto(gray(0))");
 assert.equal(run("autoRun"),null);
 assert.match(run("autoStatus"),/重疊/);
 assert.equal(run("alignedOverlap(gray(80).bodies,gray(80).bodies)"),false);
 const body={dispatchEvent:e=>actions.push(e.key+e.type)};
 Object.assign(chart.contentDocument,{body,activeElement:body,querySelector:()=>null});
 chart.contentWindow.KeyboardEvent=EventStub;
 run("acceptAuto(gray(80));toggleAuto();autoRun.previous=gray(80);retryPosition(true);retryPosition(true)");
 assert.deepEqual(actions.slice(-3),["Escapekeydown","Escapekeyup",84]);
 run("acceptAuto(gray(60))");
 assert.equal(run("autoRun.count"),1);
 chart.contentDocument.activeElement={};
 run("autoRun.previous=gray(60);retryPosition(true)");
 assert.equal(run("autoRun"),null);
 assert.equal(actions.at(-1),84);
 console.log("OK selection obstruction, one deselection, focus guard");
 console.log("OK nudge before zoom, step and round limits, gray overlap, missing segment");
 // Empty indicators never determine the boundary of the price series.
 ctx.chrome.devtools.inspectedWindow.eval=(_,cb)=>cb({name:reports[0],since:1000});
 const reply=(link,data={bars:[]},status=200)=>receive({
   request:{method:"GET",url:link},response:{status},startedDateTime:new Date(2000).toISOString(),
   getContent:cb=>cb(JSON.stringify(data))
 });
 const main=url+"TXAM-1";
 run("acceptAuto(view(100));toggleAuto();autoRun.previous=view(100)");
 await reply(path);await reply(path);
 assert.equal(run("autoRun.emptyIndicators.size"),1);
 assert.equal(run("autoRun.mainEmpty"),false);
 run("acceptAuto(view(80));autoRun.previous=view(80)");
 assert.equal(run("autoRun.count"),1);
 await reply(main);
 assert.equal(run("autoRun.mainEmpty"),true);
 run("acceptAuto(view(80))");
 assert.equal(delay,3000);
 run("acceptAuto(view(60));autoRun.previous=view(60)");
 assert.equal(run("autoRun.count"),2);
 run("acceptAuto(view(60));acceptAuto(view(60))");
 assert.match(run("autoStatus"),/主圖回傳空列/);
 assert.equal(run("autoRun"),null);
 for(const [data,status] of [[{error:"failed",bars:[]},200],[{},200],[{bars:[]},429]]){
   run("acceptAuto(view(100));toggleAuto()");
   await reply(path,data,status);
   assert.equal(run("autoRun"),null);
   assert.match(run("autoStatus"),/異常/);
 }
 console.log("OK empty indicator, cached main, delayed progress, boundary, errors");
 console.log("OK auto: queue, 20 advances, red, stalled, overlap, timeout, pause");
 console.log("OK stable, moving, changed, duplicate and failed color storage");
 console.log("OK automatic batches, restart, capped retry, shared data, hourly and daily partitions, resolution, stale, duplicates, conflicts, nulls, failed and completed downloads");
})().catch(e=>{console.error(e);process.exitCode=1});
