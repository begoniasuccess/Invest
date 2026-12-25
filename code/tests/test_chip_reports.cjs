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
const ctx=vm.createContext({URL,Blob,atob,TextEncoder,crypto:require("node:crypto").webcrypto,chrome:{
 storage:{local:{get:async()=>saved,set:async rows=>Object.assign(saved,rows)}},
 devtools:{inspectedWindow:{eval:(expr,cb)=>cb({name:active,since:1000})},
 panels:{create(){}},network:{onRequestFinished:{addListener(fn){receive=fn}}}},
 runtime:{async sendMessage(msg){sent=JSON.parse(await (await fetch(msg.url)).text());return success}}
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
 const send=()=>run("send(reports[0],batches.get(reports[0]))");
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
 await run("send(reports[9],batches.get(reports[9]))");
 assert.equal(sent.period,"60");
 await run("send(reports[7],batches.get(reports[7]))");
 assert.equal(sent.period,"1D");
 console.log("OK shared data, hourly and daily partitions, resolution, stale, duplicates, conflicts, nulls, failed and completed downloads");
})().catch(e=>{console.error(e);process.exitCode=1});
