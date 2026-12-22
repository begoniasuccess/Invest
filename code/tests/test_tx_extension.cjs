const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
let receive;
const context = vm.createContext({URL,chrome:{devtools:{
  network:{onRequestFinished:{addListener:fn=>{receive=fn}}},
  panels:{create(){}}
}}});
for(const file of ["capture.js","devtools.js"]){
  vm.runInContext(fs.readFileSync(path.join(__dirname,"../tx_extension",file),"utf8"),context);
}
let calls = 0;
function send(symbol, method="GET", resolution=1, host="tv-signalr.cht.futures-ai.com"){
  const url = "https://"+host+"/history?agent=futuresai&product=web&symbol="+encodeURIComponent(symbol)+"&resolution="+resolution;
  receive({request:{method,url},response:{status:200},getContent(callback){
    calls++;
    callback(JSON.stringify({bars:[{time:Date.UTC(2020,0,3),open:null,volume:0,extra:"omit"}]}));
  }});
}
send("TX-1","OPTIONS");
send("TX-1#advance_decline");
send("TX-1","GET",5);
send("TX-1","GET",1,"invalid.example");
assert.equal(calls,0);
for(const key of ["TX-1","TX-1#iv","TX-1#iv"])send(key);
assert.equal(calls,3);
assert.equal(vm.runInContext("errors + pending",context),0);
assert.equal(vm.runInContext("data.iv.size",context),1);
assert.equal(vm.runInContext("data.TX1.size",context),1);
assert.equal(vm.runInContext("JSON.stringify([...data.iv.values()][0])",context),
             JSON.stringify({time:Date.UTC(2020,0,3),open:null,volume:0}));

let batch;
context.storeBatch=(payload,prefix)=>{batch={payload,prefix}};
vm.runInContext("deliver(storeBatch)",context);
assert.equal(batch.prefix,"invest-tx-inbox-");
assert.equal(batch.payload.TX1.length,1);
assert.equal(batch.payload.iv.length,1);
vm.runInContext("deliver(()=>{throw Error()})",context);
assert.equal(vm.runInContext("data.TX1.size",context),1);
assert.match(vm.runInContext("notice",context),/無法下載/);
const run=code=>vm.runInContext(code,context);
const first=run("session");
run("saved=2;errors=1;pending=1;deliver(storeBatch)");
assert.equal(run("session"),first);
run("pending=0;deliver(storeBatch)");
assert.ok(run("session")>first);
assert.equal(run("saved+errors+data.TX1.size+data.iv.size"),0);
assert.equal(batch.payload.TX1.length,1);
assert.match(run("notice"),/異常 1/);
const second=run("session");
send("TX-1");
assert.equal(run("data.TX1.size"),1);
run("saved=1;storageFailed=true;deliver(storeBatch)");
assert.equal(run("session"),second);
assert.equal(run("data.TX1.size"),1);
run("storageFailed=false;deliver(storeBatch)");
assert.ok(run("session")>second);
assert.equal(batch.payload.iv.length,0);
assert.equal(run("data.TX1.size"),0);
