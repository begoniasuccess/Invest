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

async function testDelivery(){
  context.Blob=Blob;
  let filename;
  context.chrome.permissions={request:async()=>false};
  await vm.runInContext("deliver()",context);
  assert.equal(vm.runInContext("data.TX1.size",context),1);
  context.chrome.permissions.request=async()=>true;
  context.chrome.downloads={
    download:async o=>{filename=o.filename;return 2},
    search:async()=>[{state:"interrupted"}],
  };
  await vm.runInContext("deliver()",context);
  assert.equal(vm.runInContext("data.TX1.size",context),1);
  assert.match(filename,/^Invest-TX-Inbox\/invest-tx-1m-\d{13}\.json$/);
  context.chrome.downloads.search=async()=>[{state:"complete",filename:"downloads/"+filename}];
  await vm.runInContext("deliver()",context);
  assert.equal(vm.runInContext("data.TX1.size+data.iv.size",context),0);
}
testDelivery().catch(e=>{console.error(e);process.exitCode=1});
