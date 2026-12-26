// Simulate Chrome's download completion, including the interrupted and manual paths.
const assert=require("node:assert/strict"), vm=require("node:vm"), fs=require("node:fs");
async function check(kind){
  let listener, state="complete", fail=false;
  const events=[], badges=[];
  const chrome={
    action:{setTitle(){},setBadgeText(m){badges.push(m.text)}},
    runtime:{id:"local",getURL:p=>"chrome-extension://local/"+p,
      onMessage:{addListener:f=>listener=f},
      connectNative(name){
        assert.equal(name,"local.invest.download");
        if(fail)throw Error();
        let response;
        return {onMessage:{addListener:f=>response=f},onDisconnect:{addListener(){}},
          postMessage(value){events.push(value);response(true)},disconnect(){}};
      }},
    downloads:{download:async()=>42,search:async({id})=>{assert.equal(id,42);return [{state}]}}
  };
  const ctx=vm.createContext({chrome,importScripts(){},reports:["test"]});
  const file=kind==="tx"?"tx_extension/downloads":"chip_reports_extension/download";
  vm.runInContext(fs.readFileSync(require.resolve("../"+file+".js"),"utf8"),ctx);
  const send=prefix=>new Promise(resolve=>{
    const msg={type:"txExport",report:"test",prefix,url:"blob:chrome-extension://local/ok",
      stamp:1700000000000,batch:1700000000000};
    assert.equal(listener(msg,{id:"local",url:chrome.runtime.getURL("devtools.html")},resolve),true);
  });
  assert.deepEqual(events,[]);
  state="interrupted"; await send("invest-tx-inbox-");
  state="complete";
  if(kind==="tx")await send("invest-tx-1m-");
  assert.deepEqual(events,[]);
  await send("invest-tx-inbox-");
  assert.deepEqual(events,[kind]);
  if(kind==="tx"){
    await send("invest-tx-day-");
    assert.deepEqual(events,["tx","tx"]);
  }
  fail=true;
  const result=await send("invest-tx-inbox-");
  assert.equal(result.ok??result,true);
  assert.equal(badges.at(-1),"!");
}
Promise.all(["tx","chips"].map(check)).then(()=>console.log("OK completion only, manual exclusion, error badge")).catch(e=>{console.error(e);process.exitCode=1});
