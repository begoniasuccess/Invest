const fs=require("node:fs"),path=require("node:path"),vm=require("node:vm");
const assert=require("node:assert/strict");
const ctx=vm.createContext({});
for(const f of ["capture","queue","repair"]){
  let source=fs.readFileSync(path.join(__dirname,"../tx_extension/"+f+".js"),"utf8");
  if(f==="queue")source=source.split("const queueDB")[0];
  vm.runInContext(source,ctx);
}
const check=ctx.compareRepair;
const start=Date.parse("2025-04-01T23:59:00+08:00");
const fields=vm.runInContext("required",ctx),keys=vm.runInContext("keys",ctx);
const refs=Object.fromEntries(keys.map(k=>[k,new Map()]));
const samples=Array.from({length:10},(_,i)=>{
  const time=start+i*60000;
  const values=[[100,101,99,100],[i],[12,34,-22],[10,11],[1,2,3],
    ["-2.509M","1.059K",5,6],[88],[42.18],[58.25]];
  const nums=values.flat();
  nums[13]=-2509000;
  nums[14]=1059;
  for(const [j,key] of keys.entries()){
    const raw={time};
    for(const col of fields[j])raw[col]=nums.shift();
    refs[key].set(time,raw);
  }
  return {stamp:vm.runInContext("localTime("+time+")",ctx),values};
});
for(const count of [3,5,10]){
  const report=check(samples.slice(0,count),refs,count);
  assert.equal(report.matched,count*20);
  assert.equal(report.payload.TX1.length,count);
  assert.equal(report.payload.opmf_acc[0].open,-2509000);
}
assert.throws(()=>check(samples,refs,10,start+590000),/時間/);
assert.throws(()=>check([samples[0],samples[0],samples[2]],refs,3),/時間/);
assert.throws(()=>check([samples[0],samples[2],samples[3]],refs,3),/時間/);
const raw=refs.opmf_acc.get(start);
raw.open=-2509086;
assert.equal(check(samples,refs,10).payload,null);
raw.open=null;
assert.equal(check(samples,refs,10).payload,null);
raw.open=-2509000;
refs.iv.delete(start);
assert.equal(check(samples,refs,10).payload,null);
samples[0].values[0].pop();
assert.throws(()=>check(samples,refs,10),/欄位/);
console.log("TX repair checks OK");
