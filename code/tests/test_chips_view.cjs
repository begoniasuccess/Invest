const assert=require('node:assert/strict')
const source=require('node:fs').readFileSync(require.resolve('../dashboard/static/chips.js'),'utf8')
const {savedRange,zoomRange}=new Function(source.slice(source.indexOf('function savedRange('),source.indexOf('function bindChart('))+';return {savedRange,zoomRange}')()
const labels=['2026-12-22 09:00','2026-12-22 10:00','2026-12-22 11:00','2026-12-22 12:00']
const interval={from:labels[1],to:labels[2]}
assert.deepEqual(savedRange(labels,interval),[1,2])
assert.deepEqual(savedRange(['2026-12-21 10:00',...labels,'2026-12-23 09:00'],interval),[2,2])
assert.deepEqual(savedRange(labels.slice(2),interval),[0,1])
assert.deepEqual(savedRange(labels,{from:'2020',to:'2021'}),[0,4])
assert.deepEqual(savedRange(Array(120)),[20,100])
for(const count of [1,2,3,12,50,100]){
 for(const inward of [true,false]){
  for(const f of [0,.1,.5,.85,.99999]){
   const [start,n,anchor]=zoomRange(100,100-count,count,f,inward)
   assert.ok(n>=1&&start>=0&&start+n<=100)
   assert.ok(anchor>=start&&anchor<start+n)
   assert.equal(anchor,100-count+Math.floor(f*count))
   if(inward&&count>1)assert.ok(n<count)
   if(!inward&&count<100)assert.ok(n>count)
  }
 }
}
console.log('Report zoom and date ranges OK')
