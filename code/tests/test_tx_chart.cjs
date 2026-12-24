const assert = require('node:assert/strict')
const html = require('node:fs').readFileSync(require.resolve('../tx_view.html'),'utf8')
const script = html.split('<script>').pop().split('</script>')[0]
new Function(script)
const aggregate = new Function(script.slice(script.indexOf('function aggregate('),script.indexOf('const barTime='))+';return aggregate')()
const minutes=(start,n,session)=>Array.from({length:n},(_,i)=>({
 stamp:Date.parse(start)+i*60000,session,o:i+2,h:i+5,l:i,c:i+3,volume:i+1,iv:i
}))
const night=minutes('2026-12-18T15:00:00+08:00',840,'night')
const day=minutes('2026-12-21T08:45:00+08:00',300,'day')
const rows=night.concat(day)
for(const n of [1,3,5,7,15,30,60,121,840]){
 const bars=aggregate(rows,n)
 assert.equal(bars.length,Math.ceil(840/n)+Math.ceil(300/n))
 assert.equal(bars[Math.ceil(840/n)].stamp,day[0].stamp)
 assert.equal(bars.at(-1).end,day.at(-1).stamp)
 assert.equal(bars.reduce((a,b)=>a+b.volume,0),rows.reduce((a,b)=>a+b.volume,0))
}
night[2].iv=null
assert.deepEqual(aggregate(night,3)[0],{...night[2],stamp:night[0].stamp,end:night[2].stamp,o:2,l:0,h:7,c:5,volume:6,iv:null})
assert.equal(aggregate(night.slice(1),3)[0].stamp,night[3].stamp)
assert.equal(aggregate(day.filter((_,i)=>i!==1),3).length,99)
assert.equal(aggregate([...day.slice(0,2),day[1],...day.slice(3)],3).length,99)
assert.equal(aggregate(day.slice(0,-1),7).length,42)
console.log('TX chart aggregation OK')
