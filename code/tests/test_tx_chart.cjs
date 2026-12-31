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
{
 const calendar=new Function(script.slice(script.indexOf('const txoExpiries='),script.indexOf('function expiryBadge('))+';return txoExpiries')()
 const code=day=>calendar.get(day)?.code
 assert.equal(code('2025-07-04'),undefined)
 assert.equal(code('2025-07-11'),'202507F2')
 assert.equal(code('2025-02-03'),'202501W5')
 assert.equal(code('2026-02-23'),'202602')
 assert.equal(code('2026-12-16'),'202612')
 assert.equal(code('2026-12-23'),'202612W4')
 assert.equal(code('2026-12-25'),undefined)
 assert.equal(code('2026-12-28'),'202612F4')
 assert.equal(code('2027-01-04'),'202701F1')
 assert.equal(code('2027-02-11'),'202702W1')
 assert.equal(calendar.get('2027-02-11').label,'週三選預定結算')
 assert.equal([...calendar.keys()].filter(day=>day<'2027').length,180)
 console.log('TXO trading day settlement labels OK')
}
{
 const {offsets,grid}=new Function(script.slice(script.indexOf('function dayGuideOffsets('),script.indexOf('function draw('))+';return {offsets:dayGuideOffsets,grid:priceGrid}')()
 assert.deepEqual(grid(37991,38132),[38000,38050,38100])
 assert.deepEqual(grid(38000,38050),[38000,38050])
 assert.deepEqual(grid(38001,38049),[])
 for(const n of [1,3,5,15]){
   const bars=aggregate(day,n)
   assert.deepEqual(bars.flatMap((bar,i)=>offsets(bar).map(offset=>[i,offset])),[[255/n,0.5],[285/n,0.5]])
 }
 assert.deepEqual(aggregate(night,3).flatMap(offsets),[])
 assert.deepEqual(aggregate(day,3).slice(0,85).flatMap(offsets),[])
 assert.deepEqual(aggregate(day,3).slice(86).flatMap(offsets),[0.5])
 assert.deepEqual(aggregate(day,60).flatMap(offsets),[15.5/60,45.5/60])
 for(let n=1;n<=300;n++){
   const guides=aggregate(day,n).flatMap((bar,i)=>offsets(bar).map(x=>x+i))
   assert.equal(guides.length,2)
   assert(guides[0]<guides[1])
 }
 console.log('TX day session time guides OK')
}
{
 const button={},plot={},list={replaceChildren(){this.rows=[]},append(row){this.rows.push(row)}}
 const clock=t=>new Date(t+28800000).toISOString().slice(0,16).replace('T',' ')
 const ctx={save(){},restore(){},setLineDash(){},beginPath(){},moveTo(){},lineTo(){},stroke(){},fillRect(){},fillText(){}}
 const controls={plot,levelButton:button,levelList:list,autoP:{checked:true},autoPN:{checked:true}}
 const test=new Function('clock','$','ctx',`
 const node=(tag,value)=>tag==='span'?value:{append(...items){this.items=items},setAttribute(){},add(){}},fmt=String,left=0
 const Option=function(){},session='day',disk=new Map()
 const localStorage={getItem:k=>disk.get(k),setItem:(k,v)=>disk.set(k,v)}
 ${script.slice(script.indexOf('function attackDelta('),script.indexOf('function goldSignal('))}
 ${script.slice(script.indexOf('function setup('),script.indexOf('const divTypes='))}
 const allGroups=[['主散方向','direction']]
 let loadedDay='Monday',view=[]
 const step=10
 ${script.slice(script.indexOf('function previousSession('),script.indexOf('let left,step'))}
 ${script.slice(script.indexOf('function attackLevels('),script.indexOf('function setupApplies('))}
 const axis={key:'price',low:100,high:200,top:10,height:100,y:v=>210-v}
 function draw(){drawLevels([axis],500)}
 return {sessionClose,closeLabel,levelAt,visibleLevels,directionGuides,attackLevels,levelStart,
   window(bars){view=bars;renderLevelList()},
   setAuto(lines){autoLines=lines;renderLevelList()},
   manual(key,value){lineState.manual[key]=[{value,color:'#2679ac',style:'solid',width:1}];updateLevels()},
   move(y){hoverY=y;draw()},switchDay(d){loadedDay=d;loadLevels();renderLevelList();draw()}}
 `)(clock,id=>controls[id]??={},ctx)
 const friday=minutes('2026-12-18T08:45:00+08:00',300,'day')
 assert.equal(test.sessionClose(rows,friday,'2026-12-18'),friday.at(-1).c)
 assert.equal(test.sessionClose(rows,friday.slice(0,-1),'2026-12-18'),null)
 assert.equal(test.sessionClose(rows,friday,'2026-12-17'),null)
 assert.equal(test.closeLabel(38930,36480,37580,true),'昨收 38930 ↑ · 待核對')
 assert.equal(test.closeLabel(90,100,200,false),'昨收 90 ↓')
 assert.equal(test.closeLabel(null,100,200,false),'昨收暫缺')
 assert.match(html,/#levelButton\{[^}]*min-height:0;/)
 assert.equal(test.levelAt({key:'attack',top:20,height:80,high:10,low:-10},80,[]).value,-5)
 button.style={}
 button.replaceChildren=(sign,value)=>{button.label=sign+value}
 test.move(60)
 assert.equal(button.label,'+150')
 button.onclick()
 assert.equal(button.label,'−150')
 test.switchDay('Tuesday')
 assert.equal(button.label,'+150')
 test.switchDay('Monday')
 test.move(62)
 button.onclick()
 assert.deepEqual(test.visibleLevels('price'),[])
 test.manual('direction',125)
 assert.equal(list.rows.length,1)
 const form=list.rows[0]
 form.items[0].items[0].valueAsNumber=-350
 form.onsubmit({preventDefault(){}})
 assert.equal(test.visibleLevels('direction')[0].value,-350)
 list.rows[0].items[5].onclick()
 assert.equal(list.rows.length,0)
 assert.deepEqual(test.directionGuides,[-4000,-2000,2000,4000])
 const candles=aggregate(day,3).slice(83,86).map((r,i)=>({...r,o:140,c:140,h:160+i,l:120+i,attack:i===1?[0,220]:[220,0]}))
 const lines=test.attackLevels([...candles,{...candles[0],session:'night'}],220,5)
 assert.deepEqual(lines.map(l=>[l.label,l.value,l.color]),[
   ['△ 12:54 高點',160,'#d74343'],['△ 12:54 低點',120,'#828c98'],
   ['△ 12:54 收盤價',140,'#454b52'],
   ['▽ 12:57 高點',161,'#828c98'],['▽ 12:57 低點',121,'#d74343'],
   ['▽ 12:57 收盤價',140,'#454b52']])
 assert.equal(test.attackLevels(candles,221,5).length,0)
 assert.equal(test.attackLevels(candles,220,-1).length,0)
 test.setAuto(lines)
 test.window([{stamp:candles[0].stamp,end:candles[0].end-60000}])
 assert.equal(list.rows.length,0)
 assert.equal(test.visibleLevels('price').length,0)
 test.window(candles.slice(0,1))
 assert.equal(list.rows.length,3)
 assert.equal(test.levelStart(lines[0]),5)
 assert.equal(test.levelStart(lines[2]),5)
 test.window(candles.slice(1))
 assert.equal(test.levelStart(lines[0]),0)
 assert.equal(test.levelStart(lines[5]),5)
 test.window(candles)
 assert.equal(test.levelStart(lines[5]),15)
 assert.equal(test.levelStart({value:140}),0)
 test.window(day.slice(249,252).map(r=>({...r,end:r.stamp})))
 assert.equal(test.levelStart(lines[0]),25)
 test.window(candles)
 const edit=list.rows[0]
 edit.items[0].items[0].valueAsNumber=155
 edit.items[1].value='#009966';edit.items[2].value='dash';edit.items[3].value='3'
 edit.onsubmit({preventDefault(){}})
 list.rows[1].items[5].onclick()
 test.switchDay('Monday')
 assert.equal(test.visibleLevels('price').length,5)
 assert.deepEqual(test.visibleLevels('price')[0],{...lines[0],value:155,color:'#009966',style:'dash',width:3})
 controls.autoP.checked=false
 assert.equal(test.visibleLevels('price').length,3)
 console.log('TX editable attack levels OK')
}
for(const n of [1,3,5,7,15,30,60,121,840]){
 const bars=aggregate(rows,n)
 assert.equal(bars.length,Math.ceil(840/n)+Math.ceil(300/n))
 assert.equal(bars[Math.ceil(840/n)].stamp,day[0].stamp)
 assert.equal(bars.at(-1).end,day.at(-1).stamp)
 assert.equal(bars.reduce((a,b)=>a+b.volume,0),rows.reduce((a,b)=>a+b.volume,0))
}
night[2].iv=null
assert.deepEqual(aggregate(night,3)[0],{...night[2],stamp:night[0].stamp,end:night[2].stamp,o:2,l:0,h:7,c:5,volume:6,iv:null,attack:[null,null]})
assert.equal(aggregate(night.slice(1),3)[0].stamp,night[3].stamp)
assert.equal(aggregate(day.filter((_,i)=>i!==1),3).length,99)
assert.equal(aggregate([...day.slice(0,2),day[1],...day.slice(3)],3).length,99)
assert.equal(aggregate(day.slice(0,-1),7).length,42)
console.log('TX chart aggregation OK')

const {bandIndex,setup,goldSignal,goldTrade}=new Function(script.slice(script.indexOf('function bandIndex('),script.indexOf('const hiddenPanes'))+';return {bandIndex,setup,goldSignal,goldTrade}')()
assert.deepEqual([null,undefined,0,2000,-2000,2001,-2001,4000,-4000,4001,-4001].map(bandIndex),
 [-1,-1,-1,-1,-1,0,1,0,1,2,3])
const inputs=day.slice(0,3).map((r,i)=>({...r,attack:[[210,90],[280,130],[170,170]][i],
 direction:[i,2,3],orders:[i,4,5],money:[i,6,7,8],flow:i}))
const merged=aggregate(inputs,3)[0]
assert.deepEqual(merged.attack,[660,390])
for(const key of ['direction','orders','money','flow'])assert.deepEqual(merged[key],inputs[2][key])
assert.deepEqual(setup(merged,null,220,200),['A','P'])
assert.deepEqual(aggregate(inputs,1)[2].attack,[170,170])
inputs[1].attack[0]=null
const incomplete=aggregate(inputs,3)[0]
assert.deepEqual(incomplete.attack,[null,390])
assert.deepEqual(setup(incomplete,null,220,200),[])
for(const sign of [1,-1]){
 const r={session:'day',stamp:180000,end:300000,orders:[0,0,sign]}
 const prev={session:'day',stamp:0,end:120000,orders:[0,0,0]}
 r.attack=[30+3*sign,30]
 const a=sign>0?'A':'AN',b=sign>0?'B':'BN'
 const lag=sign>0?'P':'PN'
 for(const [points,max,match] of [[5,5,true],[6,5,false],[0,5,true],[0,-1,false],[-1,-1,true]]){
   const bar={...r,o:100,c:100+sign*points}
   assert.deepEqual(setup(bar,undefined,3,1,max),match?[a,lag]:[a])
   assert.deepEqual(setup(bar,undefined,4,1,max),[])
 }
 for(const direction of [null,[0,-sign,0],[0,0,1500],[0,-sign,3000],[0,sign,-5000]]){
   assert.deepEqual(setup({...r,direction},prev,0,0),[a,b])
 }
 assert.deepEqual(setup({...r,session:'night'},prev,0,0),[])
 assert.deepEqual(setup(r,prev,3,1),[a,b])
 assert.deepEqual(setup(r,prev,4,1),[b])
 assert.deepEqual(setup(r,prev,3,2),[a])
 assert.deepEqual(setup(r,prev,220,200),[])
 assert.deepEqual(setup(r,undefined,0,0),[a])
 assert.deepEqual(setup(r,{...prev,end:0},0,0),[a])
 assert.deepEqual(setup(r,{...prev,orders:null},0,0),[a])
 r.attack=[30-4*sign,30]
 assert.deepEqual(setup(r,prev,0,0),[sign>0?'AN':'A',b])
 r.attack=[null,30]
 assert.deepEqual(setup(r,prev,0,0),[b])
 assert.deepEqual(setup({...r,orders:prev.orders},prev,0,0),[])
}
assert.ok(!html.includes('id="tip"'))
console.log('TX chart markers OK')

const storage=new Map()
const controls={
 controls:{querySelectorAll:()=>marks},
 sessions:{children:[]},span:{value:'0',options:[{value:'120'}]}
}
const panels=['displayPanel','markPanel','auditPanel']
const buttons=panels.map(key=>({
 getAttribute:()=>key,setAttribute(name,value){this[name]=value}
}))
controls.toolTabs={querySelectorAll:()=>buttons}
for(const key of panels)controls[key]={hidden:true}
controls.moveMax={valueAsNumber:-1}
const marks=['setupA','setupAN','setupB','setupBN','setupP','setupPN','setupG','setupC2','simEntry','simWatch','simProtect','simExtend','simExit','studyOnly'].map(id=>controls[id]={id,checked:false})
const layout=new Function('localStorage','$',`
 let session='all',groups=[['主散方向','direction']]
 ${script.slice(script.indexOf('function showTool('),script.indexOf('function paneControls('))}
 return {showTool,saveLayout,restoreLayout,hiddenPanes,heights,paneHeight,layoutKey}
`)({getItem:k=>storage.get(k),setItem:(k,v)=>storage.set(k,v)},id=>controls[id])
storage.set(layout.layoutKey,'{')
layout.restoreLayout()
assert.equal(layout.paneHeight('price'),182)
storage.set(layout.layoutKey,JSON.stringify({hidden:['direction','unknown'],heights:{price:268,direction:9999},span:'120',marks:[false,true]}))
layout.restoreLayout()
assert.equal(layout.paneHeight('price'),268)
assert.equal(layout.paneHeight('direction'),800)
assert.deepEqual([...layout.hiddenPanes],['direction'])
assert.equal(controls.span.value,'120')
assert.equal(marks[0].checked,false)
assert.equal(controls.setupB.checked,true)
assert.equal(controls.setupBN.checked,true)
assert.equal(controls.setupAN.checked,false)
assert.equal(controls.setupG.checked,true)
assert.equal(controls.setupC2.checked,true)
controls.setupG.checked=false
controls.setupP.checked=true
controls.setupBN.checked=false
controls.setupAN.checked=true
layout.heights.set('direction',155)
layout.saveLayout()
layout.heights.clear()
controls.setupG.checked=true
controls.setupP.checked=false
controls.setupBN.checked=true
controls.setupAN.checked=false
layout.restoreLayout()
assert.equal(layout.paneHeight('direction'),155)
assert.equal(controls.setupP.checked,true)
assert.equal(controls.setupG.checked,false)
assert.equal(controls.setupC2.checked,true)
controls.simExit.checked=false
controls.setupC2.checked=false
layout.saveLayout()
controls.simExit.checked=true
controls.setupC2.checked=true
layout.restoreLayout()
assert.equal(controls.setupC2.checked,false)
assert.equal(controls.simExit.checked,false)
assert.equal(controls.simEntry.checked,true)
assert.equal(controls.moveMax.value,-1)
assert.equal(controls.setupBN.checked,false)
assert.equal(controls.setupAN.checked,true)
layout.showTool('markPanel')
layout.saveLayout()
layout.showTool('auditPanel')
assert.equal(controls.markPanel.hidden,true)
assert.equal(controls.auditPanel.hidden,false)
layout.restoreLayout()
assert.equal(controls.markPanel.hidden,false)
assert.equal(controls.auditPanel.hidden,true)
assert.equal(buttons[1]['aria-expanded'],'true')
layout.showTool(null)
assert.ok(panels.every(key=>controls[key].hidden))
console.log('TX chart layout OK')

const drawSetup=new Function(script.slice(script.indexOf('function drawSetup('),script.indexOf('function draw('))+';return drawSetup')()
for(const width of [1,1.86,4,12]){
 const radius=Math.max(.5,Math.min(width*.32,2.5))
 const points=[]
 const ctx={beginPath(){},fill(){},arc(x,y,r){points.push([x,y,r])},
   moveTo(x,y){points.push([x,y])},lineTo(x,y){points.push([x,y])}}
 drawSetup(ctx,'A',30,20,width)
 assert.deepEqual(points.pop(),[30,17-radius,radius])
 drawSetup(ctx,'B',30,20,width)
 assert.equal(points[1][0],30+radius)
 assert.equal(points[3][0],30-radius)
 assert.deepEqual(points[2],[30,17])
}
console.log('TX setup marker geometry OK')

const zoomWindow=new Function(script.slice(script.indexOf('function zoomWindow('),script.indexOf('function zoom('))+';return zoomWindow')()
for(const scale of [.67,.8,1.25,1.5]){
 for(const index of [0,35,99]){
  const z=zoomWindow(380,280,100,scale,index)
  assert.equal(z.offset+z.index,280+index)
  assert.ok(z.index>=0&&z.index<z.size&&z.offset>=0&&z.offset+z.size<=380)
 }
}
assert.equal(zoomWindow(380,0,10,.67,0).size,8)
assert.equal(zoomWindow(380,0,350,1.5,0).size,380)
const chooseDay=new Function(script.slice(script.indexOf('function chooseDay('),script.indexOf('function rememberView('))+';return chooseDay')()
const days=['23','22','21'].map(trade_date=>({trade_date}))
assert.equal(chooseDay(days,'','21','22'),'21')
assert.equal(chooseDay(days,'',null,'22'),'22')
assert.equal(chooseDay(days,'',null,'20'),'23')
{
 const disk=new Map()
 const open=()=>new Function('localStorage',`
   const note={}
   const $=()=>note
   function editFolder(){}
   function renderFavorites(){}
   ${script.slice(script.indexOf('const favoriteKey='),script.indexOf('function editFolder('))}
   favorites=readFavorites()
   return {favoriteDays,readFavorites,saveFavorites,note}
 `)({getItem:k=>disk.get(k),setItem:(k,v)=>disk.set(k,v)})
 const first=open(),stale=open()
 const folders=[{name:'甲',days:['21','23','20']},{name:'乙',days:['23']}]
 first.saveFavorites(folders)
 const reopened=open()
 assert.deepEqual(reopened.readFavorites(),folders)
 const subset=reopened.favoriteDays([...days].reverse(),folders[0])
 assert.deepEqual(subset.map(r=>r.trade_date),['23','21'])
 assert.equal(chooseDay(subset,'22'),'23')
 assert.equal(chooseDay(subset,'21'),'21')
 assert.equal(reopened.favoriteDays(days,{days:[]}).length,0)
 stale.saveFavorites([])
 assert.match(stale.note.textContent,/其他分頁/)
 assert.deepEqual(first.readFavorites(),folders)
 console.log('TX favorite folders OK')
}
{
 const rule=new Function('clock',`
   ${script.slice(script.indexOf('function bandIndex('),script.indexOf('function showTool('))}
   ${script.slice(script.indexOf('function matchesDay('),script.indexOf('const markerVersion='))}
   ${script.slice(script.indexOf('function toggleFavoriteDay('),script.indexOf('function renderFavorites('))}
   ${script.slice(script.indexOf('function folderRule('),script.indexOf('async function syncAttackFavorites('))}
   return {folderRule,ruleMatches,mergeAttackResults,toggleFavoriteDay,favoriteVersion,windowCoversMarkers}
 `)(t=>new Date(t+28800000).toISOString().slice(0,16))
 const legacy=rule.folderRule({attackRule:{enabled:true}})
 assert(!rule.windowCoversMarkers(legacy))
 assert(rule.windowCoversMarkers({...legacy,end:'13:45'}))
 assert(!rule.windowCoversMarkers({...legacy,end:'13:45',ids:['flow0']}))
 assert(rule.windowCoversMarkers({...legacy,start:'15:00',end:'13:45',session:'all',ids:['flow0']}))
 const ticks=day.map(r=>({...r,o:100,c:100,attack:[0,0]}))
 const signal=(i,buy,sell,close)=>{
   ticks[i].attack=[buy,sell]
   ticks[i+2].c=close
   const hit=rule.ruleMatches(legacy,aggregate(ticks,3),ticks,[],true)
   ticks[i].attack=[0,0];ticks[i+2].c=100
   return hit
 }
 assert(signal(252,220,0,99))
 assert(signal(0,0,220,101))
 assert(!signal(252,219,0,99))
 assert(!signal(252,220,0,100))
 assert(!signal(255,0,220,101))
 const both={...legacy,mode:'all'}
 ticks[0].attack=[220,0];ticks[2].c=99
 ticks[3].attack=[0,220];ticks[5].c=101
 assert(rule.ruleMatches(both,aggregate(ticks,3),ticks,[],true))
 assert(!rule.ruleMatches({...both,end:'08:48'},aggregate(ticks,3),ticks,[],true))
 const overnight={...legacy,ids:['band2'],session:'night',start:'23:57',end:'00:03'}
 const overnightBars=aggregate(night,3)
 for(const [index,expected] of [[178,false],[179,true],[180,true],[181,false]]){
   overnightBars[index].direction=[0,0,5000]
   assert.equal(rule.ruleMatches(overnight,overnightBars,night,[],true),expected)
   delete overnightBars[index].direction
 }
 assert.equal(rule.favoriteVersion({trade_date:'a',core:true},{a:'full','core-a':'core'}),'core')
 const f={name:'test',days:['a'],attackRule:{enabled:true,checked:{},excluded:[]}}
 const results=[{day:'b',version:'v1',match:true},{day:'c',version:'v1',match:false}]
 const updated=rule.mergeAttackResults(f,results)
 assert.deepEqual(updated.days,['b','a'])
 assert.deepEqual(updated.attackRule.checked,{b:'v1',c:'v1'})
 assert.deepEqual(updated.attackRule.autoDays,['b'])
 const recheck={...updated,attackRule:{...updated.attackRule,checked:{}}}
 const changed=rule.mergeAttackResults(recheck,[
   {day:'a',version:'v1',match:false},{day:'b',version:'v1',match:false},{day:'c',version:'v1',match:true}])
 assert.deepEqual(changed.days,['c','a'])
 assert.deepEqual(changed.attackRule.autoDays,['c'])
 assert.deepEqual(rule.mergeAttackResults(recheck,[]).days,updated.days)
 assert.deepEqual(rule.mergeAttackResults(updated,[{day:'b',version:'v2',match:false}]).days,updated.days)
 assert.deepEqual(rule.mergeAttackResults(recheck,[{day:'a',version:'v2',match:true}]).attackRule.autoDays,['b'])
 assert.deepEqual(rule.mergeAttackResults(updated,results),updated)
 const removed=rule.toggleFavoriteDay(updated,'b')
 assert.deepEqual(rule.mergeAttackResults(removed,results).days,['a'])
 assert.deepEqual(rule.toggleFavoriteDay(removed,'b').attackRule.excluded,[])
 assert.deepEqual(rule.toggleFavoriteDay(removed,'b').attackRule.autoDays,[])
 console.log('TX automatic attack favorites OK')
}
console.log('TX zoom and date preference OK')

const setupApplies=new Function(script.slice(script.indexOf('function setupApplies('),script.indexOf('function drawSetup('))+';return setupApplies')()
const plotKeys=['direction','attack','orders','money','flow','iv','atm']
assert.deepEqual(plotKeys.filter(k=>setupApplies('A',k)),['attack'])
assert.deepEqual(plotKeys.filter(k=>setupApplies('B',k)),['orders'])
for(const kind of ['P','PN','G'])assert.deepEqual(plotKeys.filter(k=>setupApplies(kind,k)),['attack'])
assert.ok(!plotKeys.some(k=>setupApplies(null,k)))
console.log('TX subplot markers OK')

const {allGroups,plots,guide,seriesColor}=new Function(script.slice(script.indexOf('const allGroups='),script.indexOf('function renderGuide('))+';return {allGroups,plots,guide,seriesColor}')()
assert.deepEqual(allGroups.map(g=>g[1]),['direction','attack','orders','money','flow'])
for(const [,key,count] of allGroups){
 assert.equal(guide[key].labels.length,count)
 assert.equal(plots[key].length,count)
 assert.ok(guide[key].note && guide[key].source)
}
assert.deepEqual(guide.direction.labels,['散戶','大戶','總和'])
assert.deepEqual(guide.attack.labels,['多方攻擊','空方攻擊'])
assert.deepEqual(guide.flow.labels,['OPOF'])
assert.deepEqual(guide.orders.labels,['大戶掛單','散戶成交','市場掛單'])
assert.deepEqual(guide.money.labels,['Call-總和','Put-總和','Call-主力','Put-主力'])
assert.deepEqual(plots.orders.map(p=>p[0]),['bar','bar','line'])
assert.deepEqual(plots.money.map(p=>p[0]),['bar','bar','line','line'])
assert.equal(seriesColor(plots.flow[0],-1),plots.flow[0][2])
assert.equal(seriesColor(plots.flow[0],0),plots.flow[0][1])
console.log('TX indicator guide OK')

const markDivergences=new Function(script.slice(script.indexOf('function opposite('),script.indexOf('function showTool('))+';return markDivergences')()
{
 const {matchesDay,dayMarkers}=new Function('markDivergences','bandIndex','setup','goldSignal','goldTrade',
   script.slice(script.indexOf('function matchesDay('),script.indexOf('function stopFinding('))+
   ';return {matchesDay,dayMarkers}')(markDivergences,bandIndex,setup,goldSignal,goldTrade)
 const limits={attackMin:220,orderMin:200,moveMax:5}
 const bars=aggregate(day.slice(0,6),3)
 bars[0].attack=[220,0]
 bars[0].money=[2,1,2,1]
 bars[1].attack=[0,230]
 bars[1].direction=[0,0,-4001]
 bars[1].money=[-3,2,2,-3]
 const found=dayMarkers(bars,day,[],limits,false,false)
 assert(matchesDay(found,{ids:['setupA','setupAN','band3','flow0'],mode:'all'}))
 assert(matchesDay(found,{ids:['setupA','setupG'],mode:'any'}))
 assert(!matchesDay(found,{ids:['setupA','setupG'],mode:'all'}))
 assert(!matchesDay(found,{ids:[],mode:'all'}))
 assert(!dayMarkers(bars,day,[],limits,true,false).has('flow0'))
 assert(!dayMarkers(bars,day,[],limits,false,true).has('flow0'))
 assert(!dayMarkers(bars,day,[],{...limits,attackMin:221},false,false).has('setupA'))
 console.log('TX marker day search OK')
}
{
 const storage=new Map(),choices=['setupG','setupC2','flow1'].map(value=>({value}))
 const reopen=()=>new Function('localStorage',`
   ${script.slice(script.indexOf('const dateQueryKey='),script.indexOf('function initDateSearch('))}
   return {saveDateQuery,read:loadDateQuery}
 `)({getItem:k=>storage.get(k)??null,setItem:(k,v)=>storage.set(k,v),removeItem:k=>storage.delete(k)})
 const applied={ids:['setupG','setupC2'],mode:'all'},draft={ids:['flow1'],mode:'any'}
 const page=reopen()
 assert.equal(page.read('draft',choices),null)
 page.saveDateQuery('active',applied)
 page.saveDateQuery('draft',draft)
 assert.deepEqual(reopen().read('active',choices),applied)
 assert.deepEqual(reopen().read('draft',choices),draft)
 assert.equal(reopen().read('active',choices.slice(1)),null)
 page.saveDateQuery('active',null)
 assert.equal(reopen().read('active',choices),null)
 assert.deepEqual(reopen().read('draft',choices),draft)
 page.saveDateQuery('draft',{ids:[],mode:'all'})
 assert.deepEqual(reopen().read('draft',choices),{ids:[],mode:'all'})
 page.saveDateQuery('draft',{ids:['unknown'],mode:'invalid'})
 assert.equal(reopen().read('draft',choices),null)
 console.log('TX date search preferences OK')
}
{
 const disk=new Map()
 const open=()=>new Function('aggregate','markDivergences','bandIndex','setup','goldSignal','goldTrade','localStorage',`
   const dayIndex=new Map()
   ${script.slice(script.indexOf('function attackDelta('),script.indexOf('function goldSignal('))}
   ${script.slice(script.indexOf('function dayMarkers('),script.indexOf('function stopFinding('))}
   return {markerKeys,summarizeDay,summaryMarkers,dayMarkers,storeSummary,readSummary,dayIndex}
 `)(aggregate,markDivergences,bandIndex,setup,goldSignal,goldTrade,{
   getItem:key=>disk.get(key),setItem:(key,value)=>disk.set(key,value)
 })
 const first=open(),days=['a','b','c','d'].map(trade_date=>({trade_date}))
 const versions={a:'1',b:'2',c:'3',d:'4','core-b':'5'}
 const keys=first.markerKeys(days,versions)
 assert.deepEqual(first.markerKeys(days.slice(0,3),versions),keys.slice(0,3))
 const changed=first.markerKeys(days,{...versions,b:'6'})
 assert.deepEqual(changed.map((v,i)=>v!==keys[i]),[false,true,true,false])
 const review=first.markerKeys(days.map(d=>({...d,grade:d.trade_date==='b'?'review':null})),versions)
 assert.deepEqual(review.map((v,i)=>v!==keys[i]),[false,false,true,false])
 assert.notEqual(first.markerKeys([days[0],{...days[1],core:true}],versions)[1],keys[1])
 const minutes=day.map((r,i)=>({...r,attack:i%2?[0,260]:[300,0],orders:[0,0,i*80],
   direction:[0,0,i*40],money:i%5?[2,1,2,1]:[-3,2,2,-3]}))
 for(let i=0;i<3;i++)assert(first.storeSummary(days[i].trade_date,first.summarizeDay(minutes,[],false,keys[i])))
 const next=open()
 assert.deepEqual(days.map((d,i)=>next.readSummary(d.trade_date,keys[i])),[true,true,true,false])
 for(const [attackMin,orderMin,moveMax,study] of [[0,0,-1,true],[220,200,5,false],[350,500,20,true]]){
   const limits={attackMin,orderMin,moveMax}
   assert.deepEqual(next.summaryMarkers(next.dayIndex.get('a'),limits,study),
     next.dayMarkers(aggregate(minutes,3),minutes,[],limits,study,false))
 }
 assert(!next.readSummary('b',changed[1]))
 assert(!next.readSummary('a',null))
 console.log('TX persistent day marker cache OK')
}
const sample=Array.from({length:22},(_,i)=>({session:'day',stamp:i*180000,money:[2,1,2,1]}))
sample[1].money=sample[2].money=[-3,2,2,-3]
sample[3].money=[3,-2,-2,3]
sample[4].money=[null,-2,2,3]
sample[5].money=[-3,2,2,-3]
sample[7].money=[-3,2,2,-3]
sample[8].money=[1,2,3,2]
sample[9].money=[2,1,1,2]
sample[11].money=sample[13].money=[-3,2,2,-3]
markDivergences(sample)
assert.deepEqual(sample[0].divs,[])
assert.deepEqual(sample[1].studyDivs,[0,2,3])
assert.deepEqual(sample[2].divs,[])
assert.deepEqual(sample[3].divs,[1,2,3])
assert.deepEqual(sample[3].studyDivs,[])
assert.deepEqual(sample[5].divs,[3])
assert.deepEqual(sample[7].studyDivs,[])
assert.deepEqual(sample[11].studyDivs,[0,2,3])
assert.deepEqual(sample[8].divs,[])
assert.deepEqual(sample[9].divs,[1])
assert.deepEqual(sample[13].divs,[0,2,3])
assert.deepEqual(sample[13].studyDivs,[])
sample[1].session='night'
sample[7].stamp+=60000
markDivergences(sample)
assert.deepEqual(sample[1].divs,[])
assert.deepEqual(sample[2].divs,[])
assert.deepEqual(sample[7].divs,[])
const nightFlow=sample.slice(0,3).map((r,i)=>({...r,session:'night',stamp:i*180000}))
markDivergences(nightFlow)
assert.deepEqual(nightFlow[1].divs,[0,2,3])
nightFlow[1].stamp=300000
markDivergences(nightFlow)
assert.deepEqual(nightFlow[1].divs,[])
console.log('TX flow divergence OK')

const goldBars=Array.from({length:81},(_,i)=>{
 const stamp=(45+3*i)*60000
 return {session:'day',stamp,end:stamp+120000,o:101,c:102,h:104,l:100,attack:[240,20]}
})
for(const i of [5,79,80])Object.assign(goldBars[i],{o:104,c:103})
assert.equal(goldSignal(goldBars,5),true)
assert.equal(goldSignal(goldBars,79),true)
assert.equal(goldSignal(goldBars,80),false)
assert.equal(goldSignal(goldBars.slice(1),4),false)
for(const change of [{attack:[239,20]},{c:102},{o:103},{session:'night'},{h:105}]){
 const bars=goldBars.slice()
 bars[5]={...bars[5],...change}
 assert.equal(goldSignal(bars,5),false)
}
goldBars[4].c=101
assert.equal(goldSignal(goldBars,5),false)

assert.deepEqual(plotKeys.filter(k=>setupApplies('C2',k)),['attack','orders'])
const c2Bars=goldBars.slice(0,8).map((b,i)=>({...b,setup:[],o:1000,c:1010,h:1020,l:970,
 attack:[0,0],orders:[0,0,100-i]}))
Object.assign(c2Bars[5],{o:1030,h:1030,c:1020,attack:[240,20]})
Object.assign(c2Bars[6],{h:1206,attack:[300,0]})
Object.assign(c2Bars[7],{h:1208,attack:[180,0]})
const c2Minutes=c2Bars.flatMap(b=>[0,1,2].map(i=>({...b,stamp:b.stamp+i*60000})))
const c2Warning=(...args)=>goldTrade(...args)?.find(e=>e.key==='C2')?.bar
assert.deepEqual(goldTrade(c2Bars,c2Minutes).map(e=>e.key),['Entry','Watch','C2'])
const next={...c2Bars[7],stamp:c2Bars[7].stamp+180000,end:c2Bars[7].end+180000,o:1150}
const closed=goldTrade([...c2Bars,next],[...c2Minutes,next]).at(-1)
assert.equal(closed.net,100)
assert.equal(closed.label,'C2 保護出場')
assert.equal(c2Warning(c2Bars,c2Minutes),c2Bars[7])
for(const change of [{orders:[0,0,94]},{orders:[0,0,null]},{attack:[181,0]},{attack:[null,0]},{h:1207}]){
 const bars=c2Bars.slice()
 bars[7]={...bars[7],...change}
 assert.equal(c2Warning(bars,c2Minutes.map(m=>m.stamp>=bars[7].stamp?{...m,...change}:m)),undefined)
}
assert.equal(c2Warning(c2Bars,c2Minutes.slice(0,-1)),undefined)
c2Minutes[18].l=800
assert.equal(c2Warning(c2Bars,c2Minutes),undefined)
console.log('TX C2 warning OK')

function simulateExit(close,high,low){
 const bars=c2Bars.slice(0,6)
 for(let i=6;i<36;i++){
   const stamp=bars[0].stamp+i*180000
   bars.push({...bars[0],stamp,end:stamp+120000,h:high,l:low,c:close})
 }
 const ticks=bars.flatMap(b=>[0,1,2].map(i=>({...b,stamp:b.stamp+i*60000})))
 return goldTrade(bars,ticks)
}
assert.equal(simulateExit(1037,1040,990).at(-1).label,'60 分出場')
assert.deepEqual(simulateExit(1038,1040,990).map(e=>e.key),['Entry','Extend','Exit'])
assert.equal(simulateExit(1038,1040,990).at(-1).label,'90 分出場')
assert.equal(simulateExit(1010,1020,800).at(-1).label,'初始停損')
assert.deepEqual(simulateExit(1500,1508,990).map(e=>e.key),['Entry','Watch','Protect','Exit'])
assert.equal(simulateExit(1500,1508,990).at(-1).label,'P4 保護出場')
console.log('TX gold simulation OK')

// A preset replaces the whole checklist without losing the user's saved thresholds.
const presetTest=new Function('markerChecks','thresholds',`
 ${script.slice(script.indexOf('const markerPresets='),script.indexOf('const layoutKey='))}
 ${script.slice(script.indexOf('function readMarkers('),script.indexOf('function updateMarkerPanel('))}
 ${script.slice(script.indexOf('function applyMarkers('),script.indexOf('function initMarkers('))}
 const period=3,refreshSetups=()=>{},saveLayout=()=>{},draw=()=>{},updateMarkerPanel=()=>{}
 personalMarks=readMarkers()
 return key=>{applyMarkers(key);return readMarkers()}
`)([...marks,...['band0','flow0','flow1','flow2','flow3'].map(id=>({id,checked:true}))],
 ['attackMin','orderMin','moveMax'].map(id=>({id,value:17,get valueAsNumber(){return this.value}})))
assert.deepEqual(presetTest('focus').ids,['setupG','simEntry','simExit'])
assert.deepEqual(presetTest('protect').ids,['setupC2','simWatch','simProtect','simExit'])
assert.equal(presetTest('replay').ids.length,7)
assert.deepEqual(presetTest('attack'),{ids:['setupP','setupG'],thresholds:{attackMin:220,orderMin:17,moveMax:-1}})
assert.deepEqual(presetTest('flow').ids,['studyOnly','flow0','flow1'])
assert.deepEqual(presetTest('none').ids,[])
assert.ok(presetTest('mine').ids.includes('band0'))
assert.equal(presetTest('mine').thresholds.attackMin,17)
console.log('TX marker presets OK')

const markerNotes=new Function(script.slice(script.indexOf('function markerNotes('),
 script.indexOf('function renderMarkerGuide('))+';return markerNotes')()
const notes=markerNotes({attackMin:321,orderMin:123,moveMax:-1})
const noteKeys=[...marks.map(c=>c.id),...Array.from({length:4},(_,i)=>['band'+i,'flow'+i]).flat()]
assert.deepEqual(Object.keys(notes).sort(),noteKeys.sort())
for(const entry of Object.values(notes)){
 assert.equal(entry.length,3)
 assert.ok(entry.every(part=>part.length>0&&!part.includes('undefined')))
}
assert.match(notes.setupA[1],/321/)
assert.match(notes.setupBN[1],/123/)
assert.match(notes.setupP[1],/-1/)
assert.match(notes.setupG[1],/220/)
assert.match(markerNotes({attackMin:0,orderMin:0,moveMax:5}).setupB[1],/大於 0/)
console.log('TX marker guide OK')

const explain=new Function('fmt','signed','clock','flowSigns','attackDelta','bands','divTypes','tradeStyles',`
 ${script.slice(script.indexOf('function tradeExplanation('),script.indexOf('function draw('))}
 return signalRows
`)(String,String,String,()=>[0,0,0],b=>b.attack[0]-b.attack[1],
 [['positive','red']],[['▲','net','purple'],null,['○','call','blue']],{C2:['✕','orange'],Exit:['▼','red']})
const limits={attackMin:123,orderMin:50,moveMax:-1,studyOnly:true}
const hoverBars=[{orders:[0,0,90]},{
 attack:[110,250],orders:[0,0,30],o:100,c:102,direction:[2010,4,2014],money:[20,50,-4,-10]
}]
const readout=explain(hoverBars,1,['AN','PN','BN'],[0,2],0,[],limits)
assert.equal(readout.length,6)
assert.match(readout[0].description,/140 ≥ 123/)
assert.match(readout[1].description,/-2 點 ≤ -1/)
assert.match(readout[2].description,/60 ≥ 50/)
assert.match(readout[3].description,/2014/)
assert.match(readout[4].description,/-30.*6.*30 分鐘/)
assert.match(readout[5].description,/20.*-4/)
assert.deepEqual(explain(hoverBars,1,[],[],-1,[],limits),[])
const warn=goldTrade(c2Bars,c2Bars.flatMap(b=>[0,1,2].map(i=>({...b,stamp:b.stamp+i*60000})))).at(-1)
assert.match(explain(c2Bars,7,['C2'],[],-1,[warn],limits)[0].description,/300 → 180.*40.0%.*95 → 94 → 93/)
assert.match(explain([next],0,[],[],-1,[closed],limits)[0].description,/1108.*100 點/)
console.log('TX hover explanations OK')
