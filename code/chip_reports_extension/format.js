"use strict";
const reports = ["選擇權賣方熱度","選擇權買方熱度","選擇權價平和","三大法人持倉","大額交易人","散戶多空情緒","市場個股趨勢","振幅排行","壓盤力度","高低檔及MA乖離程度"];
function source(url) {
  const u=new URL(url), q=u.searchParams;
  if(u.origin!=="https://tv-signalr.cht.futures-ai.com" || u.pathname!=="/history" ||
     q.getAll("resolution").length!==1 || !["D","1D","60"].includes(q.get("resolution")) || q.getAll("symbol").length!==1) return;
  const symbol=q.get("symbol");
  if(q.get("resolution")==="60" && symbol!=="TXAM-1")return;
  if(/^TXAM-1(?:#[a-zA-Z0-9_-]{1,64}(?:\|[a-zA-Z0-9_]+@[a-zA-Z0-9_.-]+)*)?$/.test(symbol) &&
      symbol.length<=200 && !/cookie|token|secret|password|authorization/i.test(symbol)) return symbol;
}
function decode(body, encoding) {
  if(encoding && encoding!=="base64") throw Error();
  const data=JSON.parse(encoding?atob(body):body);
  if(data.error||data.success===false||data.ok===false||data.s==="error"||data.status==="error")throw Error();
  const {bars}=data;
  if(!Array.isArray(bars)) throw Error();
  return bars.map(b=>{
    if(!Number.isSafeInteger(b.time)||b.time<315532800000||b.time>=4102444800000) throw Error();
    const row={time:b.time};
    for(const k of ["open","high","low","close","volume"]){
      if(!Object.hasOwn(b,k))continue;
      if(b[k]!==null && !Number.isFinite(b[k]))throw Error();
      row[k]=b[k];
    }
    if(Object.keys(row).length===1)throw Error();
    return row;
  });
}
function merge(series, rows, seenAt){
  for(const bar of rows){
    const id=JSON.stringify(bar);
    if(!series.has(id))series.set(id,{...bar,seenAt});
  }
}
function pack(report, groups){
  if(!reports.includes(report))throw Error();
  return {schema:"invest.chips.v1",report,period:report===reports[9]?"60":"1D",exportedAt:Date.now(),
    series:Array.from(groups,([symbol,items])=>({symbol,bars:[...items.values()].sort((a,b)=>a.time-b.time)}))};
}
if(typeof module!=="undefined")module.exports={reports,source,decode,merge,pack};
