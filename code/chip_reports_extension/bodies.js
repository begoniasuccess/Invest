"use strict";
function readBodies(){
  if(location.origin!=="https://alpha.futures-ai.com"||location.pathname!=="/chips-report")return;
  const titles=["選擇權賣方熱度","選擇權買方熱度","選擇權價平和","三大法人持倉","大額交易人","散戶多空情緒","市場個股趨勢","振幅排行","壓盤力度","高低檔及MA乖離程度"];
  const legends=["賣方熱度","買方熱度","波動率溫度","三大法人市場熱度","大額交易人期貨","散戶多空情緒","上市家數漲跌家數百分比","振幅區間","每日K棒分類","高低檔及MA乖離程度"];
  const report=document.querySelector("h2")?.innerText.trim(), id=titles.indexOf(report);
  const d=document.querySelector("iframe")?.contentDocument;
  const legend=d?.body.innerText.replace(/\s/g,"");
  if(id<0||!legend?.includes(legends[id])||!legend.includes("台指期(日盤)"+(id===9?"1小時":"1天")+"TFE"))return;
  const c=[...d.querySelectorAll("canvas")].find(e=>e.clientWidth>180);
  if(!c||c.width*c.height>12000000)return;
  const w=c.width,h=c.height,p=c.getContext("2d").getImageData(0,0,w,h).data;
  // Sample only opaque body fills. Exclude wicks, labels, indicator bands and antialiasing.
  const palette=(id===8?"43a047 d42f2f ffcc00 999999":id>=6?"38a169 e53e3e":
    id===2?"ff3333 999999 0066ff ff6600 00aaff":id===5?"03c8a7 00aaff 0055ff ff6600 ff3333 ffcc00":
    "0066ff 00aaff 2ba7ab ffcc00 ff6600 ff3333").split(" ");
  if(id<6&&!palette.includes("999999"))palette.push("999999");
  const rgb=new Set(palette.map(k=>parseInt(k,16))), runs=[];
  for(let x=0;x<w;x++){
    let top=-1,end=-1,color;
    for(let y=0;y<h;y++){
      const i=4*(y*w+x),k=p[i]*65536+p[i+1]*256+p[i+2];
      if(p[i+3]!==255||!rgb.has(k))continue;
      if(top<0){top=y;color=k}
      if(color!==k||end>=0&&y!==end+1){
        // A blue selection handle can split a single gray body. Never bridge the gap.
        if(id<6&&color===0x999999&&k===color&&y-end>=6&&y-end<=22){
          let blue=0;
          for(let row=end+1;row<y;row++)for(let col=Math.max(0,x-10);col<=Math.min(w-1,x+10);col++){
            const j=4*(row*w+col);
            if(p[j]>=60&&p[j]<=70&&p[j+1]>=150&&p[j+1]<=158&&p[j+2]>=228&&p[j+2]<=236&&p[j+3]===255)blue++;
          }
          if(blue>=3)return {selectionBlocked:true};
        }
        return;
      }
      end=y;
    }
    if(top<0)continue;
    const last=runs.at(-1);
    if(last&&last.right===x-1&&last.color===color&&last.top===top&&last.end===end)last.right=x;
    else runs.push({x,right:x,top,end,color});
  }
  // A vertical settlement marker can split a body into two narrow strips.
  // Require identical original pixels on both sides and the normal body width.
  const width=b=>b.right-b.x+1;
  const widths=runs.filter(b=>b.x>0&&b.right<w-1&&width(b)>=3).map(width).sort((a,b)=>a-b);
  const typical=widths[Math.floor(widths.length/2)];
  const joined=[];
  for(const b of runs){
    const a=joined.at(-1);
    if(a&&a.color===b.color&&a.top===b.top&&a.end===b.end&&
       b.x===a.right+2&&width(a)===width(b)&&b.right-a.x+1===typical){
      let line=0;
      for(let y=0;y<h;y++){
        const i=4*(y*w+b.x-1);
        if(p[i]===221&&p[i+1]===222&&p[i+2]===222&&p[i+3]===255)line++;
      }
      if(line>h/2){a.right=b.right;continue}
    }
    joined.push(b);
  }
  const bars=joined.filter(b=>b.x>0&&b.right<w-1&&b.right-b.x>=2);
  if(bars.length<20||bars.length>2000)return;
  const step=(bars.at(-1).x-bars[0].x)/(bars.length-1);
  if(step<4||bars.some((b,i)=>Math.abs(b.x-bars[0].x-i*step)>1.1||b.top===0||b.end===h-1))return;
  const frame={report,period:id===9?"60":"1D",bodies:bars.map(b=>[b.top,b.end,b.color.toString(16).padStart(6,"0")])};
  // A single zero or a missing API response cannot establish the end of history.
  if(id<6&&id!==3&&bars.every(b=>b.color===0x999999)){
    const heat=["全市場","週三選","週五選"];
    const labels=[heat,heat,["隱含波動率","週三選擇權價平和","週五選擇權價平和"],null,
      ["前五大交易人期貨留倉口數","前十大交易人期貨留倉口數","後五大交易人期貨留倉口數"],
      ["散戶留倉口數(小台)","散戶留倉口數(微台)"]][id];
    const lines=d.body.innerText.split(/\n/).map(s=>s.trim()).filter(Boolean);
    const tail=lines.slice(lines.indexOf(legends[id])+1);
    if(lines.includes(legends[id])&&labels.every(label=>tail.includes(label))&&
       tail.every(s=>labels.includes(s)||/^(?:[-−—–]+|N\/A|NaN|[+−-]?0(?:\.0+)?[KMB%]?)$/i.test(s)))
      frame.emptyGray=true;
  }
  return frame;
}
