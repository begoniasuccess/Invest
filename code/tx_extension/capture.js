"use strict";
const series = new Set(["TX1","bs_indicator_acc","bs_indicator","trade_info","opmf_acc","opof","iv"]);
function source(url) {
  const u = new URL(url);
  const p = u.searchParams;
  if (u.origin !== "https://tv-signalr.cht.futures-ai.com" || u.pathname !== "/history" ||
      p.get("agent") !== "futuresai" || p.get("product") !== "web" ||
      p.get("resolution") !== "1" || p.has("intraday")) return;
  const s = p.get("symbol") || "";
  const key = s === "TX-1" ? "TX1" : s.startsWith("TX-1#") ? s.slice(5) : "";
  if (series.has(key)) return key;
}

function collect(target, text) {
  const rows = JSON.parse(text).bars;
  if (!Array.isArray(rows) || !rows.length || rows.length > 30000) throw Error();
  const staged = new Map();
  for (const row of rows) {
    const t = row.time;
    if (!Number.isSafeInteger(t) || t % 60000 || t < Date.UTC(2010,0,1) || t > Date.now()) continue;
    const item = {time:t};
    for (const field of ["open","high","low","close","volume"]) {
      if (!Object.hasOwn(row,field)) continue;
      const n = row[field];
      if (n !== null && !Number.isFinite(n)) throw Error();
      item[field] = n;
    }
    const old = staged.get(t) || target.get(t);
    if (old && JSON.stringify(old) !== JSON.stringify(item)) throw Error();
    if (!old) staged.set(t,item);
  }
  if (target.size + staged.size > 30000) throw Error();
  for (const [t,r] of staged) target.set(t,r);
  return [...staged.values()];
}
