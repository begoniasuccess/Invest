"""Local chart index. Reuse the browser's pure marker functions in QuickJS."""
import json
from itertools import groupby
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from common import db

FAV = "tx-chart-favorites-v1"
LEVEL = "tx-chart-levels-v1:"
SCHEMA = """
CREATE TABLE IF NOT EXISTS tx.marker_status(
 day date PRIMARY KEY, version text NOT NULL, summary jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS tx.marker_events(
 day date REFERENCES tx.marker_status ON DELETE CASCADE,
 stamp bigint NOT NULL, session text NOT NULL, minute text NOT NULL,
 marker text NOT NULL, magnitude float8, movement float8, study boolean);
CREATE INDEX IF NOT EXISTS marker_lookup ON tx.marker_events(marker,day,minute);
CREATE TABLE IF NOT EXISTS tx.chart_preferences(
 key text PRIMARY KEY, value text NOT NULL);
CREATE TABLE IF NOT EXISTS tx.chart_levels(
 key text PRIMARY KEY, value text NOT NULL);
CREATE TABLE IF NOT EXISTS tx.chart_backup(
 id int PRIMARY KEY, original jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS tx.favorite_folders(
 position int PRIMARY KEY, folder jsonb NOT NULL);
CREATE OR REPLACE VIEW tx.favorite_rules AS
 SELECT folder->>'name' AS name, folder->'attackRule' AS rule
 FROM tx.favorite_folders WHERE folder ? 'attackRule';
CREATE OR REPLACE VIEW tx.favorite_days AS
 SELECT folder->>'name' AS name, d::date AS day,
 CASE WHEN (folder->'attackRule'->'autoDays') ? d THEN 'auto' ELSE 'manual' END AS source
 FROM tx.favorite_folders, jsonb_array_elements_text(folder->'days') AS dates(d);
"""


def connect():
    return psycopg.connect(db._get_dsn(), dbname="tx_chips", row_factory=dict_row,
                            connect_timeout=5)


def engine():
    import quickjs
    html = Path(__file__).with_name("tx_view.html").read_text(encoding="utf8")

    def block(start, end):
        i = html.index(start)
        return html[i:html.index(end, i)]

    ctx = quickjs.Context()
    ctx.eval(block("const clock=", "\n") + "\n" +
             block("function aggregate(", "const barTime=") +
             block("function bandIndex(", "function showTool(") +
             block("function matchesDay(", "function readSummary(") + """
    function compute(input){
      const [rows,prev,core,version]=JSON.parse(input)
      const history=prev?previousBars(prev):[]
      const summary=summarizeDay(rows,history,core,version)
      const bars=aggregate(rows,3), events=[]
      const add=(b,key,amount=null,move=null,study=null)=>
        events.push([b.stamp,b.session,clock(b.stamp).slice(11),key,amount,move,study])
      for(const [i,b] of bars.entries()){
        const band=bandIndex(b.direction?.[2])
        if(band>=0)add(b,'band'+band)
        if(goldSignal(bars,i))add(b,'setupG')
        for(const key of setup(b,bars[i-1],0,0,Infinity)){
          const delta=attackDelta(b)
          if(key.startsWith('B'))add(b,'setup'+key,Math.abs(b.orders[2]-bars[i-1].orders[2]))
          else add(b,'setup'+key,Math.abs(delta),Math.sign(delta)*(b.c-b.o))
        }
      }
      for(const e of goldTrade(bars,rows,history)||[])
        add(e.bar,e.key==='C2'?'setupC2':'sim'+e.key)
      return JSON.stringify([summary,events])
    }
    """)
    return ctx.get("compute")


def refresh(install=False):
    import tx_view
    with connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(853210)")
        if install:
            c.execute(SCHEMA)
        old = {str(r["day"]): r for r in c.execute("SELECT * FROM tx.marker_status")}
        versions = tx_view.marker_versions()
        compute = engine()
        previous, prior, changed = "", None, []
        for r in reversed(tx_view.chart_days()):
            day = str(r["trade_date"])
            core = bool(r.get("core"))
            key = ("core-" if core else "") + day
            own = key + ":" + versions[key]
            stamp = "tx-markers-v1|" + own + "|" + previous
            item = old.get(day)
            if not item or item["version"] != stamp:
                rows = tx_view.minute(r["trade_date"], core)
                summary, events = json.loads(compute(json.dumps(
                    [rows, prior, core, stamp], default=float)))
                c.execute("DELETE FROM tx.marker_status WHERE day=%s", (day,))
                c.execute("INSERT INTO tx.marker_status VALUES (%s,%s,%s)",
                          (day, stamp, Jsonb(summary)))
                with c.cursor().copy("COPY tx.marker_events FROM STDIN") as copy:
                    for event in events:
                        copy.write_row([day, *event])
                changed.append(day)
            else:
                summary = item["summary"]
            if r.get("grade") != "review":
                previous, prior = own, summary
        if changed:
            lock(c)
            update_folders(c, folders(c), changed)
        return len(changed)



DEFAULT = dict(ids=["setupP", "setupPN"], mode="any", session="day", start="08:45",
               end="13:00", limits=dict(attackMin=220, orderMin=200, moveMax=-1), study=False)


def confirmed_breakouts(c, signals, before_1300=False, *, below=False, before_1230=False):
    """Check later bars in the same session, including bars after the signal cutoff."""
    if not signals:
        return set()
    rows = c.execute("""
        WITH minutes AS (
            SELECT trade_date,stamp,h,l,c FROM tx.bars
            WHERE period='1m' AND session='day' AND trade_date=ANY(%(days)s)
            UNION ALL
            SELECT trade_date,stamp,(payload->'TX1'->>'high')::numeric,
                   (payload->'TX1'->>'low')::numeric,
                   (payload->'TX1'->>'close')::numeric
            FROM tx.core_1m t
            WHERE session='day' AND trade_date=ANY(%(days)s)
              AND NOT EXISTS (SELECT FROM tx.coverage
                              WHERE period='1m' AND trade_date=t.trade_date)
        )
        SELECT trade_date, stamp-stamp%%180000 AS start_ms, max(h) AS high, min(l) AS low,
               max(c) FILTER (WHERE stamp%%180000=120000) AS close
        FROM minutes
        GROUP BY trade_date, stamp-stamp%%180000
        HAVING count(DISTINCT stamp)=3 AND count(h)=3 AND count(l)=3 AND count(c)=3
        ORDER BY trade_date, start_ms
    """, {"days": list(signals)})
    hits = set()
    for day, group in groupby(rows, lambda row: row["trade_date"]):
        if three_above_high(group, signals[day], before_1300, below=below, before_1230=before_1230):
            hits.add(str(day))
    return hits


def three_above_high(bars, signals, before_1300=False, *, below=False, before_1230=False):
    # Negate prices to check downside breaks with the same strict comparison.
    sign, field = (-1, "low") if below else (1, "high")
    cutoff = 750 if before_1230 else 780 if before_1300 else None
    level = previous = None
    streak = 0
    for bar in bars:
        stamp = bar["start_ms"]
        # Taipei day session. The 12:57 bar closes exactly at 13:00.
        if cutoff and (stamp // 60000 + 480) % 1440 + 3 >= cutoff:
            break
        if previous is None or stamp != previous + 180000:
            streak = 0
        streak = streak + 1 if level is not None and sign * bar["close"] > level else 0
        if streak == 3:
            return True
        if stamp in signals and (level is None or sign * bar[field] < level):
            level, streak = sign * bar[field], 0
        previous = stamp
    return False


def search(c, rule, days=None):
    c.execute("SET LOCAL max_parallel_workers_per_gather=0")
    ids = sorted(set(rule["ids"]))
    params = dict(rule["limits"], ids=ids, study=rule["study"], session=rule.get("session", "all"),
                  start=rule.get("start", "00:00"), end=rule.get("end", "24:00"),
                  n=len(ids) if rule["mode"] == "all" else 1, days=days)
    below = rule.get("threeBelowLow", False)
    confirm = rule.get("threeAboveHigh") or below
    if confirm and (not ids or not set(ids) <= {"setupP", "setupPN"} or
                    params["session"] != "day" or (len(ids) > 1 and rule["mode"] != "any") or
                    (below and rule.get("threeAboveHigh"))):
        raise ValueError("連三根確認請選日盤 △、▽ 任一標記及單一突破方向")
    matches = c.execute("""
        SELECT day, array_agg(stamp) AS stamps FROM tx.marker_events
        WHERE marker=ANY(%(ids)s) AND (%(days)s::date[] IS NULL OR day=ANY(%(days)s::date[]))
          AND (%(session)s='all' OR session=%(session)s)
          AND CASE WHEN %(start)s < %(end)s THEN minute>=%(start)s AND minute<%(end)s
                   ELSE minute>=%(start)s OR minute<%(end)s END
          AND (NOT %(study)s OR study IS NOT FALSE)
          AND (magnitude IS NULL OR magnitude >= CASE WHEN marker IN ('setupB','setupBN')
               THEN %(orderMin)s ELSE %(attackMin)s END)
          AND (marker NOT IN ('setupP','setupPN') OR movement<=%(moveMax)s)
        GROUP BY day HAVING count(DISTINCT marker)>=%(n)s
    """, params)
    if confirm:
        return confirmed_breakouts(c, {r["day"]: set(r["stamps"]) for r in matches},
                                   rule.get("before1300", False), below=below,
                                   before_1230=rule.get("before1230", False))
    return {str(r["day"]) for r in matches}


def lock(c):
    c.execute("SELECT pg_advisory_xact_lock(853211)")


def folders(c):
    return [r["folder"] for r in c.execute("SELECT folder FROM tx.favorite_folders ORDER BY position")]


def update_folders(c, items, changed=None):
    prior = {f["name"]: f.get("attackRule") or {} for f in folders(c)}
    for f in items:
        rule = f.get("attackRule")
        if not rule or not rule["enabled"]:
            continue
        previous = prior.get(f["name"], {})
        criteria = rule.get("criteria", DEFAULT)
        revised = previous.get("criteria", DEFAULT) != criteria
        if changed is None and not revised and previous.get("enabled"):
            continue
        hits = search(c, criteria, changed) - set(rule["excluded"])
        days, auto = set(f["days"]), set(rule.get("autoDays", []))
        if revised or criteria.get("threeAboveHigh") or criteria.get("threeBelowLow"):
            indexed = {str(r["day"]) for r in c.execute("SELECT day FROM tx.marker_status")}
            if changed is not None:
                indexed &= set(map(str, changed))
            remove = (auto & indexed) - hits
            days -= remove
            auto -= remove
        rule["autoDays"] = sorted(auto | (hits - days))
        rule["checked"] = {}
        f["days"] = sorted(days | hits, reverse=True)
    c.execute("DELETE FROM tx.favorite_folders")
    for i, f in enumerate(items):
        c.execute("INSERT INTO tx.favorite_folders VALUES (%s,%s)", (i, Jsonb(f)))


def state(c):
    data = {r["key"]: r["value"] for r in c.execute(
        "SELECT * FROM tx.chart_preferences UNION ALL SELECT * FROM tx.chart_levels")}
    data[FAV] = json.dumps(folders(c), ensure_ascii=False, separators=(",", ":"))
    return dict(data=data, migrated=bool(c.execute("SELECT 1 FROM tx.chart_backup").fetchone()))


def save(body):
    from fastapi import HTTPException
    with connect() as c:
        lock(c)
        current = state(c)
        values = body["data"]
        if body.get("import"):
            if current["migrated"]:
                return current
            c.execute("INSERT INTO tx.chart_backup VALUES (1,%s)", (Jsonb(values),))
        else:
            if not current["migrated"]:
                raise HTTPException(409)
            for k in values:
                if current["data"].get(k) != body["before"].get(k):
                    raise HTTPException(409)
        for k, v in values.items():
            if k == FAV:
                update_folders(c, json.loads(v))
            elif k.startswith("tx-chart-"):
                table = "tx.chart_levels" if k.startswith(LEVEL) else "tx.chart_preferences"
                c.execute(f"DELETE FROM {table} WHERE key=%s", (k,))
                if v is not None:
                    c.execute(f"INSERT INTO {table} VALUES (%s,%s)", (k, v))
        return state(c)


def after_import():
    import logging
    try:
        refresh()
    except Exception:
        logging.getLogger(__name__).exception("TX chart refresh failed")



if __name__ == "__main__":
    print(refresh(True))
