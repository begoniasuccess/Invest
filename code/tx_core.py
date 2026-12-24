"""Separate four-source TX coverage. Never advance the seven-source cursor."""
from datetime import date
from psycopg.types.json import Jsonb
import tx_offline as tx

KEYS = ("TX1", "bs_indicator_acc", "bs_indicator", "trade_info")


def classify(items, conflicts, stored):
    ready = []
    for key, entry in items.items():
        gaps = entry.get("gaps", {})
        if key in conflicts or not all(k in gaps for k in KEYS):
            state = "review"
        elif any(gaps[k]["count"] for k in KEYS):
            state = "partial"
        elif key in stored:
            state = "stored"
        else:
            state = "ready"
            ready.append(key)
        entry["core"] = state
    return sorted(ready, reverse=True)


def records(windows, sources):
    night = tx.expected_minutes(windows[:1])
    stamps = tx.expected_minutes(windows)
    if len(stamps) != 1140 or len(night) != 840:
        raise ValueError("第一階段交易時段待核對")
    result = {}
    for t in stamps:
        payload = {}
        for key in KEYS:
            row = sources.get((t,key), {})
            fields = tx.KEYS if key == "TX1" else tx.FIELDS[key][2].split()
            if row.get("time") != t or not all(f in row for f in fields):
                raise ValueError("第一階段缺必要欄位")
            payload[key] = row
        result[t] = ("night" if t in night else "day", payload)
    return result


def persist(writer, reader, day, data):
    def read(conn):
        return {t:(session,raw) for t,session,raw in conn.execute(
            "SELECT stamp,session,payload FROM tx.core_1m WHERE trade_date=%s",(day,))}
    with writer.transaction():
        old = read(writer)
        if any(data.get(t) != row for t,row in old.items()):
            raise ValueError("第一階段舊值不符，停止寫入")
        with writer.cursor() as cur:
            with cur.copy("COPY tx.core_1m(trade_date,stamp,session,payload) FROM STDIN") as cp:
                for t,(session,raw) in data.items():
                    if t not in old:
                        cp.write_row((day,t,session,Jsonb(raw)))
        if read(writer) != data:
            raise ValueError("第一階段交易內比對失敗")
    if read(reader) != data:
        raise ValueError("第一階段提交後讀回不符")


def store_days(q, index, limit, connection):
    items = index["items"]
    if not items or not any("gaps" in i for i in items.values()):
        return False
    with tx.batch_connections() as (_, writer), connection() as reader:
        reader.autocommit = True
        writer.execute("""CREATE TABLE IF NOT EXISTS tx.core_1m(
            trade_date date NOT NULL, stamp bigint PRIMARY KEY,
            session text NOT NULL, payload jsonb NOT NULL)""")
        writer.execute("CREATE INDEX IF NOT EXISTS core_day ON tx.core_1m(trade_date)")
        counts = {str(d):n for d,n in reader.execute(
            "SELECT trade_date,count(*) FROM tx.core_1m GROUP BY trade_date")}
        stored = {k for k,n in counts.items() if n == 1140 and items.get(k,{}).get("core") == "stored"}
        ready = classify(items, index["core_conflicts"], stored)
        for key in ready[:limit]:
            day = date.fromisoformat(key)
            windows = tx.sessions(day,date.fromisoformat(items[key]["previous"]))
            report,sources,_ = tx.prepare(windows)
            if report["fingerprint"] != items[key]["fingerprint"]:
                raise ValueError("第一階段快取已變更")
            persist(writer, reader, day, records(windows,sources))
            items[key]["core"] = "stored"
            if counts.get(key) != 1140:
                q.execute("""INSERT INTO events(at,target,status,reason)
                             VALUES(strftime('%s','now'),?,'core_ok','第一階段四組入庫，讀回一致')""",(key,))
    return len(ready)>limit
