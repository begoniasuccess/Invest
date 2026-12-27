"""Read-only local coverage for the ten chip reports."""
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import hashlib
import json

import chips_reports as c
from common.trading_calendar import TX_CLOSED
from tx_offline import close_limit

TAIPEI = timezone(timedelta(hours=8))
HOURS = ("08:45", "09:45", "10:45", "11:45", "12:45")


def sources(i):
    result = [(c.MAIN, "日盤主圖", c.FIELDS[:4])]
    def add(key, name, *fields):
        result.append((c.MAIN + "#" + key, name, fields))
    if i < 2:
        for key, label in zip(c.OPTIONS, ["全市場", "週三選", "週五選"]):
            add(key, label, "volume" if i else "close")
    elif i == 2:
        add("iv", "隱含波動率", "volume")
        for key, label in zip(c.OPTIONS[1:], ["週三價平和", "週五價平和"]):
            add(key, label, "low")
    elif i in c.SIMPLE:
        for label, key in c.SIMPLE[i].items():
            add(key, label, "open")
        if i == 3:
            add("temperature", "市場熱度", "open")
    elif i == 6:
        for m, label in [("TWSE", "上市"), ("OTC", "上櫃")]:
            for ma in ("2", "60", "above_60_20", "above_60_20_5"):
                add(f"stock_moving_average_stats|ma@{ma}|market@{m}", label+" MA "+ma, "open", "low")
    elif i == 7:
        result[0] = (c.MAIN, "日盤主圖", c.FIELDS)
    return result


def stamp(period, day, slot):
    if period == "1D":
        return int(datetime.combine(day, datetime.min.time(), timezone.utc).timestamp()) * 1000
    return int(datetime.fromisoformat(f"{day}T{slot}+08:00").timestamp()) * 1000


def coverage(source, dates, period, fields=()):
    slots = HOURS if period == "60" else ("",)
    result = []
    for day in dates:
        bad = {}
        for slot in slots:
            key = stamp(period, day, slot)
            if key not in source:
                status = "缺"
            elif source[key] is None:
                status = "衝突"
            elif source[key] == "pending":
                status = "待入庫"
            elif any(f not in source[key] for f in fields):
                status = "缺欄"
            elif any(source[key][f] is None for f in fields):
                status = "原始空值"
            else:
                continue
            bad.setdefault(status, []).append(slot)
        result.append({k: "" if len(v) == len(slots) else " ".join(v) for k,v in bad.items()})
    return result


def uncommitted(known, bars, notices):
    # Only parse unknown files. Keep downloaded-but-unverified rows out of the ready count.
    for path in c.ROOT.glob("*/*.json"):
        name = path.parent.name
        if name not in c.REPORTS or not path.resolve().is_relative_to(c.ROOT.resolve()):
            continue
        try:
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() in known:
                continue
            data = json.loads(raw)
            if data.get("schema") == "invest.colors.v1":
                notices[name].append("色階檔待入庫")
                continue
            batch = list(c.rows(data, name))
            for period, symbol, t, _ in batch:
                bars[period, symbol].setdefault(t, "pending")
            notices[name].append("API 檔待入庫")
        except (ValueError, TypeError, KeyError, OSError, AttributeError):
            notices[name].append("下載檔待核對")


def progress():
    bars, colors, notices = defaultdict(dict), defaultdict(dict), defaultdict(list)
    with c.connect() as conn:
        conn.execute("SET default_transaction_read_only=on")
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            known = {r[0] for r in conn.execute("SELECT digest FROM chip_reports.files")}
            for p,s,t,v in conn.execute("SELECT period,symbol,stamp,val FROM chip_reports.bars"):
                rows = bars[p,s]
                rows[t] = None if t in rows else v
            if conn.execute("SELECT to_regclass('chip_reports.colors')").fetchone()[0]:
                for name,p,t,count in conn.execute("""SELECT report,period,stamp,count(*)
                        FROM chip_reports.colors GROUP BY report,period,stamp"""):
                    colors[name,p][t] = {} if count == 1 else None
                for name,count in conn.execute("""SELECT report,count(*) FROM chip_reports.frames
                        WHERE NOT matched GROUP BY report"""):
                    notices[name].append(f"{count} 組色階待配對")
    uncommitted(known, bars, notices)
    limit = close_limit(datetime.now(TAIPEI))
    start = {p: datetime.fromtimestamp(min(k)/1000, TAIPEI).date()
             for p in ("1D","60") if (k := bars[p,c.MAIN])}
    if not start:
        raise ValueError("尚無主圖")
    with c.psycopg.connect(c.db._get_dsn(), connect_timeout=4,
                            options="-c default_transaction_read_only=on") as conn:
        calendar = [d for d, in conn.execute("""SELECT DISTINCT date FROM fm_taiwan_stock_trading_date
            WHERE date BETWEEN %s AND %s AND date <> ALL(%s::date[]) ORDER BY date""",
                                             (min(start.values()), limit, TX_CLOSED)) if d.weekday()<5]
    if not calendar:
        raise ValueError("尚無交易日曆")
    reports = []
    cache = {}
    for i,name in enumerate(c.REPORTS):
        p = "60" if i == 9 else "1D"
        days = [d for d in calendar if p in start and d >= start[p]]
        api = {}
        for symbol,label,fields in sources(i):
            key = p,symbol,tuple(fields)
            if key not in cache:
                cache[key] = coverage(bars[p,symbol], days, p, fields)
            api[label] = cache[key]
        reports.append(dict(name=name, period=p, dates=days, sources=api,
                            colors=coverage(colors[name,p], days, p), notices=sorted(set(notices[name]))))
    return {"reports": reports, "end": calendar[-1]}
