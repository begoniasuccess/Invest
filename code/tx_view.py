"""Loopback viewer and explicit two-stage TX import."""
import json
import hashlib
import sqlite3
from contextlib import closing
from datetime import date
from decimal import Decimal
from pathlib import Path

import psycopg
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from starlette.concurrency import run_in_threadpool
from psycopg.rows import dict_row

from common import db
from tx_offline import process
import tx_worker
import tx_chart_store as store

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)


@app.middleware("http")
async def local_only(request, call_next):
    if request.headers.get("host", "").split(":")[0] not in ("localhost", "127.0.0.1"):
        return JSONResponse({}, status_code=403)
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Security-Policy"] = (
        "default-src 'none'; connect-src 'self'; script-src 'unsafe-inline'; "
        "style-src 'unsafe-inline'; frame-ancestors 'self'; base-uri 'none'"
    )
    return response


@app.exception_handler(psycopg.Error)
async def unavailable(request, exc):
    return JSONResponse({"detail": "無法讀取資料庫"}, status_code=503)


def connect():
    return psycopg.connect(
        db._get_dsn(), dbname="tx_chips", row_factory=dict_row, connect_timeout=4,
        options="-c default_transaction_read_only=on -c statement_timeout=10000",
    )


@app.get("/")
def index():
    return FileResponse(Path(__file__).with_suffix(".html"))


def extension_origin():
    # Chrome computes the unpacked extension ID from its canonical Windows path.
    directory = str(Path(__file__).resolve().parent / "tx_extension")
    digest = hashlib.sha256(directory.encode("utf-16-le")).hexdigest()[:32]
    return "chrome-extension://" + digest.translate(str.maketrans("0123456789abcdef","abcdefghijklmnop"))


def conflict_fields():
    fields = {("TX1", k): ("TX1", "台指期", label) for k, label in
              zip(tx_worker.tx.KEYS, ("開盤", "最高", "最低", "收盤", "成交量"))}
    for key, (name, _, columns) in tx_worker.tx.FIELDS.items():
        for field in columns.split():
            fields["iv" if key == "atm" else key, field] = (key, name, field)
    return fields


def query_conflicts(q, day="", indicator="", page=1):
    fields = conflict_fields()
    options = {key: name for key, name, _ in fields.values()}
    options["raw"] = "其他原始欄位"
    if indicator and indicator not in options:
        raise HTTPException(400, "未知指標")
    calendar = [date.fromisoformat(d) for d in tx_worker.get(q, "inventory", {}).get("days", [])]
    following = dict(zip(calendar, calendar[1:]))
    stamps = {}
    for stamp, in q.execute("SELECT DISTINCT stamp FROM quarantine"):
        trade = tx_worker.conflict_day(stamp, following)
        stamps[stamp] = str(trade) if trade else "unknown"
    days = sorted(set(stamps.values()) - {"unknown"}, reverse=True)
    if "unknown" in stamps.values():
        days.append("unknown")
    if day and day not in days:
        raise HTTPException(400, "該日期無隔離紀錄")
    day = day or (days[0] if days else "")
    targets = [t for t, d in stamps.items() if d == day]
    changes = []
    if targets:
        for seq, sha, series, t, reason, old, new, at in q.execute(
                """SELECT rowid,sha,series,stamp,reason,existing,incoming,at FROM quarantine
                   WHERE stamp BETWEEN ? AND ? ORDER BY stamp,at,rowid""", (min(targets), max(targets))):
            if stamps[t] != day:
                continue
            versions = [new]
            if reason == "檔內衝突":
                versions.extend(r[0] for r in q.execute(
                    "SELECT payload FROM conflict_extra WHERE sha=? AND series=? AND stamp=? ORDER BY pos",
                    (sha, series, t)))
            original = json.loads(old, parse_float=Decimal)
            for version, value in enumerate(versions, 1):
                later = json.loads(value, parse_float=Decimal)
                for col in tx_worker.tx.KEYS:
                    a, b = original.get(col, "缺欄"), later.get(col, "缺欄")
                    if a == b:
                        continue
                    key, name, label = fields.get((series, col), ("raw", series, col))
                    if indicator and indicator != key:
                        continue
                    numeric = all(isinstance(n, (int, Decimal)) for n in (a, b))
                    changes.append(dict(id=seq, version=version, stamp=t, at=at, name=name,
                                        field=label, reason=reason, source=series,
                                        original="Null" if a is None else str(a),
                                        later="Null" if b is None else str(b),
                                        delta=str(Decimal(b)-Decimal(a)) if numeric else None))
    pages = max(1, (len(changes)+49)//50)
    page = min(page, pages)
    return dict(days=days, day=day, indicators=options, page=page, pages=pages,
                total=len(changes), rows=changes[(page-1)*50:page*50])


@app.get("/conflicts")
def conflicts(day: str = "", indicator: str = "", page: int = Query(1, ge=1)):
    if not tx_worker.QUEUE.exists():
        raise HTTPException(503, "尚未建立本機紀錄")
    with closing(sqlite3.connect(tx_worker.QUEUE.as_uri()+"?mode=ro", uri=True, timeout=2)) as q:
        q.execute("BEGIN")
        return query_conflicts(q, day, indicator, page)


@app.get("/capture-plan")
@app.get("/repair-gaps")
def repair_gaps(request: Request):
    origin = extension_origin()
    if request.client is None or request.client.host not in ("127.0.0.1", "::1") or request.headers.get("origin") != origin:
        raise HTTPException(status_code=403)
    with closing(sqlite3.connect(tx_worker.QUEUE.as_uri()+"?mode=ro", uri=True, timeout=2)) as queue:
        if request.url.path.endswith("/capture-plan"):
            plan = tx_worker.get(queue, "capture_plan")
            if not plan:
                raise HTTPException(503)
            return JSONResponse(plan, headers={"Access-Control-Allow-Origin": origin, "Vary": "Origin"})
        inventory = tx_worker.get(queue, "inventory", {})
    missing = {k: [] for k in tx_worker.tx.ACTIVE}
    for item in inventory.get("items", {}).values():
        if item.get("state") == "partial":
            for key, group in item["gaps"].items():
                missing[key].extend(group["ranges"])
    return JSONResponse(missing, headers={"Access-Control-Allow-Origin": origin, "Vary": "Origin"})


@app.get("/progress")
def progress():
    calendar = None
    try:
        with tx_worker.connection(calendar=True) as cal:
            calendar = cal.execute("""
                SELECT checked_at, review, problem,
                    (SELECT removed FROM raw_finmind.calendar_sync_log WHERE cardinality(removed)>0
                     ORDER BY id DESC LIMIT 1)
                FROM raw_finmind.calendar_sync_log ORDER BY id DESC LIMIT 1""").fetchone()
    except psycopg.Error:
        pass  # Older installations may not have run their first calendar sync yet.
    with connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return {
            "worker": tx_worker.status(),
            "calendar_sync": calendar,
            "progress": c.execute("SELECT * FROM tx.progress ORDER BY period DESC").fetchall(),
            "dates": c.execute("""
                SELECT trade_date, rows_n, quality, loaded_at,
                       to_jsonb(c)->'minute_audit' AS audit
                FROM tx.coverage c WHERE period='1m' ORDER BY trade_date DESC
            """).fetchall(),
            "runs": c.execute("""
                SELECT period, target, started_at, status FROM tx.batch_log
                ORDER BY started_at DESC, id DESC LIMIT 8
            """).fetchall(),
        }


def check_local(request):
    host = request.headers.get("host", "")
    if (request.client is None or request.client.host not in ("127.0.0.1", "::1")
            or request.headers.get("origin") != "http://" + host
            or request.headers.get("x-invest-tx") != "1"
            or request.headers.get("content-type") != "application/json"):
        raise HTTPException(403, "僅允許本機 Dashboard")


@app.post("/worker")
async def worker(request: Request):
    check_local(request)
    result = await run_in_threadpool(tx_worker.run, force=True)
    if result != "busy":
        await run_in_threadpool(store.after_import)
    return {"status": result}


def guarded_process(day, **data):
    with tx_worker.exclusive() as locked:
        if not locked:
            raise ValueError("離線匯入進行中")
        if data.get("fingerprint") is not None:
            report = process(day)
            with closing(tx_worker.open_queue()) as q:
                if str(day) in tx_worker.conflict_days(q, [report["previous"], day]):
                    raise ValueError("交易日仍有待核對衝突")
        return process(day, **data)


@app.post("/offline")
async def offline(request: Request, day: date):
    check_local(request)
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > 32 * 1024 * 1024:
            raise HTTPException(413, "檔案超過 32 MB")
    try:
        data = json.loads(body)
        if not isinstance(data, dict) or set(data) not in (set(), {"payload"}, {"fingerprint"}):
            raise ValueError()
        result = await run_in_threadpool(guarded_process, day, **data)
        if "fingerprint" in data:
            await run_in_threadpool(store.after_import)
        return result
    except (json.JSONDecodeError, UnicodeError, RecursionError, TypeError, OverflowError):
        raise HTTPException(400, "JSON 格式錯誤") from None
    except ValueError as exc:
        raise HTTPException(409, str(exc) or "匯入格式錯誤") from None


@app.get("/experiments")
def experiments():
    from tx_3m_track import dashboard
    return dashboard()


def chart_inventory():
    if not tx_worker.QUEUE.exists():
        return {}
    with closing(sqlite3.connect(tx_worker.QUEUE.as_uri()+"?mode=ro", uri=True)) as q:
        return tx_worker.get(q, "inventory", {})


@app.get("/chart-days")
def chart_days():
    with connect() as c:
        rows = c.execute("""SELECT trade_date, rows_n, to_jsonb(c)->'minute_audit' AS audit
            FROM tx.coverage c WHERE period='1m'""").fetchall()
        if c.execute("SELECT to_regclass('tx.core_1m') AS t").fetchone()["t"]:
            full = {r["trade_date"] for r in rows}
            rows.extend(dict(trade_date=r["trade_date"], rows_n=1140, core=True)
                        for r in c.execute("""SELECT trade_date FROM tx.core_1m
                            GROUP BY trade_date HAVING count(*)=1140""") if r["trade_date"] not in full)
    grades = chart_inventory().get("grades", {})
    for row in rows:
        row["grade"] = grades.get(str(row["trade_date"]), {}).get("level")
    return sorted(rows, key=lambda r: r["trade_date"], reverse=True)


@app.get("/marker-versions")
def marker_versions():
    # PostgreSQL changes xmin on row replacement, including same-count corrections.
    # Include both sides of the minute join without transferring indicator payloads.
    with connect() as c:
        rows = c.execute("""
            SELECT b.trade_date, md5(string_agg(
                b.stamp::text || ':' || b.xmin::text || ':' || coalesce(i.xmin::text, '-'),
                ',' ORDER BY b.stamp)) AS version
            FROM tx.bars b LEFT JOIN tx.indicators i USING(period,stamp)
            WHERE b.period='1m' GROUP BY b.trade_date
        """).fetchall()
        versions = {str(r["trade_date"]): 'full-' + r["version"] for r in rows}
        if c.execute("SELECT to_regclass('tx.core_1m') AS t").fetchone()["t"]:
            for r in c.execute("""
                SELECT trade_date, md5(string_agg(stamp::text || ':' || xmin::text,
                    ',' ORDER BY stamp)) AS version
                FROM tx.core_1m GROUP BY trade_date HAVING count(*)=1140
            """):
                versions['core-' + str(r["trade_date"])] = 'core-' + r["version"]
    return versions


@app.get("/marker-seed")
def marker_seed():
    path = tx_worker.QUEUE.parent / "marker-seed-v1.json"
    return FileResponse(path, media_type="application/json") if path.is_file() else {}


@app.get("/minute")
def minute(day: date, core: bool = False):
    with connect() as c:
        return minute_rows(c, day, core)


def minute_rows(c, day, core):
    # A worker process costs more than a single indexed session on Windows.
    c.execute("SET LOCAL max_parallel_workers_per_gather=0")
    if core:
        rows = c.execute("SELECT stamp, session, payload FROM tx.core_1m "
                         "WHERE trade_date=%s ORDER BY stamp", (day,)).fetchall()
        if len(rows) != 1140:
            raise HTTPException(409, "第一階段筆數待核對")
        for row in rows:
            raw = row.pop("payload")
            row.update(zip(("o","h","l","c","volume"),
                           (raw["TX1"][k] for k in tx_worker.tx.KEYS)))
            for key in tx_worker.tx_core.KEYS[1:]:
                _, name, fields = tx_worker.tx.FIELDS[key]
                row[name] = [raw[key][k] for k in fields.split()]
        return rows
    rows = c.execute("""
        SELECT stamp, session, o,h,l,c,volume,direction,attack,orders,flow
        FROM tx.bars LEFT JOIN tx.indicators USING(period,stamp)
        WHERE period='1m' AND trade_date=%s ORDER BY stamp
    """, (day,)).fetchall()
    if not rows:
        raise HTTPException(404, "無分鐘資料")
    return rows


def reference_prices(c, day, core):
    # Only day-session OHLC is needed for yesterday's close and early ATR.
    if core:
        return c.execute("""
            SELECT stamp, session, payload->'TX1'->'open' AS o,
                   payload->'TX1'->'high' AS h, payload->'TX1'->'low' AS l,
                   payload->'TX1'->'close' AS c
            FROM tx.core_1m WHERE trade_date=%s AND session='day' ORDER BY stamp
        """, (day,)).fetchall()
    return c.execute("""
        SELECT stamp, session, o,h,l,c FROM tx.bars
        WHERE period='1m' AND trade_date=%s AND session='day' ORDER BY stamp
    """, (day,)).fetchall()


@app.get("/chart-session")
def chart_session(day: date, core: bool = False, ref: date | None = None, ref_core: bool = False):
    with connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        rows = minute_rows(c, day, core)
        previous = reference_prices(c, ref, ref_core) if ref and ref < day else []
    # Numeric quotes are JSON numbers. Avoid another recursive walk of every tick.
    payload = json.dumps(dict(rows=rows, previous=previous), default=float,
                         allow_nan=False, separators=(",", ":"))
    return Response(payload, media_type="application/json")


@app.get("/daily")
def daily(year: int = Query(0, ge=0, le=2100)):
    from datetime import datetime
    from tx_daily import assess
    cutoff = tx_worker.tx.close_limit(datetime.now(tx_worker.TAIPEI))
    with connect() as c:
        if not c.execute("SELECT to_regclass('tx.daily_history') AS t").fetchone()["t"]:
            return dict(years=[], rows=[])
        spans = c.execute('''SELECT series,min(trade_date) lo,max(trade_date) hi,
            count(distinct trade_date) n FROM tx.daily_history WHERE series <> 'iv' GROUP BY series''').fetchall()
        if not spans:
            return dict(years=[], rows=[])
        years = list(range(cutoff.year, 2009, -1))
        if not year:
            year = max(r["hi"] for r in spans).year
        if year not in years:
            raise HTTPException(400,"日線年度超出範圍")
        lo,hi = date(year,1,1),min(cutoff,date(year,12,31))
        legacy = {r["trade_date"]:r for r in c.execute('''SELECT * FROM tx.bars
            JOIN tx.indicators USING(period,stamp) WHERE period='1d' AND trade_date BETWEEN %s AND %s''',
            (lo,hi))}
        groups, variants = {}, {}
        for r in c.execute('''SELECT trade_date,series,payload,received_at FROM tx.daily_history
                WHERE series <> 'iv' AND trade_date BETWEEN %s AND %s ORDER BY trade_date,received_at,version''',(lo,hi)):
            d,k = r["trade_date"],r["series"]
            item=groups.setdefault(d,{})
            if k in item:
                variants.setdefault(d,set()).add(k)
            item.setdefault(k,r["payload"])
    with tx_worker.connection(calendar=True) as cal:
        calendar={r[0] for r in cal.execute('''SELECT DISTINCT date FROM fm_taiwan_stock_trading_date
            WHERE date BETWEEN %s AND %s AND date <> ALL(%s::date[])''',(lo,hi,tx_worker.tx.TX_CLOSED))}
    rows=[]
    for d in sorted(calendar|groups.keys(),reverse=True):
        raw=groups.get(d,{})
        rows.append(dict(day=d,**assess(raw,legacy.get(d),variants.get(d,()),d in calendar)))
    return dict(years=years,year=year,spans=spans,rows=rows)


@app.get("/chart-state")
def chart_state():
    with connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return store.state(c)


@app.post("/chart-state")
async def chart_save(request: Request):
    check_local(request)
    return await run_in_threadpool(store.save, await request.json())


@app.post("/chart-search")
async def chart_search(request: Request):
    check_local(request)
    rule = await request.json()

    def search():
        with connect() as c:
            return sorted(store.search(c, rule))

    return await run_in_threadpool(search)
