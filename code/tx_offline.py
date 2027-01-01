"""Local-only TX minute import. No market network client or login state."""
import hashlib
import json
import math
import sqlite3
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

import psycopg
from psycopg.types.json import Jsonb

from common import db
from common.trading_calendar import TX_CLOSED
from tx_quality import TAIPEI, FIELDS, MINUTE_FIELDS, audit_day, can_advance, expected_minutes, summarize

ROOT = Path(__file__).resolve().parents[1] / "research/tx_chip_feasibility/cache"
ACTIVE = ("TX1", *MINUTE_FIELDS)
NAMES = ("TX1", *(k for k in FIELDS if k != "atm"))
KEYS = ("open", "high", "low", "close", "volume")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def clean(payload, end, *, conflicts=None):
    if isinstance(payload, dict) and "opmf_acc" in payload:
        payload = {k:v for k,v in payload.items() if k != "opmf_acc"}
    if not isinstance(payload, dict) or set(payload) not in (set(NAMES), set(ACTIVE)):
        raise ValueError("請使用 Invest TX 匯出的五組資料")
    result = {}
    for name, rows in payload.items():
        if not isinstance(rows, list) or len(rows) > 30000:
            raise ValueError("來源格式或筆數錯誤")
        bucket = {}
        for row in rows:
            if not isinstance(row, dict) or set(row).difference(("time", *KEYS)):
                raise ValueError("包含未允許的欄位")
            t = row.get("time")
            if type(t) is not int or t % 60000 or t < 1262304000000:
                raise ValueError("分鐘時間錯誤")
            if t > end:
                continue
            for k in KEYS:
                n = row.get(k)
                if n is not None and (type(n) not in (int, float) or abs(n) > 1e15 or not math.isfinite(n)):
                    raise ValueError("數值欄位錯誤")
            if t in bucket and bucket[t] != row:
                if conflicts is None:
                    raise ValueError("同一分鐘數值衝突")
                if (name,t) not in conflicts:
                    conflicts[name,t] = (bucket[t],row,"檔內衝突",[])
                else:
                    conflicts[name,t][3].append(row)
                continue
            bucket[t] = row
        result[name] = list(bucket.values())
    return result


def store(root, payload):
    data = json.dumps(payload, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    directory = root / "offline"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (digest(data) + ".json")
    if not path.exists():
        with NamedTemporaryFile(dir=directory, delete=False) as tmp:
            tmp.write(data)
        Path(tmp.name).replace(path)
    if digest(path.read_bytes()) != path.stem:
        raise ValueError("快取寫入驗證失敗")


def cache_files(root):
    # Include the original pilot exports, pinned locally on first indexing.
    if root == ROOT:
        for name in NAMES:
            path = root.parent / (name + ".json")
            if path.exists():
                yield path, name, None
    for folder, key in (("b1211", "sha256"), ("b1209", "supplement_sha256")):
        directory = root / folder
        manifest = directory / "verified.json"
        if not manifest.exists():
            continue
        hashes = json.loads(manifest.read_bytes())[key]
        for name in NAMES:
            if name in hashes:
                yield directory / (name + ".json"), name, hashes[name]
    for path in (root / "offline").glob("*.json"):
        yield path, None, path.stem


def cached(root, expected=None):
    """Index file ranges incrementally. Recheck the bytes of every selected file."""
    root.mkdir(parents=True, exist_ok=True)
    bounds = (min(expected), max(expected)) if expected else None
    index = sqlite3.connect(root / "ranges.sqlite3", timeout=10)
    try:
        index.execute("""CREATE TABLE IF NOT EXISTS files(
            path TEXT PRIMARY KEY, signature TEXT, sha TEXT, lo INTEGER, hi INTEGER)""")
        for path, name, wanted in cache_files(root):
            stat = path.stat()
            signature = f"{stat.st_size}:{stat.st_mtime_ns}"
            key = str(path.relative_to(root.parent))
            entry = index.execute("SELECT signature,sha,lo,hi FROM files WHERE path=?", (key,)).fetchone()
            if entry:
                wanted = wanted or entry[1]
                if bounds and entry[:2] == (signature, wanted) and (
                        entry[3] < bounds[0] or entry[2] > bounds[1]):
                    continue
            data = path.read_bytes()
            sha = digest(data)
            if wanted and wanted != sha:
                raise ValueError("快取校驗失敗")
            parsed = json.loads(data)
            groups = {name: parsed} if name else parsed
            if not entry or entry[:2] != (signature, sha):
                times = [r["time"] for rows in groups.values() for r in rows]
                with index:
                    index.execute("INSERT OR REPLACE INTO files VALUES(?,?,?,?,?)",
                                  (key, signature, sha, min(times, default=0), max(times, default=0)))
            yield from groups.items()
    finally:
        index.close()


def close_limit(now):
    local = now.astimezone(TAIPEI)
    return local.date() - timedelta(days=int((local.hour, local.minute) < (13, 45)))


def sessions(day, previous):
    if not (date(2017, 5, 16) <= day and
            day.weekday() < 5 and day not in TX_CLOSED):
        raise ValueError("休市或非一般全日交易，請核對交易時段")
    prior = day - timedelta(days=1)
    while prior.weekday() >= 5 or prior in TX_CLOSED:
        prior -= timedelta(days=1)
    if previous != prior:
        raise ValueError("交易日曆不一致，請核對休市公告及前一交易日")
    return [(f"{previous} 15:00", f"{previous + timedelta(days=1)} 05:00"),
            (f"{day} 08:45", f"{day} 13:45")]


def prepare(windows, payload=None, root=ROOT):
    expected = expected_minutes(windows)
    night = expected_minutes(windows[:1])
    sources = {}

    def merge(name, rows):
        if name not in ACTIVE:
            return
        for row in rows:
            t = row["time"]
            if t not in expected:
                continue
            key = t, name
            existing = sources.setdefault(key, {})
            if any(existing[k] != row[k] for k in existing.keys() & row.keys()):
                raise ValueError("快取與匯入值衝突，請人工核對")
            existing.update(row)

    for name, rows in cached(root, expected):
        merge(name, rows)
    if payload is not None:
        payload = clean(payload, max(expected))
        for key, rows in payload.items():
            merge(key, rows)
    bars = {t for t in expected if (t, "TX1") in sources}
    normalized = {}
    for t in bars:
        o, h, l, c, v = [sources[t, "TX1"].get(k) for k in KEYS]
        if None in (o, h, l, c, v) or not l <= min(o, c) <= max(o, c) <= h or v < 0:
            raise ValueError("K 線欄位缺漏或高低價異常")
        row = {}
        for name, (_, column, fields) in MINUTE_FIELDS.items():
            raw = sources.get((t, name), {})
            vals = [raw.get(k) for k in fields.split()]
            row[column] = vals[0] if len(vals) == 1 else vals
        normalized[t] = row
    audit = summarize(expected, bars, sources, normalized)
    complete = {t for t in bars if all((t, k) in sources for k in ACTIVE)}
    fingerprint = digest(json.dumps([sources[k] for k in sorted(sources)], sort_keys=True).encode())
    if payload is not None and any(payload.values()):
        store(root, payload)
    required = {n: set() for n in ACTIVE}
    required["TX1"].update(KEYS)
    for key, (_, _, cols) in MINUTE_FIELDS.items():
        required[key].update(cols.split())
    missing = {n: sorted(t for t in expected if not required[n] <= sources.get((t, n), {}).keys())
               for n in ACTIVE}
    gaps = {}
    for name, times in missing.items():
        ranges = []
        for t in times:
            if not ranges or t != ranges[-1][1] + 60000:
                ranges.append([t, t])
            else:
                ranges[-1][1] = t
        gaps[name] = dict(count=len(times), ranges=ranges)
    return dict(night=len(complete & night), day=len(complete-night), audit=audit, gaps=gaps,
                ready=can_advance(audit), fingerprint=fingerprint), sources, normalized


def write_day(conn, day, previous, windows, sources, rows, audit, *, repair=False, ahead=False):
    night = expected_minutes(windows[:1])
    stamps = sorted(expected_minutes(windows))
    if not can_advance(audit) or set(rows) != set(stamps):
        raise ValueError("資料尚未齊全")
    with conn.cursor() as cur:
        if ahead:
            cur.execute("SELECT before_or_on FROM tx.cursor_state WHERE period='1m' FOR UPDATE")
            if repair or day == cur.fetchone()[0]:
                raise ValueError("獨立入庫不可越過續傳缺口")
        existing_bars, existing_rows, existing_sources = set(), set(), set()
        if repair:
            cur.execute("SELECT before_or_on FROM tx.cursor_state WHERE period='1m' FOR UPDATE")
            if day <= cur.fetchone()[0]:
                raise ValueError("歷史修復日期超出已回補範圍")
            cur.execute("SELECT stamp FROM tx.bars WHERE period='1m' AND trade_date=%s", (day,))
            existing_bars = {v[0] for v in cur}
            cur.execute("SELECT stamp FROM tx.indicators WHERE period='1m' AND stamp=ANY(%s)", (stamps,))
            existing_rows = {v[0] for v in cur}
            cur.execute("SELECT stamp,series FROM tx.source WHERE period='1m' AND stamp=ANY(%s)", (stamps,))
            existing_sources = set(cur)
        with cur.copy("COPY tx.bars(period,trade_date,stamp,session,o,h,l,c,volume) FROM STDIN") as cp:
            for t in stamps:
                if t in existing_bars:
                    continue
                cp.write_row(("1m", day, t, "night" if t in night else "day",
                              *(sources[t, "TX1"][k] for k in KEYS)))
        with cur.copy("COPY tx.indicators(period,stamp,direction,attack,orders,flow) FROM STDIN") as cp:
            for t in stamps:
                if t in existing_rows:
                    continue
                cp.write_row(("1m", t, *(rows[t][col] for _, col, _ in MINUTE_FIELDS.values())))
        with cur.copy("COPY tx.source(period,stamp,series,payload) FROM STDIN") as cp:
            for t in stamps:
                for name in ACTIVE:
                    if (t, name) in existing_sources:
                        continue
                    cp.write_row(("1m", t, name, Jsonb(sources[t, name])))
        cur.execute("INSERT INTO tx.coverage(period,trade_date,rows_n,quality) VALUES('1m',%s,%s,'aligned') "
                    "ON CONFLICT(period,trade_date) DO UPDATE SET rows_n=excluded.rows_n",
                    (day, len(stamps)))
        if audit_day(conn, day, windows) != audit or not verify_day(conn, day, windows, sources, rows):
            raise ValueError("資料庫與預檢不符")
        if not repair and not ahead:
            cur.execute("UPDATE tx.cursor_state SET before_or_on=%s,updated_at=now(),note='offline verified' "
                        "WHERE period='1m' AND before_or_on=%s", (previous, day))
            if cur.rowcount != 1:
                raise ValueError("續傳位置已變更")
        cur.execute("INSERT INTO tx.batch_log(period,target,status,note) VALUES('1m',%s,'ok',%s)",
                    (day, "offline repaired" if repair else "offline cached" if ahead else "offline verified"))


def commit_cached(conn, day, previous, windows, sources, rows, audit, ahead):
    existing = conn.execute("SELECT rows_n,minute_audit FROM tx.coverage "
                            "WHERE period='1m' AND trade_date=%s", (day,)).fetchone()
    if existing is None:
        write_day(conn, day, previous, windows, sources, rows, audit, ahead=ahead)
        return
    if (not can_advance(audit) or existing != (1140, audit)
            or not verify_day(conn, day, windows, sources, rows)):
        raise ValueError("已入庫日期與快取不一致，保留續傳位置")
    if not ahead:
        changed = conn.execute("UPDATE tx.cursor_state SET before_or_on=%s,updated_at=now(),note='verified skip' "
                               "WHERE period='1m' AND before_or_on=%s", (previous, day))
        if changed.rowcount != 1:
            raise ValueError("續傳位置已變更")


def verify_day(conn, day, windows, sources, rows):
    """Compare all columns and five raw series, also usable after a restart."""
    night = expected_minutes(windows[:1])
    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        cur.execute("""SELECT b.stamp, b.session, b.o,b.h,b.l,b.c,b.volume,to_jsonb(i)
                       FROM tx.bars b JOIN tx.indicators i USING(period,stamp)
                       WHERE b.period='1m' AND b.trade_date=%s""", (day,))
        seen = set()
        for t, session, *values in cur:
            actual = values.pop()
            if (t not in rows or t in seen or session != ("night" if t in night else "day")
                    or values != [sources[t, "TX1"][k] for k in KEYS]
                    or any(actual.get(k) != v for k, v in rows[t].items())):
                return False
            seen.add(t)
        if seen != expected_minutes(windows):
            return False
        cur.execute("""SELECT stamp,series,payload FROM tx.source
                       WHERE period='1m' AND stamp=ANY(%s)""", (sorted(seen),))
        return {(t, name): raw for t, name, raw in cur if name != "iv"} == sources


@contextmanager
def batch_connections():
    # Autocommit outside explicit, per-day transactions. No locks between days.
    with psycopg.connect(db._get_dsn(), connect_timeout=4, autocommit=True,
                         options="-c default_transaction_read_only=on -c statement_timeout=5000") as cal, \
            psycopg.connect(db._get_dsn(), dbname="tx_chips", connect_timeout=4, autocommit=True) as writer:
        yield cal, writer


def process(day, payload=None, fingerprint=None, *, ahead=False, batch=None):
    with (nullcontext(batch) if batch else batch_connections()) as (calendar, writer):
        days = calendar.execute("SELECT DISTINCT date FROM fm_taiwan_stock_trading_date "
                                "WHERE date<=%s AND date <> ALL(%s::date[]) ORDER BY date DESC LIMIT 2",
                                (day, TX_CLOSED)).fetchall()
        with writer.transaction():
            return process_day(writer, days, day, payload, fingerprint, ahead)


def process_day(conn, days, day, payload, fingerprint, ahead):
    if day > close_limit(datetime.now(TAIPEI)):
        raise ValueError("交易日尚未收盤")
    if len(days) != 2 or days[0][0] != day:
        raise ValueError("無法確認交易日")
    previous = days[1][0]
    windows = sessions(day, previous)
    conn.execute("SET LOCAL lock_timeout='3s'")
    current = conn.execute("SELECT before_or_on FROM tx.cursor_state WHERE period='1m' FOR UPDATE").fetchone()
    if not current or (day == current[0] if ahead else current[0] != day):
        raise ValueError("續傳位置已變更，請更新檢視")
    result, sources, rows = prepare(windows, payload)
    result.update(target=day, previous=previous, committed=False)
    if fingerprint is not None:
        if result["fingerprint"] != fingerprint or payload is not None:
            raise ValueError("快取有變動，請重新檢查")
        commit_cached(conn, day, previous, windows, sources, rows, result["audit"], ahead)
        result["committed"] = True
    return result
