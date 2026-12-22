"""Local-only TX minute import. No market network client or login state."""
import hashlib
import json
import math
from datetime import date, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

import psycopg
from psycopg.types.json import Jsonb

from common import db
from tx_quality import FIELDS, audit_day, can_advance, expected_minutes, summarize

ROOT = Path(__file__).resolve().parents[1] / "research/tx_chip_feasibility/cache"
NAMES = ("TX1", *(k for k in FIELDS if k != "atm"))
KEYS = ("open", "high", "low", "close", "volume")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def clean(payload, end):
    if not isinstance(payload, dict) or set(payload) != set(NAMES):
        raise ValueError("請使用 Invest TX 匯出的七組資料")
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
                raise ValueError("同一分鐘數值衝突")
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


def cached(root):
    for folder, key in (("b1211", "sha256"), ("b1209", "supplement_sha256")):
        directory = root / folder
        manifest = directory / "verified.json"
        if not manifest.exists():
            continue
        hashes = json.loads(manifest.read_bytes())[key]
        for name in NAMES:
            if name in hashes:
                data = (directory / (name + ".json")).read_bytes()
                if digest(data) != hashes[name]:
                    raise ValueError("既有快取校驗失敗")
                yield name, json.loads(data)
    for path in (root / "offline").glob("*.json"):
        data = path.read_bytes()
        if digest(data) != path.stem:
            raise ValueError("離線快取校驗失敗")
        yield from json.loads(data).items()


def sessions(day, previous):
    if not (date(2017, 5, 16) <= day <= date(2026, 12, 18) and
            (day - previous).days in (1, 3) and day.weekday() < 5 and
            previous.weekday() < 5):
        raise ValueError("非一般全日交易，請另核對交易時段")
    return [(f"{previous} 15:00", f"{previous + timedelta(days=1)} 05:00"),
            (f"{day} 08:45", f"{day} 13:45")]


def prepare(windows, payload=None, root=ROOT):
    expected = expected_minutes(windows)
    night = expected_minutes(windows[:1])
    sources = {}

    def merge(name, rows):
        for row in rows:
            t = row["time"]
            if t not in expected:
                continue
            key = t, name
            existing = sources.setdefault(key, {})
            if any(existing[k] != row[k] for k in existing.keys() & row.keys()):
                raise ValueError("快取與匯入值衝突，請人工核對")
            existing.update(row)

    for name, rows in cached(root):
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
        for name, (_, column, fields) in FIELDS.items():
            raw = sources.get((t, "iv" if name == "atm" else name), {})
            vals = [raw.get(k) for k in fields.split()]
            row[column] = vals[0] if len(vals) == 1 else vals
        normalized[t] = row
    audit = summarize(expected, bars, sources, normalized)
    complete = {t for t in bars if all((t, k) in sources for k in NAMES)}
    fingerprint = digest(json.dumps([sources[k] for k in sorted(sources)], sort_keys=True).encode())
    if payload is not None and any(payload.values()):
        store(root, payload)
    return dict(night=len(complete & night), day=len(complete-night), audit=audit,
                ready=can_advance(audit), fingerprint=fingerprint), sources, normalized


def write_day(conn, day, previous, windows, sources, rows, audit):
    night = expected_minutes(windows[:1])
    stamps = sorted(expected_minutes(windows))
    if not can_advance(audit) or set(rows) != set(stamps):
        raise ValueError("資料尚未齊全")
    with conn.cursor() as cur:
        with cur.copy("COPY tx.bars(period,trade_date,stamp,session,o,h,l,c,volume) FROM STDIN") as cp:
            for t in stamps:
                cp.write_row(("1m", day, t, "night" if t in night else "day",
                              *(sources[t, "TX1"][k] for k in KEYS)))
        with cur.copy("COPY tx.indicators(period,stamp,direction,attack,orders,money,flow,iv,atm) FROM STDIN") as cp:
            for t in stamps:
                cp.write_row(("1m", t, *(rows[t][col] for _, col, _ in FIELDS.values())))
        with cur.copy("COPY tx.source(period,stamp,series,payload) FROM STDIN") as cp:
            for t in stamps:
                for name in NAMES:
                    cp.write_row(("1m", t, name, Jsonb(sources[t, name])))
        cur.execute("INSERT INTO tx.coverage(period,trade_date,rows_n,quality) VALUES('1m',%s,%s,'aligned')",
                    (day, len(stamps)))
        if audit_day(conn, day, windows) != audit:
            raise ValueError("資料庫與預檢不符")
        cur.execute("UPDATE tx.cursor_state SET before_or_on=%s,updated_at=now(),note='offline verified' "
                    "WHERE period='1m' AND before_or_on=%s", (previous, day))
        if cur.rowcount != 1:
            raise ValueError("續傳位置已變更")
        cur.execute("INSERT INTO tx.batch_log(period,target,status,note) VALUES('1m',%s,'ok','offline verified')",
                    (day,))


def process(day, payload=None, fingerprint=None):
    with psycopg.connect(db._get_dsn(), connect_timeout=4,
                         options="-c default_transaction_read_only=on -c statement_timeout=5000") as calendar:
        days = calendar.execute("SELECT DISTINCT date FROM fm_taiwan_stock_trading_date "
                                "WHERE date<=%s ORDER BY date DESC LIMIT 2", (day,)).fetchall()
    if len(days) != 2 or days[0][0] != day:
        raise ValueError("無法確認交易日")
    previous = days[1][0]
    windows = sessions(day, previous)
    with psycopg.connect(db._get_dsn(), dbname="tx_chips", connect_timeout=4) as conn:
        conn.execute("SET LOCAL lock_timeout='3s'")
        current = conn.execute("SELECT before_or_on FROM tx.cursor_state WHERE period='1m' FOR UPDATE").fetchone()
        if not current or current[0] != day:
            raise ValueError("續傳位置已變更，請更新檢視")
        result, sources, rows = prepare(windows, payload)
        result.update(target=day, previous=previous, committed=False)
        if fingerprint is not None:
            if result["fingerprint"] != fingerprint or payload is not None:
                raise ValueError("快取有變動，請重新檢查")
            write_day(conn, day, previous, windows, sources, rows, result["audit"])
            result["committed"] = True
    return result
