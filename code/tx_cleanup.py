"""Compact verified rows in delivery copies, never recovery cache files."""
import json
import os
import tempfile
from datetime import datetime
from tx_quality import TAIPEI
import stat
from contextlib import ExitStack

import tx_inbox
import tx_offline as tx

DAY = 86400


def partition(conn, payload, cutoff, core_days=()):
    # Check the entire export, including dates outside the original import cursor.
    rows = tx.clean(payload, 2**63 - 1)
    expected = {}
    outside = {k: [] for k in rows}
    for name, group in rows.items():
        if len(group) != len(payload[name]):
            raise ValueError("重複時間，保留原檔")
        for row in group:
            if row["time"] > cutoff:
                outside[name].append(row)
                continue
            expected.setdefault(row["time"], {})[name] = row
    times = sorted(expected)
    removed = 0
    for i in range(0, len(times), 1500):
        stamps = times[i:i+1500]
        # Filter each indexed relation before fetching the much larger JSON payloads.
        eligible = conn.execute("""
            SELECT b.stamp FROM tx.bars b
            JOIN tx.coverage c ON c.period=b.period AND c.trade_date=b.trade_date
            WHERE b.period='1m' AND b.stamp=ANY(%s) AND c.rows_n=1140
              AND c.minute_audit->'missing'->>'minutes'='0'
              AND c.minute_audit->'source'->>'minutes'='0'
              AND c.minute_audit->'check'->>'minutes'='0'
            INTERSECT SELECT stamp FROM tx.indicators WHERE period='1m' AND stamp=ANY(%s)
        """, (stamps, stamps))
        if core_days:
            for t, raw in conn.execute("""SELECT stamp,payload FROM tx.core_1m
                    WHERE stamp=ANY(%s) AND trade_date=ANY(%s::date[])""", (stamps, core_days)):
                for name, row in raw.items():
                    if name in expected[t] and expected[t][name] == row:
                        del expected[t][name]
                        removed += 1
        stamps = [r[0] for r in eligible]
        if not stamps:
            continue
        for t, name, raw in conn.execute("""
            SELECT stamp,series,payload FROM tx.source WHERE period='1m' AND stamp=ANY(%s)
        """, (stamps,)):
            if name in expected[t] and raw == expected[t][name]:
                del expected[t][name]
                removed += 1
    keep = {k: [] for k in rows}
    for group in expected.values():
        for name, row in group.items():
            keep[name].append(row)
    return keep, outside, removed


def verified(conn, payload):
    keep, _, removed = partition(conn, payload, 2**63-1)
    return bool(removed and not any(keep.values()))


def publish(path, payload, unchanged):
    data = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(data)
        tmp.flush()
        os.fsync(tmp.fileno())
    from pathlib import Path
    staged = Path(tmp.name)
    try:
        if staged.read_bytes() != data or json.loads(data) != payload or not unchanged():
            raise ValueError("檔案核對失敗")
        staged.replace(path)
    finally:
        staged.unlink(missing_ok=True)


def compact(conn, path, sig, limit, cutoff, core_days=()):
    data = path.read_bytes()
    keep, outside, removed = partition(conn, json.loads(data), cutoff, core_days)
    def unchanged():
        return (path.parent.resolve() == path.parent.absolute()
                and matches(path, sig, limit) and path.read_bytes() == data)
    if any(outside.values()):
        folder = path.parent / "outside"
        folder.mkdir(exist_ok=True)
        if folder.resolve() != folder.absolute():
            raise ValueError("封存路徑不可為連結")
        archive = folder / (tx.digest(data) + ".json")
        if not archive.exists():
            publish(archive, outside, lambda: not archive.exists() and unchanged())
        if archive.resolve() != archive.absolute() or json.loads(archive.read_bytes()) != outside:
            raise ValueError("封存核對失敗")
    elif not removed:
        return "partial", sig, 0
    if not any(keep.values()):
        if not unchanged():
            raise ValueError("原檔已變更")
        path.unlink()
        return "removed", sig, len(data)
    publish(path, keep, unchanged)
    info = path.stat()
    return "partial", f"{info.st_size}:{info.st_mtime_ns}:{info.st_ctime_ns}", len(data)-info.st_size


def matches(path, signature, limit):
    info = path.lstat()
    return (stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size <= limit
            and not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            and signature == f"{info.st_size}:{info.st_mtime_ns}:{info.st_ctime_ns}")


def prune(q, connect, now, limit, *, end=None, revisit=True):
    cutoff = int(datetime.combine(end, datetime.min.time(), TAIPEI).replace(hour=13, minute=44).timestamp()*1000) if end else 2**63-1
    folder = tx_inbox.FOLDER
    if not folder.is_dir() or folder.resolve() != folder.absolute():
        return False
    q.execute("""CREATE TABLE IF NOT EXISTS cleanup(
        name TEXT PRIMARY KEY, signature TEXT, checked INTEGER, result TEXT, bytes INTEGER)""")
    last_import = (q.execute("SELECT max(at) FROM events WHERE status IN ('ok','core_ok')").fetchone()[0] or 0) if revisit else 0
    eligible = {name: sig for name, sig in q.execute("""
        SELECT d.name,d.signature FROM deliveries d LEFT JOIN cleanup c
        ON d.name=c.name AND d.signature=c.signature
        WHERE d.status IN ('cached','duplicate','outside','isolated')
          AND (c.checked IS NULL OR c.result='retained' OR (c.result='partial' AND c.checked<?)
               OR (c.result='error' AND c.checked<=?))
        ORDER BY c.checked NULLS FIRST,d.at,d.name""", (last_import, now-DAY))}
    if not eligible:
        return False
    inventory = q.execute("SELECT v FROM state WHERE k='inventory'").fetchone()
    core_days = [day for day, item in json.loads(inventory[0])["items"].items()
                 if item.get("core") == "stored"] if inventory else []
    present = {p.name for p in folder.glob('invest-tx-1m-*.json')}
    budget = 32*1024*1024
    count = 0
    with ExitStack() as stack:
        conn = None
        for name, sig in eligible.items():
            if name not in present or not tx_inbox.NAME.fullmatch(name):
                continue
            path = folder / name
            try:
                if not matches(path, sig, limit):
                    continue
                size = path.stat().st_size
                if count >= 6 or size > budget:
                    return True
                count += 1
                budget -= size
                result = "retained"
                if conn is None:
                    conn = stack.enter_context(connect())
                    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                result, new_sig, size = compact(conn, path, sig, limit, cutoff, core_days)
                if sig != new_sig:
                    q.execute("UPDATE deliveries SET signature=? WHERE name=? AND signature=?",
                              (new_sig, name, sig))
                    sig = new_sig
            except FileNotFoundError:
                continue
            except (ValueError, TypeError, OverflowError, RecursionError, OSError):
                result = "error"
                size = 0
            q.execute("INSERT OR REPLACE INTO cleanup VALUES(?,?,?,?,?)", (name, sig, now, result, size))
    return False
