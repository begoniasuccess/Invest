"""Prune only fully replicated delivery copies, never recovery cache files."""
import json
import stat
from contextlib import ExitStack

import tx_inbox
import tx_offline as tx

DAY = 86400


def verified(conn, payload):
    # Check the entire export, including dates outside the original import cursor.
    rows = tx.clean(payload, 2**63 - 1)
    expected = {}
    for name, group in rows.items():
        for row in group:
            expected.setdefault(row["time"], {})[name] = row
    times = sorted(expected)
    if not times:
        return False
    for i in range(0, len(times), 1500):
        stamps = times[i:i+1500]
        remaining = sum(len(expected[t]) for t in stamps)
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
        if {r[0] for r in eligible} != set(stamps):
            return False
        for t, name, raw in conn.execute("""
            SELECT stamp,series,payload FROM tx.source WHERE period='1m' AND stamp=ANY(%s)
        """, (stamps,)):
            if name in expected[t]:
                if raw != expected[t].pop(name):
                    return False
                remaining -= 1
        if remaining:
            return False
    return True


def matches(path, signature, limit):
    info = path.lstat()
    return (stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size <= limit
            and not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            and signature == f"{info.st_size}:{info.st_mtime_ns}:{info.st_ctime_ns}")


def prune(q, connect, now, limit, *, revisit=True):
    folder = tx_inbox.FOLDER
    if not folder.is_dir() or folder.resolve() != folder.absolute():
        return False
    q.execute("""CREATE TABLE IF NOT EXISTS cleanup(
        name TEXT PRIMARY KEY, signature TEXT, checked INTEGER, result TEXT, bytes INTEGER)""")
    last_import = (q.execute("SELECT max(at) FROM events WHERE status='ok'").fetchone()[0] or 0) if revisit else 0
    eligible = {name: sig for name, sig in q.execute("""
        SELECT d.name,d.signature FROM deliveries d LEFT JOIN cleanup c
        ON d.name=c.name AND d.signature=c.signature
        WHERE d.status IN ('cached','duplicate')
          AND (c.checked IS NULL OR (c.result='retained' AND c.checked<?)
               OR (c.result='error' AND c.checked<=?))
        ORDER BY c.checked NULLS FIRST,d.at,d.name""", (last_import, now-DAY))}
    if not eligible:
        return False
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
                data = path.read_bytes()
                if (verified(conn, json.loads(data)) and matches(path, sig, limit)
                        and folder.resolve() == folder.absolute() and path.read_bytes() == data):
                    path.unlink()
                    result = "removed"
            except FileNotFoundError:
                continue
            except (ValueError, TypeError, OverflowError, RecursionError, OSError):
                result = "error"
                size = 0
            q.execute("INSERT OR REPLACE INTO cleanup VALUES(?,?,?,?,?)", (name, sig, now, result, size))
    return False
