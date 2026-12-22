"""TX local queue. No broker login, web requests or AI dependencies."""
import argparse
import json
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path

import psycopg

import tx_offline as tx
from tx_quality import TAIPEI

QUEUE = tx.ROOT / "queue.sqlite3"
RETRY = (60, 300, 900)
MAX_BYTES = 32 * 1024 * 1024
END = date(2026, 12, 18)


def open_queue(path=None):
    path = QUEUE if path is None else path
    path.parent.mkdir(parents=True, exist_ok=True)
    q = sqlite3.connect(path, timeout=5, isolation_level=None)
    q.row_factory = sqlite3.Row
    q.executescript("""
        CREATE TABLE IF NOT EXISTS state(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS events(
            id INTEGER PRIMARY KEY, at INTEGER, target TEXT, status TEXT, reason TEXT);
        CREATE TABLE IF NOT EXISTS checks(day TEXT PRIMARY KEY, checked INTEGER, status TEXT);
        CREATE TABLE IF NOT EXISTS inbox(sha TEXT PRIMARY KEY, arrived INTEGER, done INTEGER);
    """)
    return q


def get(q, key, default=None):
    r = q.execute("SELECT v FROM state WHERE k=?", (key,)).fetchone()
    return json.loads(r[0]) if r else default


def put(q, key, value):
    q.execute("INSERT OR REPLACE INTO state VALUES(?,?)", (key, json.dumps(value)))


def event(q, status, reason="", target=None):
    now = int(time.time())
    q.execute("INSERT INTO events(at,target,status,reason) VALUES(?,?,?,?)",
              (now, target or get(q, "target"), status, reason))
    put(q, "status", status)
    put(q, "reason", reason)
    put(q, "heartbeat", now)


def status():
    if not QUEUE.exists():
        return {}
    with closing(open_queue()) as q:
        data = {r[0]: json.loads(r[1]) for r in q.execute("SELECT k,v FROM state")}
        data["events"] = [dict(r) for r in q.execute("SELECT * FROM events ORDER BY id DESC LIMIT 5")]
        data["issues"] = [dict(r) for r in q.execute("SELECT * FROM checks WHERE status!='ok' ORDER BY day DESC LIMIT 30")]
        data["queued"] = q.execute("SELECT count(*) FROM inbox WHERE done IS NULL").fetchone()[0]
        return data


@contextmanager
def exclusive():
    # The OS releases this lock on process termination, including a power loss.
    import msvcrt
    with (QUEUE.parent / "worker.lock").open("a+b") as lock:
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            yield False
            return
        try:
            yield True
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


def receive(q, path):
    # Only an explicitly selected export. Never ingest arbitrary browser downloads.
    if not re.fullmatch(r"invest-tx-1m-\d{13}\.json", path.name) or path.stat().st_size > MAX_BYTES:
        raise ValueError("匯出檔名或大小異常")
    until = min(END, date.fromisoformat(get(q, "target", str(END))))
    end = int(datetime.combine(until, datetime.min.time(), TAIPEI).replace(hour=13, minute=44).timestamp()*1000)
    payload = tx.clean(json.loads(path.read_bytes()), end)
    if not any(payload.values()):
        raise ValueError("匯出檔無目標範圍資料")
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    sha = tx.digest(raw)
    tx.store(tx.ROOT, payload)
    now = int(time.time())
    if q.execute("INSERT OR IGNORE INTO inbox VALUES(?,?,NULL)", (sha, now)).rowcount:
        put(q, "received", now)
        put(q, "capture_status", "received")
        put(q, "attempt", 0)
        put(q, "retry", 0)


def connection(calendar=False):
    options = {} if calendar else {"dbname": "tx_chips"}
    return psycopg.connect(tx.db._get_dsn(), **options, connect_timeout=5,
                           options="-c default_transaction_read_only=on -c statement_timeout=15000")


def readback(day, previous, conn):
    windows = tx.sessions(day, previous)
    report, sources, rows = tx.prepare(windows)
    if not report["ready"]:
        return "cache_gap"
    coverage = conn.execute("SELECT rows_n,minute_audit FROM tx.coverage "
                            "WHERE period='1m' AND trade_date=%s", (day,)).fetchone()
    if not coverage or coverage != (len(rows), report["audit"]):
        return "coverage_gap"
    return "ok" if tx.verify_day(conn, day, windows, sources, rows) else "db_mismatch"


def remember(q, day, result):
    q.execute("INSERT OR REPLACE INTO checks VALUES(?,?,?)", (str(day), int(time.time()), result))


def restore(q, day, previous, reader):
    windows = tx.sessions(day, previous)
    report, sources, rows = tx.prepare(windows)
    if not report["ready"]:
        return "cache_gap"
    with psycopg.connect(tx.db._get_dsn(), dbname="tx_chips", connect_timeout=5) as conn:
        conn.execute("SET LOCAL lock_timeout='3s'")
        tx.write_day(conn, day, previous, windows, sources, rows, report["audit"], repair=True)
    result = readback(day, previous, reader)
    if result == "ok":
        event(q, "ok", "歷史快取修復驗證完成", str(day))
    return result


def inspect_history(q, conn, target, full=False):
    # Check the calendar independently of coverage; rotate the expensive checks.
    with connection(calendar=True) as cal:
        days = [r[0] for r in cal.execute(
            "SELECT DISTINCT date FROM fm_taiwan_stock_trading_date WHERE date BETWEEN %s AND %s ORDER BY date",
            (target, END))]
    if not days or days[0] != target or days[-1] != END:
        raise ValueError("本機日曆不完整")
    coverage = dict(conn.execute("SELECT trade_date,rows_n FROM tx.coverage WHERE period='1m'"))
    checked = {r[0]: r[1] for r in q.execute("SELECT day,checked FROM checks")}
    pending = []
    for prev, day in zip(days, days[1:]):
        if coverage.get(day) != 1140:
            remember(q, day, "missing_day" if day not in coverage else "check_session")
        pending.append((checked.get(str(day), 0), day, prev))
    repaired = 0
    for _, day, prev in sorted(pending)[:None if full else 1]:
        try:
            result = readback(day, prev, conn)
            if result in ("coverage_gap", "db_mismatch") and repaired < 1:
                repaired += 1
                result = restore(q, day, prev, conn)
            remember(q, day, result)
        except (ValueError, psycopg.IntegrityError):
            remember(q, day, "review")
    put(q, "calendar_days", len(days)-1)


def retry(q, reason, now):
    n = get(q, "attempt", 0)
    put(q, "attempt", n+1)
    put(q, "retry", now+RETRY[n] if n < len(RETRY) else None)
    event(q, "retry" if n < len(RETRY) else "blocked", reason)


def run_local(q, full=False):
    with connection() as conn:
        target, latest = conn.execute("SELECT before_or_on,newest FROM tx.progress WHERE period='1m'").fetchone()
        if not target or latest != END:
            raise ValueError("歷史邊界待核對")
        inflight = get(q, "inflight")
        if inflight and date.fromisoformat(inflight) != target:
            confirm(q, date.fromisoformat(inflight), target, conn)
        inspect_history(q, conn, target, full)
        last = conn.execute("SELECT extract(epoch FROM max(started_at))::bigint FROM tx.batch_log "
                            "WHERE period='1m' AND status='ok'").fetchone()[0]
        put(q, "last_ok", last)
    for _ in range(4):
        put(q, "target", str(target))
        put(q, "preview", None)
        report = tx.process(target)
        put(q, "preview", {k:report[k] for k in ("night", "day", "audit", "gaps")})
        if not report["ready"]:
            event(q, "need_capture" if report["audit"]["missing"]["minutes"]
                  or report["audit"]["source"]["minutes"] else "blocked")
            break
        put(q, "inflight", str(target))
        tx.process(target, fingerprint=report["fingerprint"])
        with connection() as conn:
            confirm(q, target, report["previous"], conn)
        target = report["previous"]
    else:
        put(q, "target", str(target))
        put(q, "preview", None)
        event(q, "pending")
    q.execute("UPDATE inbox SET done=? WHERE done IS NULL", (int(time.time()),))


def confirm(q, day, previous, conn):
    cursor = conn.execute("SELECT before_or_on FROM tx.cursor_state WHERE period='1m'").fetchone()[0]
    result = readback(day, previous, conn)
    remember(q, day, result)
    if cursor != previous or result != "ok":
        raise ValueError("提交後讀回不符，停止寫入")
    put(q, "last_ok", int(time.time()))
    if get(q, "capture_status") == "received":
        put(q, "capture_status", "ok")
        put(q, "capture_failures", 0)
    put(q, "inflight", None)
    event(q, "ok", "全日讀回一致", str(day))


def run(path=None, force=False, full=False, tick=False):
    with closing(open_queue()) as q, exclusive() as locked:
        if not locked:
            return "busy"
        now = int(time.time())
        try:
            if tick:
                put(q, "tick", now)
            if path:
                receive(q, path)
            due = get(q, "retry", 0)
            if not force and (due is None or due > now):
                return get(q, "status")
            if force:
                put(q, "attempt", 0)
            put(q, "heartbeat", now)
            run_local(q, full)
            put(q, "attempt", 0)
            put(q, "retry", 0)
        except (psycopg.OperationalError, OSError, sqlite3.OperationalError) as exc:
            retry(q, type(exc).__name__, now)
        except Exception as exc:
            put(q, "retry", None)
            reason = str(exc) if type(exc) is ValueError and not str(exc).isascii() else type(exc).__name__
            event(q, "blocked", reason[:90])
        return get(q, "status")


def claim():
    """Reserve at most one browser visit per Taipei date, never during retries."""
    today = datetime.now(TAIPEI).date().isoformat()
    with closing(open_queue()) as q, exclusive() as locked:
        if not locked or get(q, "capture_day") == today:
            return "skip"
        if get(q, "status") != "need_capture" or get(q, "inflight"):
            return "skip"
        if get(q, "capture_failures", 0) >= 2:
            return "manual_review"
        if time.time()-get(q, "heartbeat", 0) > 900:
            return "stale"
        put(q, "capture_day", today)
        put(q, "capture_status", "started")
        put(q, "capture_failures", get(q, "capture_failures", 0)+1)
        return "capture " + get(q, "target")


def capture_issue(reason):
    with closing(open_queue()) as q:
        put(q, "capture_status", reason)
        if reason in ("access", "history", "rate_limit"):
            put(q, "capture_failures", 2)
        q.execute("INSERT INTO events(at,target,status,reason) VALUES(?,?,?,?)",
                  (int(time.time()), get(q, "target"), "capture_issue", reason))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--receive", type=Path)
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--retry", action="store_true")
    parser.add_argument("--tick", action="store_true")
    parser.add_argument("--claim", action="store_true")
    parser.add_argument("--issue", choices=["login", "access", "rate_limit", "network", "history", "export"])
    args = parser.parse_args()
    if args.issue:
        capture_issue(args.issue)
        raise SystemExit(0)
    result = run(args.receive, args.retry, args.full, args.tick)
    if args.claim and result == "busy":
        time.sleep(10)
        result = run()
    if args.claim and result == "need_capture":
        print(claim())
        raise SystemExit(0)
    print(result)
    info = status()
    print(info.get("target"), info.get("reason"), len(info.get("issues", [])))
