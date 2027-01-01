"""TX local queue. No broker login, web requests or AI dependencies."""
import argparse
import json
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta
from itertools import groupby
from pathlib import Path

import psycopg

import tx_offline as tx
import tx_inbox
import tx_cleanup
import tx_intake
import tx_core
import tx_daily
from tx_quality import TAIPEI

QUEUE = tx.ROOT / "queue.sqlite3"
RETRY = (60, 300, 900)
MAX_BYTES = 32 * 1024 * 1024


def latest_closed():
    with connection(calendar=True) as cal:
        day = cal.execute("SELECT max(date) FROM fm_taiwan_stock_trading_date "
                          "WHERE date<=%s AND date <> ALL(%s::date[])",
                          (tx.close_limit(datetime.now(TAIPEI)), tx.TX_CLOSED)).fetchone()[0]
    if not day:
        raise ValueError("本機日曆缺少已收盤交易日")
    return day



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
        CREATE TABLE IF NOT EXISTS quarantine(
            sha TEXT, series TEXT, stamp INTEGER, reason TEXT, existing TEXT, incoming TEXT, at INTEGER,
            PRIMARY KEY(sha,series,stamp));
        CREATE TABLE IF NOT EXISTS conflict_extra(
            sha TEXT, series TEXT, stamp INTEGER, pos INTEGER, payload TEXT,
            PRIMARY KEY(sha,series,stamp,pos));
        CREATE TABLE IF NOT EXISTS conflict_origin(sha TEXT PRIMARY KEY, filename TEXT);
        CREATE TABLE IF NOT EXISTS intake(
            session INTEGER, at INTEGER, sha TEXT, added INTEGER, duplicate INTEGER, isolated INTEGER,
            filled INTEGER, fresh INTEGER);
        CREATE INDEX IF NOT EXISTS intake_sessions ON intake(session);
        CREATE TABLE IF NOT EXISTS deliveries(
            name TEXT PRIMARY KEY, signature TEXT, at INTEGER, status TEXT, reason TEXT);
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
        data = {r[0]: json.loads(r[1]) for r in q.execute("SELECT k,v FROM state WHERE k!='capture_plan'")}
        data["events"] = [dict(r) for r in q.execute("SELECT * FROM events ORDER BY id DESC LIMIT 5")]
        data["issues"] = [dict(r) for r in q.execute("SELECT * FROM checks WHERE status!='ok' ORDER BY day DESC LIMIT 30")]
        data["queued"] = q.execute("SELECT count(*) FROM inbox WHERE done IS NULL").fetchone()[0]
        data["folder"] = str(tx_inbox.FOLDER)
        data["deliveries"] = [dict(r) for r in q.execute(
            "SELECT name,at,status,reason FROM deliveries ORDER BY at DESC,rowid DESC LIMIT 5")]
        data["intake"] = tx_intake.summary(q)
        data["waiting"] = sum(1 for _ in tx_inbox.candidates(q, tx_inbox.FOLDER))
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


def receive(q, path, *, manual=False):
    if not tx_inbox.NAME.fullmatch(path.name) or path.stat().st_size > MAX_BYTES:
        raise ValueError("匯出檔名或大小異常")
    # Cache completed minutes independently of the historical cursor.
    end = int(time.time() // 60)*60000 - 60000
    raw = path.read_bytes()
    if len(raw)>MAX_BYTES:
        raise ValueError("檔案超過上限")
    conflicts = {}
    payload = tx.clean(json.loads(raw), end, conflicts=conflicts)
    return ingest(q, payload, manual, conflicts, path.name)


def ingest(q, payload, manual=True, conflicts=None, filename=None):
    if not any(payload.values()):
        return "outside"
    conflicts = {} if conflicts is None else conflicts
    raw = json.dumps([payload, sorted(conflicts.items())] if conflicts else payload,
                     sort_keys=True, separators=(",", ":")).encode()
    sha = tx.digest(raw)
    if q.execute("SELECT 1 FROM inbox WHERE sha=?", (sha,)).fetchone():
        n = q.execute("SELECT count(*) FROM quarantine WHERE sha=?", (sha,)).fetchone()[0]
        counts = dict(added=0, duplicate=sum(map(len,payload.values()))-n, isolated=n, filled=0, fresh=0)
        tx_intake.record(q, sha, counts, {})
        return "isolated" if n else "duplicate"
    chunks, counts = tx_intake.collect(payload, conflicts)
    tx_intake.record(q, sha, counts, conflicts, filename)
    for chunk in chunks.values():
        tx.store(tx.ROOT, chunk)
    now = int(time.time())
    if q.execute("INSERT OR IGNORE INTO inbox VALUES(?,?,NULL)", (sha, now)).rowcount:
        put(q, "received", now)
        if chunks and (not manual or get(q, "capture_status") == "started"):
            put(q, "capture_status", "received")
        put(q, "attempt", 0)
        put(q, "retry", 0)
    if conflicts:
        return "isolated"
    return "cached" if chunks else "duplicate"


def scan(q, folder, limit=6):
    folder.mkdir(parents=True, exist_ok=True)
    tx_inbox.collect(folder, limit)
    size = 0
    for i, (path, signature, stable) in enumerate(tx_inbox.candidates(q, folder)):
        if i >= limit or not stable:
            break
        size += path.stat().st_size
        if i and size > MAX_BYTES:
            break
        q.execute("SAVEPOINT delivery")
        try:
            reason = ""
            try:
                result = receive(q, path, manual=True)
                if result == "isolated":
                    n = q.execute("SELECT isolated FROM intake ORDER BY rowid DESC LIMIT 1").fetchone()[0]
                    reason = f"隔離 {n} 列，其他列已分流"
            except (ValueError, RecursionError, TypeError, OverflowError) as exc:
                q.execute("ROLLBACK TO delivery")
                result = "rejected"
                reason = str(exc) if type(exc) is ValueError and not str(exc).isascii() else "檔案格式不符"
            q.execute("INSERT OR REPLACE INTO deliveries VALUES(?,?,?,?,?)",
                      (path.name, signature, int(time.time()), result, reason))
        except BaseException:
            q.execute("ROLLBACK TO delivery")
            raise
        finally:
            q.execute("RELEASE delivery")
    put(q, "scanned", int(time.time()))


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
    end = date.fromisoformat(get(q, "closed_through"))
    # Check the calendar independently of coverage; rotate the expensive checks.
    with connection(calendar=True) as cal:
        month = target.replace(day=1)
        following = (month + timedelta(days=32)).replace(day=1)
        month_days = [r[0] for r in cal.execute(
            "SELECT DISTINCT date FROM fm_taiwan_stock_trading_date WHERE date >= %s AND date < %s "
            "AND date <= %s AND date <> ALL(%s::date[]) ORDER BY date", (month, following, end, tx.TX_CLOSED))]
        prior = cal.execute("SELECT max(date) FROM fm_taiwan_stock_trading_date WHERE date<%s "
                            "AND date <> ALL(%s::date[])", (month, tx.TX_CLOSED)).fetchone()[0]
        days = [r[0] for r in cal.execute(
            "SELECT DISTINCT date FROM fm_taiwan_stock_trading_date WHERE date BETWEEN %s AND %s "
            "AND date <> ALL(%s::date[]) ORDER BY date", (target, end, tx.TX_CLOSED))]
    if not days or days[0] != target or days[-1] != end:
        raise ValueError("本機日曆不完整")
    coverage = dict(conn.execute("SELECT trade_date,rows_n FROM tx.coverage WHERE period='1m'"))
    put(q, "month", dict(name=target.strftime("%Y-%m"), expected=len(month_days), prior=str(prior) if prior else None,
                         days=[str(d) for d in month_days]))
    checked = {r[0]: r[1] for r in q.execute("SELECT day,checked FROM checks")}
    pending = []
    # Sparse coverage before the cursor is valid. Check only previously imported
    # dates there, never treat intermediate undownloaded days as lost DB rows.
    indexed = get(q, "inventory", {}).get("days", [])
    for a, b in zip(indexed, indexed[1:]):
        if b >= str(target):
            break
        if b in checked or date.fromisoformat(b) in coverage:
            pending.append((checked.get(b, 0), date.fromisoformat(b), date.fromisoformat(a)))
    for prev, day in zip(days, days[1:]):
        if day not in coverage and str(day) not in checked:
            continue
        if coverage.get(day) != 1140:
            remember(q, day, "missing_day" if day not in coverage else "check_session")
        pending.append((checked.get(str(day), 0), day, prev))
    repaired = 0
    for _, day, prev in sorted(pending)[:None if full else 1]:
        try:
            result = readback(day, prev, conn)
            if day > target and result in ("coverage_gap", "db_mismatch") and repaired < 1:
                repaired += 1
                result = restore(q, day, prev, conn)
            remember(q, day, result)
        except (ValueError, psycopg.IntegrityError):
            remember(q, day, "review")
    put(q, "calendar_days", len(pending))


def retry(q, reason, now):
    n = get(q, "attempt", 0)
    put(q, "attempt", n+1)
    put(q, "retry", now+RETRY[n] if n < len(RETRY) else None)
    event(q, "retry" if n < len(RETRY) else "blocked", reason)


def conflict_day(stamp, following):
    # A Friday evening and early Saturday belong to the next trading day.
    local = datetime.fromtimestamp(stamp / 1000, TAIPEI)
    day, minute = local.date(), local.hour * 60 + local.minute
    if minute >= 900 or minute < 300:
        return following.get(day - timedelta(days=int(minute < 300)))
    return day if 525 <= minute < 825 else None


def minor_change(series, old, new):
    """Only known, correlated integer corrections qualify. Keep the first version."""
    if set(old) != set(new) or set(old) != {"time", *tx.KEYS} or old["time"] != new["time"]:
        return False
    if any(type(row[k]) is not int for row in (old, new) for k in tx.KEYS):
        return False
    delta = {k:new[k]-old[k] for k in tx.KEYS if new[k] != old[k]}
    if any(old[k]*new[k] <= 0 for k in delta):
        return False
    n = delta.get("open", 0)
    if series == "opmf_acc":
        return abs(n) == 1 and delta == dict(open=n, volume=n)
    if series in ("bs_indicator", "bs_indicator_acc"):
        if any((old[k] > limit) != (new[k] > limit) or (old[k] < limit) != (new[k] < limit)
               for k in delta for limit in (-4000, -2000, 2000, 4000)):
            return False
        return 0 < abs(n) <= 2 and delta == dict(open=n, low=n, volume=-n)
    return False


def grade_conflicts(q, days):
    following = dict(zip(days, days[1:]))
    previous = dict(zip(days[1:], days))
    cursor = get(q, "archive_progress", {}).get("cursor", 0)
    grades, candidates = {}, {}
    for stamp, series, count in q.execute("SELECT stamp,series,count(*) FROM quarantine WHERE series != 'iv' GROUP BY stamp,series"):
        day = conflict_day(stamp, following)
        if day is not None and (day in previous or day == days[0]):
            counts = grades.setdefault(str(day), dict(series={}, count=0))["series"]
            counts[series] = counts.get(series, 0) + count
            grades[str(day)]["count"] += count
    for seq, stamp, series, reason, a, b in q.execute(
            "SELECT rowid,stamp,series,reason,existing,incoming FROM quarantine "
            "WHERE series IN ('bs_indicator','bs_indicator_acc','opmf_acc')"):
        day = conflict_day(stamp, following)
        if day not in previous or seq > cursor or reason != "數值衝突":
            continue
        old = json.loads(a)
        if old.get("time") == stamp and minor_change(series, old, json.loads(b)):
            candidates.setdefault(day, []).append(((stamp, series), old))
    blocked, core = {}, {}
    for key, grade in grades.items():
        day = date.fromisoformat(key)
        counts = grade["series"]
        grade["level"] = "review"
        pairs = candidates.get(day, [])
        if len(pairs) == grade["count"] <= 20 and len({k for k,_ in pairs}) == len(pairs):
            try:
                report, sources, _ = tx.prepare(tx.sessions(day, previous[day]))
            except ValueError:
                pass
            else:
                if report["ready"] and all(sources.get(k) == old for k, old in pairs):
                    grade["level"] = "minor"
                    grade["fingerprint"] = report["fingerprint"]
                    continue
        blocked[key] = grade["count"]
        n = sum(counts.get(k, 0) for k in tx_core.KEYS)
        if n:
            core[key] = n
    return grades, blocked, core


def conflict_days(q, days, core=False):
    return grade_conflicts(q, days)[2 if core else 1]


def capture_plan(days, verified, items, upcoming=None, upcoming_gaps=None):
    """Only explicitly known sessions may suppress a download. Ends are inclusive."""
    sessions = []
    gaps = {k: [] for k in tx.ACTIVE}
    calendar = days + ([upcoming] if upcoming and upcoming_gaps else [])
    for prev, day in zip(calendar, calendar[1:]):
        item = items.get(str(day), {})
        missing = upcoming_gaps if day == upcoming else item.get("gaps")
        if day not in verified and (not missing or set(missing) != set(tx.ACTIVE)):
            continue
        try:
            windows = tx.sessions(day, prev)
        except ValueError:
            continue
        for start, end in windows:
            lo, hi = [int(datetime.fromisoformat(x).replace(tzinfo=TAIPEI).timestamp())*1000
                      for x in (start, end)]
            sessions.append([lo, hi-60000])
        if day not in verified:
            for key, group in missing.items():
                gaps[key].extend(group["ranges"])
    return dict(version=1, at=int(time.time()), sessions=sessions, gaps=gaps)


def inventory(q, target, covered, full=False):
    """Index only local cache spans. Reuse unchanged days between timer runs."""
    with connection(calendar=True) as cal:
        days = [r[0] for r in cal.execute(
            "SELECT DISTINCT date FROM fm_taiwan_stock_trading_date WHERE date >= '2017-05-15' "
            "AND date<=%s AND date <> ALL(%s::date[]) ORDER BY date", (date.fromisoformat(get(q, "closed_through")), tx.TX_CLOSED))]
        upcoming = cal.execute("SELECT min(date) FROM fm_taiwan_stock_trading_date "
                               "WHERE date>%s AND date <> ALL(%s::date[])", (days[-1], tx.TX_CLOSED)).fetchone()[0]
    upcoming_gaps = None
    preview = None
    if upcoming:
        try:
            report, sources, _ = tx.prepare(tx.sessions(upcoming, days[-1]))
            if sources:
                upcoming_gaps = report["gaps"]
                preview = dict(date=str(upcoming), minutes=report["night"] + report["day"])
        except ValueError:
            preview = dict(date=str(upcoming), review=True)
    put(q, "unclosed", preview)
    files = []
    # Refresh spans even when there is no upcoming calendar day or cursor preview.
    if not upcoming:
        for _ in tx.cached(tx.ROOT, (0, 0)):
            pass
    with closing(sqlite3.connect(tx.ROOT / "ranges.sqlite3")) as idx:
        indexed = dict((p,(sha,lo,hi)) for p,sha,lo,hi in idx.execute("SELECT path,sha,lo,hi FROM files"))
    for path, _, _ in tx.cache_files(tx.ROOT):
        files.append(indexed[str(path.relative_to(tx.ROOT.parent))])
    first = min((datetime.fromtimestamp(lo/1000, TAIPEI).date() for _,lo,_ in files if lo),
                default=target)
    first = min(first, target, min(covered,default=target))
    old = {} if full else get(q, "inventory", {}).get("items", {})
    items = {}
    for prev, day in zip(days,days[1:]):
        if day < first or day in covered:
            continue
        key = str(day)
        try:
            windows = tx.sessions(day, prev)
        except ValueError:
            items[key] = dict(state="review", previous=str(prev))
            continue
        stamps = tx.expected_minutes(windows)
        lo, hi = min(stamps), max(stamps)
        hashes = sorted(h for h,a,b in files if a<=hi and b>=lo)
        if not hashes:
            continue
        sig = tx.digest(json.dumps([3,windows,hashes]).encode())
        if old.get(key,{}).get("sig")==sig:
            items[key] = old[key]
            continue
        try:
            report, sources, _ = tx.prepare(windows)
        except ValueError:
            items[key] = dict(state="review", previous=str(prev))
            continue
        if sources:
            items[key] = dict(core=old.get(key,{}).get("core"),state="ready" if report["ready"] else "partial", sig=sig,
                              previous=str(prev), **report)
    grades, reviews, core_reviews = grade_conflicts(q, days)
    for key in grades.keys() & items.keys():
        if grades[key]["level"] == "minor" and grades[key]["fingerprint"] != items[key].get("fingerprint"):
            raise ValueError("分級後快取有變動，請重新核對")
    for key in reviews.keys() & items.keys():
        if items[key]["state"] == "ready":
            items[key] = dict(items[key], state="review", ready=False, sig=None)
    result = dict(days=[str(d) for d in days if d>=first], items=items, grades=grades,
                  conflicts=reviews, core_conflicts=core_reviews)
    put(q, "inventory", result)
    checked = {date.fromisoformat(r[0]) for r in q.execute("SELECT day FROM checks WHERE status='ok'")}
    plan = capture_plan(days, covered & checked, items, upcoming, upcoming_gaps)
    put(q, "capture_plan", plan)
    return result


def import_ready(q, target, limit, full, *, recent=False):
    with connection() as conn:
        covered = {r[0] for r in conn.execute("SELECT trade_date FROM tx.coverage WHERE period='1m'")}
        pending = get(q, "ahead_inflight")
        if pending and date.fromisoformat(pending[0]) in covered:
            day, prev = map(date.fromisoformat, pending)
            if readback(day, prev, conn) != "ok":
                raise ValueError("非連續入庫中斷後讀回不符")
            remember(q, day, "ok")
        put(q, "ahead_inflight", None)
    index = inventory(q, target, covered, full)
    if recent:
        return store_recent(q, index, target, limit)
    ready = sorted((k for k,v in index["items"].items()
                    if v["state"]=="ready" and k!=str(target)), reverse=True)
    if ready:
        with tx.batch_connections() as batch, connection() as reader:
            reader.autocommit = True
            store_ready(q, index, ready[:limit], batch, reader)
        put(q, "inventory", index)
    if len(ready)>limit:
        return True
    more = tx_core.store_days(q,index,limit-len(ready),connection)
    put(q, "inventory", index)
    return more


def store_recent(q, index, target, limit):
    """Merge full and core candidates newer than the history cursor in date order."""
    items = {k: v for k, v in index["items"].items() if k > str(target)}
    complete = {k for k, v in items.items() if v["state"] == "ready"}
    partial = {k: v for k, v in items.items() if k not in complete}
    stored = set()
    if any(v.get("core") == "stored" for v in partial.values()):
        with connection() as reader:
            stored = {str(r[0]) for r in reader.execute(
                "SELECT trade_date FROM tx.core_1m WHERE trade_date>%s "
                "GROUP BY trade_date HAVING count(*)=1140", (target,))}
    core = tx_core.classify(partial, index["core_conflicts"], stored)
    keys = sorted(complete.union(core), reverse=True)[:limit]
    for is_complete, group in groupby(keys, key=complete.__contains__):
        batch_keys = list(group)
        if is_complete:
            with tx.batch_connections() as batch, connection() as reader:
                reader.autocommit = True
                store_ready(q, index, batch_keys, batch, reader)
        else:
            subset = dict(items={k: partial[k] for k in batch_keys}, core_conflicts=index["core_conflicts"])
            tx_core.store_days(q, subset, len(batch_keys), connection)
        put(q, "inventory", index)
    return len(keys)


def store_ready(q, index, keys, batch, reader):
    for key in keys:
        entry = index["items"][key]
        day, prev = date.fromisoformat(key), date.fromisoformat(entry["previous"])
        put(q, "ahead_inflight", [key,str(prev)])
        tx.process(day, fingerprint=entry["fingerprint"], ahead=True, batch=batch)
        if readback(day, prev, reader) != "ok":
            raise ValueError("非連續入庫讀回不符")
        remember(q, day, "ok")
        put(q, "last_ok", int(time.time()))
        put(q, "ahead_inflight", None)
        q.execute("INSERT INTO events(at,target,status,reason) VALUES(?,?,?,?)",
                  (int(time.time()), key, "ok", "提前入庫，讀回一致"))
        del index["items"][key]


def run_local(q, full=False, tick=False):
    end = latest_closed()
    put(q, "closed_through", str(end))
    with connection() as conn:
        target, latest = conn.execute("SELECT before_or_on,newest FROM tx.progress WHERE period='1m'").fetchone()
        if not target or not latest or latest > end:
            raise ValueError("歷史邊界待核對")
        inflight = get(q, "inflight")
        if inflight and date.fromisoformat(inflight) != target:
            confirm(q, date.fromisoformat(inflight), target, conn)
        inspect_history(q, conn, target, full)
        last = conn.execute("SELECT extract(epoch FROM max(started_at))::bigint FROM tx.batch_log "
                            "WHERE period='1m' AND status='ok'").fetchone()[0]
        put(q, "last_ok", last)
    # Reserve the same four-day budget across both paths, including verified skips.
    # A new delivery (even within a continuation) invalidates the previous pass.
    # Once caught up, advancing the history cursor only crosses verified days.
    used = 0
    if (full or get(q, "recent_checked") != str(end) or get(q, "ahead_inflight")
            or q.execute("SELECT 1 FROM inbox WHERE done IS NULL LIMIT 1").fetchone()):
        used = import_ready(q, target, 4, full, recent=True)
        put(q, "recent_checked", str(end) if used < 4 else None)
    for step in range(used, 4):
        put(q, "target", str(target))
        put(q, "preview", None)
        report = tx.process(target)
        put(q, "preview", {k:report[k] for k in ("night", "day", "audit", "gaps")})
        if report["ready"] and conflict_days(q, [report["previous"], target]).get(str(target)):
            more = import_ready(q, target, 4-step, full)
            event(q, "pending" if more or (tick and stable_backlog(q)) else "blocked", "續傳日有隔離列，保留原值待核對")
            break
        if not report["ready"]:
            more = import_ready(q, target, 4-step, full)
            event(q, "pending" if more else "need_capture" if report["audit"]["missing"]["minutes"]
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


def archive_conflicts(q):
    """Export committed pairs separately from disposable inbox and cache files."""
    from tx_archive import export_batches
    folder = tx.ROOT / "conflict_archive"
    previous = get(q, "archive_progress", {})
    for progress in export_batches(q, folder, previous):
        put(q, "archive_progress", progress)
    put(q, "archive_error", "")


def run(path=None, force=False, full=False, tick=False):
    with closing(open_queue()) as q, exclusive() as locked:
        if not locked:
            return "busy"
        now = int(time.time())
        try:
            if tick:
                put(q, "tick", now)
            try:
                daily = tx_daily.collect(connection)
                if daily:
                    put(q, "daily_import", daily)
                    put(q, "daily_error", "")
            except (psycopg.Error, OSError, ValueError) as exc:
                put(q, "daily_error", type(exc).__name__)
            scan(q, tx_inbox.FOLDER, limit=24 if tick else 6)
            if path:
                if receive(q, path) == "outside":
                    raise ValueError("檔案沒有待補範圍資料")
            try:
                archive_conflicts(q)
            except (OSError, sqlite3.Error) as exc:
                put(q, "archive_error", type(exc).__name__)
            due = get(q, "retry", 0)
            if not force and (due is None or due > now):
                return get(q, "status")
            if force:
                put(q, "attempt", 0)
            put(q, "heartbeat", now)
            run_local(q, full, tick=tick)
            state = get(q, "status")
            if tick and state == "need_capture" and stable_backlog(q):
                event(q, "pending", "本機尚有待匯入或待封存資料")
                state = "pending"
            if state in ("need_capture", "pending") or (
                    state == "blocked" and get(q, "reason") == "續傳日有隔離列，保留原值待核對"):
                try:
                    more = tx_cleanup.prune(q, connection, int(time.time()), MAX_BYTES, end=date.fromisoformat(get(q, "closed_through")),
                                            revisit=state != "pending")
                    put(q, "cleanup_pending", more)
                    put(q, "cleanup_error", "")
                except (psycopg.Error, sqlite3.Error, OSError) as exc:
                    put(q, "cleanup_error", type(exc).__name__)
                put(q, "cleanup_at", now)
            put(q, "attempt", 0)
            put(q, "retry", 0)
        except (psycopg.OperationalError, OSError, sqlite3.OperationalError) as exc:
            retry(q, type(exc).__name__, now)
        except Exception as exc:
            put(q, "retry", None)
            reason = str(exc) if type(exc) is ValueError and not str(exc).isascii() else type(exc).__name__
            event(q, "blocked", reason[:90])
        return get(q, "status")


def capture_window(q):
    """Stop at month boundary, unverified session or a previously cached day."""
    month = get(q, "month", {})
    target = get(q, "target")
    if not month.get("prior") or target not in month["days"]:
        return target
    dates = list(map(date.fromisoformat, [month["prior"], *month["days"]]))
    spans = []
    for prev, day in reversed(list(zip(dates, dates[1:]))):
        if str(day) > target:
            continue
        try:
            windows = tx.sessions(day, prev)
        except ValueError:
            break
        spans.append(tx.expected_minutes(windows))
    if not spans:
        return None
    lo, hi = min(spans[-1]), max(spans[0])
    have = {n:set() for n in tx.ACTIVE}
    required = {"TX1": set(tx.KEYS)}
    for key, (_, _, fields) in tx.MINUTE_FIELDS.items():
        required.setdefault(key, set()).update(fields.split())
    for name, rows in tx.cached(tx.ROOT, (lo, hi)):
        if name not in have:
            continue
        have[name].update(r["time"] for r in rows if lo <= r["time"] <= hi and required[name] <= r.keys())
    complete = set.intersection(*have.values())
    start = None
    for times in spans:
        missing = times - complete
        if not missing:
            break
        start = datetime.fromtimestamp(min(missing)/1000, TAIPEI)
    if start is None:
        return None
    return target + " earliest " + start.strftime("%Y-%m-%d %H:%M")


def claim():
    """Reserve at most one browser visit per Taipei date, never during retries."""
    today = datetime.now(TAIPEI).date().isoformat()
    with closing(open_queue()) as q, exclusive() as locked:
        if not locked or get(q, "capture_day") == today:
            return "skip"
        if get(q, "status") != "need_capture" or get(q, "inflight"):
            return "skip"
        if tx_inbox.pending(q, tx_inbox.FOLDER) or q.execute("SELECT 1 FROM inbox WHERE done IS NULL").fetchone():
            return "skip"
        if get(q, "capture_failures", 0) >= 2:
            return "manual_review"
        if time.time()-get(q, "heartbeat", 0) > 900:
            return "stale"
        window = capture_window(q)
        if not window or tx_inbox.pending(q, tx_inbox.FOLDER):
            return "skip"
        put(q, "capture_day", today)
        put(q, "capture_status", "started")
        put(q, "capture_failures", get(q, "capture_failures", 0)+1)
        return "capture " + window


def capture_issue(reason):
    with closing(open_queue()) as q:
        put(q, "capture_status", reason)
        if reason in ("access", "history", "rate_limit"):
            put(q, "capture_failures", 2)
        q.execute("INSERT INTO events(at,target,status,reason) VALUES(?,?,?,?)",
                  (int(time.time()), get(q, "target"), "capture_issue", reason))


def stable_backlog(q):
    if not get(q, "archive_error"):
        cursor = get(q, "archive_progress", {}).get("cursor", 0)
        if q.execute("SELECT 1 FROM quarantine WHERE rowid>? LIMIT 1", (cursor,)).fetchone():
            return True
    folder = tx_inbox.FOLDER
    first = next(tx_inbox.candidates(q, folder), None)
    if first:
        return first[2]
    return any(stable for _, _, stable in tx_inbox.downloads(folder))


def pending_progress():
    """A stale pending flag alone must not keep the notification alive."""
    if not QUEUE.exists():
        return None
    with closing(sqlite3.connect(QUEUE.as_uri() + "?mode=ro", uri=True)) as q:
        if get(q, "status") != "pending":
            return None
        return (get(q, "target"), get(q, "archive_progress", {}).get("cursor"),
                q.execute("SELECT max(rowid) FROM deliveries").fetchone()[0],
                q.execute("SELECT max(id) FROM events WHERE status IN ('ok','core_ok')").fetchone()[0])


def drain():
    """One local timer activation. Release the worker lock between rounds."""
    deadline = time.monotonic() + 90
    for _ in range(10):
        result = run(tick=True)
        if result != "pending" or time.monotonic() >= deadline:
            break
        time.sleep(0.5)
    return result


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
    timer = args.tick and not (args.receive or args.retry or args.full or args.claim)
    result = drain() if timer else run(args.receive, args.retry, args.full, args.tick)
    if args.claim and result == "busy":
        time.sleep(10)
        result = run()
    if args.claim and result == "need_capture":
        print(claim())
        raise SystemExit(0)
    if result != "busy":
        import tx_chart_store
        tx_chart_store.after_import()
    print(result)
    info = status()
    print(info.get("target"), info.get("reason"), len(info.get("issues", [])))
