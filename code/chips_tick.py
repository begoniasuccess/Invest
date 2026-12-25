"""Scheduled local imports. Manual --seed bootstraps Chrome from committed rows."""
import hashlib
import json
from pathlib import Path
import sys
import sqlite3
import time
from contextlib import closing

import chips_reports as reports


def seed():
    keys = []
    with reports.connect() as conn:
        for period, symbol, stamp, values in conn.execute(
                "SELECT period, symbol, stamp, val FROM chip_reports.bars"):
            bar = {"time": stamp}
            for field in reports.FIELDS:
                if field not in values:
                    continue
                value = values[field]
                if isinstance(value, float) and value.is_integer():
                    value = int(value)
                bar[field] = value
            raw = json.dumps([period, symbol, bar], separators=(",", ":")).encode()
            keys.append(hashlib.sha256(raw).hexdigest())
    target = Path(__file__).parent / "chip_reports_extension" / "local-index.json"
    target.write_text(json.dumps(keys), encoding="utf8")
    print(len(keys))


def tick(root=reports.ROOT):
    """Check metadata first. A failed batch is never marked imported."""
    root.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(root / ".import.sqlite3", timeout=5)) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS seen(
            name TEXT PRIMARY KEY, size INTEGER, modified INTEGER,
            failed INTEGER, retry INTEGER, reason TEXT)""")
        db.execute("CREATE TABLE IF NOT EXISTS last_run(id INTEGER PRIMARY KEY, stamp INTEGER, added INTEGER, checked INTEGER)")
        now = int(time.time())
        seen = {r[0]: r[1:] for r in db.execute("SELECT name,size,modified,failed,retry FROM seen")}
        pending = []
        for path in sorted(root.glob("*/*.json")):
            if path.parent.name not in reports.REPORTS or not path.resolve().is_relative_to(root.resolve()):
                continue
            stat = path.stat()
            key = (str(path.relative_to(root)), stat.st_size, stat.st_mtime_ns)
            previous = seen.get(key[0])
            failed = 0
            if previous and previous[:2] == key[1:]:
                failed, retry = previous[2:]
                if not failed or retry > now:
                    continue
            pending.append((path, key, failed))
        pending.sort(key=lambda item: item[2])
        result = dict(files=0, added=0, errors=[])
        for path, key, failed in pending[:12]:
            outcome = reports.sync(root, paths=[path])
            result["files"] += outcome["files"]
            result["added"] += outcome["added"]
            result["errors"].extend(outcome["errors"])
            failed = failed + 1 if outcome["errors"] else 0
            retry = now + min(86400, 300 * 2**min(failed, 9)) if failed else 0
            db.execute("INSERT OR REPLACE INTO seen VALUES(?,?,?,?,?,?)",
                       (*key, failed, retry, "; ".join(outcome["errors"])))
            db.commit()
        db.execute("INSERT OR REPLACE INTO last_run VALUES(1,?,?,?)",
                   (now, result["added"], min(12, len(pending))))
        db.commit()
        return result


if __name__ == "__main__":
    if sys.argv[1:] == ["--seed"]:
        seed()
    else:
        result = tick()
        if sys.stdout:
            print(result)
        sys.exit(int(bool(result["errors"])))
