"""Opt-in synthetic throughput check. Use temporary files and PostgreSQL TEMP only."""
import json
import os
import tempfile
import time
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import psycopg

from check_tx_restore import TemporaryCursor
import tx_worker as w
import tx_offline as tx


def benchmark(conn, folder):
    for table in ("bars", "indicators", "source", "coverage", "cursor_state", "batch_log"):
        conn.execute(f"CREATE TEMP TABLE {table} (LIKE tx.{table} INCLUDING CONSTRAINTS INCLUDING INDEXES)")
    conn.execute("ALTER TABLE pg_temp.batch_log ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY")
    calendar = [date(2025, 9, 1) + timedelta(days=i) for i in range(-3, 30)]
    calendar = [d for d in calendar if d.weekday() < 5]
    sessions = [(d, prev, tx.sessions(d, prev)) for prev, d in zip(calendar, calendar[1:])]
    assert len(sessions) == 22
    conn.execute("INSERT INTO pg_temp.cursor_state(period,before_or_on) VALUES ('1m',%s)", (calendar[-1],))
    conn.cursor_factory = TemporaryCursor
    stamps = sorted(t for _, _, windows in sessions for t in tx.expected_minutes(windows))
    rows = [dict(time=t, open=10001, high=10002, low=10000, close=10002, volume=110) for t in stamps]
    inbox = folder / "manual"
    inbox.mkdir()
    path = inbox / "invest-tx-1m-1759200000000.json"
    path.write_text(json.dumps(dict.fromkeys(tx.NAMES, rows), separators=(",", ":")))
    os.utime(path, (1, 1))
    start = time.monotonic()
    with closing(w.open_queue()) as q:
        w.scan(q, inbox)
        assert q.execute("SELECT status FROM deliveries").fetchone()[0] == "cached"
        w.scan(q, inbox)
        assert q.execute("SELECT count(*) FROM inbox").fetchone()[0] == 1
    print("bytes", path.stat().st_size, "ingest_seconds", round(time.monotonic()-start, 2), flush=True)
    for d, prev, windows in reversed(sessions):
        report, _, _ = tx.prepare(windows, root=folder)
        reread, sources, values = tx.prepare(windows, root=folder)
        assert report == reread and report["ready"]
        tx.write_day(conn, d, prev, windows, sources, values, report["audit"])
        assert tx.verify_day(conn, d, windows, sources, values)
    counts = [conn.execute("SELECT count(*) FROM tx."+name).fetchone()[0]
              for name in ("coverage", "bars", "indicators", "source")]
    assert counts == [22, 25080, 25080, 175560]
    print("counts", counts, "total_seconds", round(time.monotonic()-start, 2))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        folder = Path(temp) / "cache"
        folder.mkdir()
        with patch.object(w, "QUEUE", folder / "test.sqlite3"), patch.object(tx, "ROOT", folder):
            with psycopg.connect(tx.db._get_dsn(), dbname="tx_chips", connect_timeout=5) as db:
                with db.transaction(force_rollback=True):
                    benchmark(db, folder)
