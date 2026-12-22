import json
import tempfile
import unittest
from contextlib import closing
from datetime import date
from pathlib import Path
from unittest.mock import patch

import psycopg

import tx_worker as w


class WorkerTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        for override in (patch.object(w, "QUEUE", root / "work.sqlite3"),
                         patch.object(w.tx, "ROOT", root)):
            override.start()
            self.addCleanup(override.stop)

    def test_receive_without_db_and_duplicate(self):
        path = w.QUEUE.parent / "invest-tx-1m-1700000000000.json"
        payload = {name: [] for name in w.tx.NAMES}
        payload["iv"].append({"time": 1700000040000, "open": None})
        path.write_text(json.dumps(payload))
        with patch.object(w, "connection", side_effect=psycopg.OperationalError()):
            self.assertEqual(w.run(path), "retry")
            self.assertEqual(w.run(path), "retry")
        self.assertEqual(w.status()["queued"], 1)
        self.assertEqual(w.status()["attempt"], 1)
        self.assertEqual(len(list(w.tx.cached(w.QUEUE.parent))), 7)
        with patch.object(w, "run_local") as work:
            w.run(force=True)
            work.assert_called_once()
        self.assertEqual(w.status()["attempt"], 0)

    def test_stop_retry(self):
        with closing(w.open_queue()) as q:
            for i in range(4):
                w.retry(q, "offline", i)
            self.assertEqual(w.get(q, "status"), "blocked")
            self.assertIsNone(w.get(q, "retry"))
        self.assertEqual(w.run(), "blocked")

    def test_restart_after_commit(self):
        day, previous = date(2026, 11, 27), date(2026, 11, 26)
        with closing(w.open_queue()) as q:
            w.put(q, "inflight", str(day))
        with closing(w.open_queue()) as q, patch.object(w, "readback", return_value="ok"):
            from unittest.mock import Mock
            conn = Mock()
            conn.execute.return_value.fetchone.return_value = (previous,)
            w.confirm(q, day, previous, conn)
            self.assertIsNone(w.get(q, "inflight"))
            self.assertEqual(w.get(q, "status"), "ok")

    def test_failed_readback_keeps_checkpoint(self):
        day = date(2026, 11, 27)
        with closing(w.open_queue()) as q, patch.object(w, "readback", return_value="db_mismatch"):
            from unittest.mock import Mock
            w.put(q, "inflight", str(day))
            conn = Mock()
            conn.execute.return_value.fetchone.return_value = (date(2026, 11, 26),)
            with self.assertRaises(ValueError):
                w.confirm(q, day, date(2026, 11, 26), conn)
            self.assertEqual(w.get(q, "inflight"), str(day))

    def test_capture_budget(self):
        with closing(w.open_queue()) as q:
            w.put(q, "target", "2026-11-27")
            w.event(q, "need_capture")
        self.assertEqual(w.claim(), "capture 2026-11-27")
        self.assertEqual(w.claim(), "skip")

    def test_index_detects_corruption(self):
        root = w.QUEUE.parent
        w.tx.store(root, {"iv": [{"time": 1700000040000}]})
        list(w.tx.cached(root))
        next((root / "offline").glob("*.json")).write_bytes(b"{}")
        with self.assertRaises(ValueError):
            list(w.tx.cached(root))
