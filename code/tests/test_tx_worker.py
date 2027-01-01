import json
import os
import tempfile
import unittest
from contextlib import closing
from datetime import date
from pathlib import Path
from unittest.mock import patch

import psycopg

import tx_worker as w


class WorkerTest(unittest.TestCase):
    def test_taipei_close(self):
        before = w.datetime(2026, 12, 23, 13, 44, tzinfo=w.TAIPEI)
        self.assertEqual(w.tx.close_limit(before), date(2026, 12, 22))
        self.assertEqual(w.tx.close_limit(before.replace(minute=45)), date(2026, 12, 23))

    def test_split_delivery(self):
        folder = w.tx_inbox.FOLDER
        folder.mkdir()
        t = 1700000040000
        path = folder / f"invest-tx-1m-{t}.json"
        rows = [dict(time=t+i*60000, open=None) for i in range(4)]
        payload = {k: [] for k in w.tx.NAMES}
        payload["iv"] = rows
        path.write_text(json.dumps(payload))
        with closing(w.open_queue()) as q, patch.object(w, "connection") as conn:
            _, sig, _ = next(w.tx_inbox.candidates(q, folder))
            conn.execute.side_effect = [[(t,), (t+60000,)],
                                        [(t,"iv",rows[0]), (t+60000,"iv",dict(rows[1],open=1))]]
            w.tx_cleanup.compact(conn, path, sig, w.MAX_BYTES, t+120000)
            self.assertEqual(json.loads(path.read_bytes())["iv"], rows[1:3])
            archive, = (folder/"outside").glob("*.json")
            self.assertEqual(json.loads(archive.read_bytes())["iv"], rows[3:])

    def test_cleanup_verified_only(self):
        folder = w.tx_inbox.FOLDER
        folder.mkdir()
        now = 1800000000
        t = 1700000040000
        row = dict(time=t, open=None)
        payload = {k: [] for k in w.tx.NAMES}
        payload["iv"] = [row]
        paths = [folder / f"invest-tx-1m-{t+i}.json" for i in range(6)]
        with closing(w.open_queue()) as q, patch.object(w, "connection") as connect:
            for i, path in enumerate(paths):
                path.write_text(json.dumps(payload))
                os.utime(path, (1, 1))
            for path, sig, _ in w.tx_inbox.candidates(q, folder):
                i = paths.index(path)
                if i == 5:
                    continue
                q.execute("INSERT INTO deliveries VALUES(?,?,?,?,?)",
                          (path.name, sig, now if i==1 else 1, "rejected" if i==2 else "cached", ""))
            paths[3].write_text("changed")
            connect.return_value.__enter__.return_value.execute.side_effect = [
                [], [(t,)], [(t,"iv",row)], [(t,)], [(t,"iv",dict(time=t,open=1))],
                [(t,)], [(t,"iv",row)]]
            w.tx_cleanup.prune(q, connect, now, w.MAX_BYTES)
            self.assertFalse(paths[0].exists())
            self.assertFalse(paths[1].exists())  # Received this second.
            self.assertTrue(all(p.exists() for p in paths[2:]))
            w.tx_cleanup.prune(q, connect, now+86400, w.MAX_BYTES)
            connect.assert_called_once()

    def test_cleanup_incomplete(self):
        payload = {k: [] for k in w.tx.NAMES}
        payload["iv"] = [dict(time=1700000040000, open=1)]
        with patch.object(w, "connection") as connect:
            connect.execute.return_value = []
            self.assertFalse(w.tx_cleanup.verified(connect, payload))

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        for override in (patch.object(w, "QUEUE", root / "work.sqlite3"),
                         patch.object(w.tx_inbox, "FOLDER", root / "manual"),
                         patch.object(w.tx, "ROOT", root)):
            override.start()
            self.addCleanup(override.stop)

    def test_one_click(self):
        folder = w.tx_inbox.FOLDER
        folder.mkdir()
        path = folder.parent / "invest-tx-inbox-1700000000000.json"
        manual = folder.parent / "invest-tx-1m-1700000000000.json"
        manual.write_text("manual")
        path.write_text("batch")
        (folder / manual.name).write_text("original")
        with closing(w.open_queue()) as q:
            self.assertTrue(w.tx_inbox.pending(q, folder))
            w.tx_inbox.collect(folder, 6)
            self.assertTrue(path.exists())
            os.utime(path, (1, 1))
            w.tx_inbox.collect(folder, 6)
            self.assertFalse(path.exists())
            self.assertTrue(manual.exists())
            self.assertEqual((folder / manual.name).read_text(), "original")
            self.assertEqual(sorted(p.read_text() for p, _, _ in w.tx_inbox.candidates(q, folder)),
                             ["batch", "original"])

    def test_capture_plan(self):
        days = [date(2026,12,d) for d in (18,21,22,23)]
        windows = w.tx.sessions(days[1],days[0])
        t = min(w.tx.expected_minutes(windows))
        payload = {k:[] for k in w.tx.NAMES}
        payload["iv"] = [dict(time=t,open=None,volume=2),dict(time=t+60000,open=1)]
        report,_,_ = w.tx.prepare(windows,payload,root=w.tx.ROOT)
        plan = w.capture_plan(days,{days[2]}, {str(days[1]):report})
        self.assertEqual(len(plan["sessions"]),4)
        self.assertEqual(plan["sessions"][0],[t,t+839*60000])
        self.assertNotIn("iv",plan["gaps"])
        self.assertEqual(set(plan["gaps"]),set(w.tx.ACTIVE))
        self.assertEqual(plan["gaps"]["TX1"][0][0],t)
        self.assertEqual(w.capture_plan(days,set(),{})["sessions"],[])

    def test_core_cleanup(self):
        t = 1700000040000
        raw = dict(time=t,open=1)
        payload = {k:[] for k in w.tx.NAMES}
        payload["trade_info"]=[raw]
        payload["iv"]=[raw]
        with patch.object(w, "connection") as conn:
            conn.execute.side_effect = [[],[(t,{"trade_info":raw})]]
            keep, _, removed = w.tx_cleanup.partition(conn,payload,t,["2023-11-15"])
            self.assertEqual(removed,1)
            self.assertEqual(keep["iv"],[raw])

    def test_core_coverage(self):
        windows = w.tx.sessions(date(2026,12,21),date(2026,12,18))
        sources = {(t,k):dict(time=t,open=2,high=3,low=1,close=1,volume=0)
                   for t in w.tx.expected_minutes(windows) for k in w.tx_core.KEYS}
        raw = sources[min(w.tx.expected_minutes(windows)), "trade_info"]
        raw["low"] = None
        self.assertEqual(len(w.tx_core.records(windows,sources)),1140)
        del raw["low"]
        with self.assertRaises(ValueError):
            w.tx_core.records(windows,sources)
        items = {k:dict(gaps={n:dict(count=int(n=="iv")) for n in w.tx.NAMES})
                 for k in ("a","b","c","d")}
        items["d"]["gaps"]["TX1"]["count"]=1
        self.assertEqual(w.tx_core.classify(items,{"b":1},{"c"}),["a"])
        self.assertEqual([v["core"] for v in items.values()],["ready","review","stored","partial"])

    def test_recent_priority(self):
        target = date(2026, 7, 20)
        gaps = {k: {"count": 0} for k in w.tx_core.KEYS}
        items = {str(date(2026, 7, d)): dict(state=state, gaps=gaps)
                 for d, state in [(20, "ready"), (21, "ready"), (22, "review"),
                                  (23, "partial"), (24, "ready"), (27, "review")]}
        index = dict(items=items, core_conflicts={"2026-07-27": 1})
        order = []
        with closing(w.open_queue()) as q, patch.object(w, "connection"), \
                patch.object(w.tx, "batch_connections"), patch.object(w, "store_ready") as store, \
                patch.object(w.tx_core, "store_days") as core:
            store.side_effect = lambda q, idx, keys, *args: order.extend(keys)
            core.side_effect = lambda q, subset, *args: order.extend(subset["items"])
            self.assertEqual(w.store_recent(q, index, target, 3), 3)
            self.assertEqual(order, ["2026-07-24", "2026-07-23", "2026-07-22"])
            self.assertEqual(items["2026-07-27"]["core"], "review")
            self.assertIsNone(w.pending_progress())
            w.event(q, "pending")
            before = w.pending_progress()
            w.event(q, "pending")
            self.assertEqual(before, w.pending_progress())
            w.event(q, "core_ok")
            w.event(q, "pending")
            self.assertNotEqual(before, w.pending_progress())

    def test_priority_shares_cursor_budget_and_rechecks_on_delivery(self):
        end, target, previous = date(2026, 7, 27), date(2026, 7, 21), date(2026, 7, 20)
        report = dict(ready=True, previous=previous, fingerprint="ok",
                      night=840, day=300, gaps={}, audit={})
        with closing(w.open_queue()) as q, patch.object(w, "latest_closed", return_value=end), \
                patch.object(w, "connection") as connect, patch.object(w, "inspect_history"), \
                patch.object(w, "import_ready", side_effect=[3, 4]) as recent, \
                patch.object(w.tx, "process", return_value=report) as process, \
                patch.object(w, "conflict_days", return_value={}), patch.object(w, "confirm") as confirm:
            reader = connect.return_value.__enter__.return_value
            reader.execute.return_value.fetchone.side_effect = [(target, end), (0,), (previous, end), (0,)]
            w.run_local(q, tick=True)
            recent.assert_called_once_with(q, target, 4, False, recent=True)
            confirm.assert_called_once_with(q, target, previous, reader)
            self.assertEqual(w.get(q, "status"), "pending")
            self.assertEqual(w.get(q, "recent_checked"), str(end))
            q.execute("INSERT INTO inbox VALUES('fresh',1,NULL)")
            process.reset_mock()
            w.run_local(q, tick=True)
            recent.assert_called_with(q, previous, 4, False, recent=True)
            process.assert_not_called()
            self.assertIsNone(w.get(q, "recent_checked"))
            self.assertEqual(w.get(q, "target"), str(previous))

    def test_timer_backlog(self):
        folder = w.tx_inbox.FOLDER
        folder.mkdir()
        with closing(w.open_queue()) as q:
            for i in range(25):
                path = folder.parent / f"invest-tx-inbox-{1700000000000+i}.json"
                path.write_text(json.dumps(dict.fromkeys(w.tx.NAMES, [])))
                os.utime(path, (1,1))
            w.scan(q,folder,24)
            self.assertTrue(w.stable_backlog(q))
            self.assertEqual(q.execute("SELECT count(*) FROM deliveries").fetchone()[0],24)
            w.scan(q,folder,24)
            self.assertFalse(w.stable_backlog(q))

    def test_drain_limits(self):
        with patch.object(w.time, "sleep"), patch.object(w, "run") as work:
            work.side_effect = ["pending", "pending", "need_capture"]
            self.assertEqual(w.drain(), "need_capture")
            self.assertEqual(work.call_count, 3)
            work.reset_mock()
            work.side_effect = None
            work.return_value = "pending"
            self.assertEqual(w.drain(), "pending")
            self.assertEqual(work.call_count, 10)
            work.reset_mock()
            with patch.object(w.time, "monotonic", side_effect=[0, 91]):
                self.assertEqual(w.drain(), "pending")
                self.assertEqual(work.call_count, 1)

    def test_sparse_import_resumes_and_respects_limit(self):
        days = [date(2026, 7, d) for d in (20, 21, 22, 23, 24, 27)]
        items = {str(d): dict(previous=str(p), state="ready", fingerprint="ok")
                 for p, d in zip(days, days[1:])}
        with closing(w.open_queue()) as q, patch.object(w, "connection") as connect, \
                patch.object(w.tx, "batch_connections") as pool, \
                patch.object(w, "inventory", return_value=dict(items=items)), \
                patch.object(w.tx, "process") as process, patch.object(w, "readback", return_value="ok") as read:
            connect.return_value.__enter__.return_value.execute.return_value = [(days[0],)]
            w.put(q, "ahead_inflight", [str(days[0]), "2026-07-17"])
            w.put(q, "target", str(days[-1]))
            self.assertTrue(w.import_ready(q, days[-1], 3, False))
            pool.assert_called_once()
            self.assertTrue(all(call.kwargs["batch"] is pool.return_value.__enter__.return_value
                                for call in process.call_args_list))
            self.assertEqual(read.call_count, 4)
            self.assertEqual([call.args[0] for call in process.call_args_list], days[4:1:-1])
            self.assertTrue(all(call.kwargs["ahead"] for call in process.call_args_list))
            self.assertFalse(w.import_ready(q, days[-1], 4, False))
            self.assertEqual(list(items), [str(days[-1])])
            self.assertEqual(w.get(q, "target"), str(days[-1]))
            self.assertIsNone(w.get(q, "ahead_inflight"))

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
        self.assertEqual(len(list(w.tx.cached(w.QUEUE.parent))), len(w.tx.NAMES))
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

    def test_manual_queue_and_network_gate(self):
        folder = w.tx_inbox.FOLDER
        folder.mkdir()
        path = folder / "invest-tx-1m-1700000000000.json"
        payload = {name: [] for name in w.tx.NAMES}
        payload["iv"].append({"time": 1700000040000, "open": None})
        path.write_text(json.dumps(payload))
        (folder / "unrelated.json").write_text("not a market file")
        (folder / (path.name + ".crdownload")).write_bytes(b"{")
        with closing(w.open_queue()) as q:
            w.put(q, "target", "2026-11-25")
            w.event(q, "need_capture")
            self.assertEqual(w.claim(), "skip")
            w.scan(q, folder)
            self.assertEqual(w.status()["waiting"], 1)
            os.utime(path, (1, 1))
            w.put(q, "capture_status", "started")
            w.scan(q, folder)
            self.assertEqual(w.get(q, "capture_status"), "received")
            self.assertEqual(w.status()["waiting"], 0)
            self.assertEqual(w.status()["queued"], 1)
            self.assertEqual(w.claim(), "skip")
            other = folder / path.name.replace(".json", " (1).json")
            other.write_bytes(path.read_bytes())
            os.utime(other, (1, 1))
            w.scan(q, folder)
            self.assertEqual(w.status()["deliveries"][0]["status"], "duplicate")
            payload["iv"][0]["open"] = 5
            path.write_text(json.dumps(payload))
            os.utime(path, (2, 2))
            w.scan(q, folder)
            self.assertEqual(w.status()["deliveries"][0]["status"], "isolated")
            self.assertEqual(len(list((w.tx.ROOT / "offline").glob("*.json"))), 1)

    def test_conflict_trading_days(self):
        from datetime import datetime
        with closing(w.open_queue()) as q:
            for i, stamp in enumerate(["2026-12-18 13:44", "2026-12-18 15:00",
                                       "2026-12-19 04:59", "2026-12-19 05:00"]):
                t = int(datetime.fromisoformat(stamp).replace(tzinfo=w.TAIPEI).timestamp()*1000)
                q.execute("INSERT INTO quarantine VALUES(?,?,?,?,?,?,?)",(str(i),"opof",t,"","{}","{}",0))
            self.assertEqual(w.conflict_days(q,[date(2026,12,18),date(2026,12,21)]),
                             {"2026-12-18":1, "2026-12-21":2})

    def test_retired_source_does_not_hide_active_conflict(self):
        days = [date(2026,12,23), date(2026,12,24)]
        t = int(w.datetime(2026,12,24,9,4,tzinfo=w.TAIPEI).timestamp()*1000)
        with closing(w.open_queue()) as q:
            for series in ("iv","TX1"):
                q.execute("INSERT INTO quarantine VALUES(?,?,?,?,?,?,?)",
                          ("one",series,t,"數值衝突","{}","{}",0))
                self.assertEqual(w.conflict_days(q,days), {} if series=="iv" else {str(days[1]):1})
            self.assertEqual(q.execute("SELECT count(*) FROM quarantine").fetchone()[0],2)

    def test_minor_grading_requires_archive_and_matching_cache(self):
        days = [date(2026,12,23), date(2026,12,24)]
        t = int(w.datetime(2026,12,24,9,4,tzinfo=w.TAIPEI).timestamp()*1000)
        a = dict(time=t, open=10, low=8, high=2, close=60, volume=50)
        b = dict(a, open=12, low=10, volume=48)
        k = "bs_indicator_acc"
        key = str(days[1])
        self.assertTrue(w.minor_change(k,a,b))
        self.assertFalse(w.minor_change("TX1",a,b))
        self.assertFalse(w.minor_change(k,a,dict(b,low=None)))
        self.assertFalse(w.minor_change(k,a,dict(b,open=13,low=11,volume=47)))
        self.assertFalse(w.minor_change(k,dict(a,open=1999),dict(b,open=2001)))
        self.assertFalse(w.minor_change("opmf_acc",a,dict(a,open=11,volume=51)))
        with closing(w.open_queue()) as q, patch.object(w.tx,"prepare") as prepare:
            q.execute("INSERT INTO quarantine VALUES(?,?,?,?,?,?,?)",
                      ("one",k,t,"數值衝突",json.dumps(a),json.dumps(b),0))
            self.assertIn(key,w.conflict_days(q,days))
            w.archive_conflicts(q)
            prepare.return_value = (dict(ready=True,fingerprint="sig"),{(t,k):b},{})
            self.assertIn(key,w.conflict_days(q,days))
            prepare.return_value[1][t,k] = a
            grades, blocked, core = w.grade_conflicts(q,days)
            self.assertEqual((grades[key]["level"],blocked,core),("minor",{},{}))
            q.execute("INSERT INTO quarantine VALUES(?,?,?,?,?,?,?)",
                      ("two",k,t,"數值衝突",json.dumps(a),json.dumps(b),0))
            self.assertEqual(w.conflict_days(q,days,True),{key:2})

    def test_quarantine_and_fill(self):
        t = 1700000040000
        payload = {n: [dict(time=t, open=2, high=3, low=1, close=1, volume=0)] for n in w.tx.NAMES}
        first = {**payload, "opof": []}
        mixed = {**payload, "TX1": [dict(payload["TX1"][0], close=3)]}
        mixed["opof"] = [dict(payload["opof"][0], low=None)]
        with closing(w.open_queue()) as q:
            self.assertEqual(w.ingest(q, first), "cached")
            self.assertEqual(w.ingest(q, mixed), "isolated")
            stats = w.tx_intake.summary(q)
            self.assertEqual((stats["added"], stats["filled"], stats["duplicates"], stats["conflicts"]), (6,1,4,1))
            self.assertEqual(w.ingest(q, mixed), "isolated")
            self.assertEqual(w.tx_intake.summary(q)["isolated_total"], 1)
            values = {n: row for n,rows in w.tx.cached(w.tx.ROOT) for row in rows}
            self.assertEqual(values["TX1"]["close"],1)
            self.assertIsNone(values["opof"]["low"])

    def test_conflict_query(self):
        from tx_view import query_conflicts
        t = int(w.datetime(2026,12,18,16,tzinfo=w.TAIPEI).timestamp()*1000)
        with closing(w.open_queue()) as q:
            w.put(q,"inventory",dict(days=["2026-12-18","2026-12-21"]))
            for i in range(51):
                q.execute("INSERT INTO quarantine VALUES(?,?,?,?,?,?,?)",
                          ("batch","iv",t+i*60000,"檔內衝突",'{"volume":1.1,"open":null}',
                           '{"volume":1.3,"open":0,"low":1}',1))
            q.execute("INSERT INTO conflict_extra VALUES(?,?,?,?,?)",
                      ("batch","iv",t,0,'{"volume":0.8,"open":null}'))
            r = query_conflicts(q,"2026-12-21","iv")
            self.assertEqual((r["total"],len(r["rows"]),r["pages"]), (52,50,2))
            self.assertEqual([row["delta"] for row in r["rows"][:2]], ["0.2","-0.3"])
            self.assertEqual(len(query_conflicts(q,indicator="iv",page=2)["rows"]),2)
            atm = query_conflicts(q,indicator="atm")["rows"][0]
            self.assertEqual((atm["original"],atm["later"],atm["delta"]),("Null","0",None))
            self.assertEqual(query_conflicts(q,indicator="raw")["rows"][0]["original"],"缺欄")
            self.assertEqual(query_conflicts(q,indicator="TX1")["total"],0)

    def test_archive_versions(self):
        t = 1700000040000
        path = w.QUEUE.parent / f"invest-tx-1m-{t}.json"
        raw = {n: [] for n in w.tx.NAMES}
        raw["iv"] = [dict(time=t, open=x, volume=None) for x in (4,5,6)]
        path.write_text(json.dumps(raw))
        with closing(w.open_queue()) as q:
            self.assertEqual(w.receive(q,path), "isolated")
            self.assertTrue(w.stable_backlog(q))
            with patch("tx_archive.store",side_effect=OSError):
                with self.assertRaises(OSError):
                    w.archive_conflicts(q)
            self.assertIsNone(w.get(q,"archive_progress"))
            w.archive_conflicts(q)
            w.receive(q,path)
            w.archive_conflicts(q)
            self.assertFalse(w.stable_backlog(q))
            archive, = (w.tx.ROOT/"conflict_archive").glob("*/*.json")
            record, = json.loads(archive.read_bytes())["records"]
            self.assertEqual(record["file"],path.name)
            self.assertEqual([record["baseline"],*record["alternatives"]],raw["iv"])
            self.assertEqual(w.get(q,"archive_progress")["rows"],1)
            w.put(q,"archive_progress",{})
            archive.write_bytes(b"corrupt")
            with self.assertRaises(OSError):
                w.archive_conflicts(q)
            self.assertEqual(archive.read_bytes(),b"corrupt")

    def test_conflict_inside_file(self):
        t = 1700000040000
        folder = w.tx_inbox.FOLDER
        folder.mkdir()
        path = folder / f"invest-tx-1m-{t}.json"
        raw = {n: [] for n in w.tx.NAMES}
        raw["opof"] = [dict(time=t, low=1),dict(time=t, low=2),dict(time=t+60000,low=3)]
        path.write_text(json.dumps(raw))
        os.utime(path,(1,1))
        with closing(w.open_queue()) as q:
            w.scan(q,folder)
            w.scan(q,folder)
            stats = w.tx_intake.summary(q)
            self.assertEqual((stats["files"],stats["isolated_total"],stats["added"]),(1,1,1))
            self.assertEqual([r["low"] for k,g in w.tx.cached(w.tx.ROOT) for r in g],[3])

    def test_bad_file_does_not_stop_next(self):
        folder = w.tx_inbox.FOLDER
        folder.mkdir()
        payload = {name: [] for name in w.tx.NAMES}
        payload["opof"] = [{"time": 1700000040000, "low": 1}]
        for i, body in enumerate(["{", json.dumps(payload)]):
            path = folder / f"invest-tx-1m-170000000000{i}.json"
            path.write_text(body)
            os.utime(path, (1, 1))
        with closing(w.open_queue()) as q:
            w.scan(q, folder)
        self.assertEqual([e["status"] for e in w.status()["deliveries"]], ["cached", "rejected"])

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

    def test_month_stops_at_complete_day(self):
        with closing(w.open_queue()) as q:
            w.put(q, "target", "2026-11-25")
            w.put(q, "month", dict(prior="2026-11-20", days=["2026-11-23","2026-11-24","2026-11-25"]))
            self.assertEqual(w.capture_window(q), "2026-11-25 earliest 2026-11-20 15:00")
            times=w.tx.expected_minutes(w.tx.sessions(date(2026,11,24),date(2026,11,23)))
            rows=[dict(time=t,open=1,close=1,high=1,low=1,volume=1) for t in times]
            w.tx.store(w.tx.ROOT, dict.fromkeys(w.tx.NAMES, rows))
            self.assertEqual(w.capture_window(q), "2026-11-25 earliest 2026-11-24 15:00")

    def test_index_detects_corruption(self):
        root = w.QUEUE.parent
        w.tx.store(root, {"iv": [{"time": 1700000040000}]})
        list(w.tx.cached(root))
        next((root / "offline").glob("*.json")).write_bytes(b"{}")
        with self.assertRaises(ValueError):
            list(w.tx.cached(root))
