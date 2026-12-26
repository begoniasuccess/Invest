import unittest
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import daily_worker as w


class Worker(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(w, "ROOT", root))
        self.enterContext(patch.object(w, "JOB", root / "automatic-report.json"))
        self.enterContext(patch.object(w.log, "ROOT", root / "daily-center"))
        self.ac = self.enterContext(patch.object(w.ac_power, "plugged_in", return_value=True))
        self.status = self.enterContext(patch.object(w, "status", return_value={"running": False}))
        self.api = self.enterContext(patch.object(w, "request"))
        self.stamp = datetime(2026, 12, 15, 6, tzinfo=w.log.TZ)
        w.save(root / "sessions/2026-12-14.json", {})

    def test_ac(self):
        self.ac.return_value = False
        with self.assertRaises(w.ac_power.PowerPause):
            w.tick(self.stamp)
        self.status.assert_not_called()

    def test_calendar(self):
        self.assertFalse(w.plan(self.stamp.replace(day=14, hour=15)))
        self.assertEqual(list(w.plan(self.stamp.replace(day=14, hour=16))), ["2026-12-14-market"])
        w.log.record("2026-12-14", "holiday", "skip", "休市")
        self.assertEqual(w.tick(self.stamp), "idle")
        self.status.assert_not_called()

    def test_limits(self):
        for when, result in [(None, "retry_limit"), (self.stamp.timestamp()+1, "cooldown")]:
            w.save(w.JOB, {"retry": {"next_at": when}})
            self.assertEqual(w.tick(self.stamp), result)
        self.status.assert_not_called()

    def test_resume(self):
        w.save(w.JOB, {"retry": {"next_at": self.stamp.timestamp()}})
        self.api.return_value = {"step": "paused"}
        self.assertEqual(w.tick(self.stamp), "paused")
        self.api.assert_called_once_with(None)

    def test_busy(self):
        self.status.return_value = {"running": True}
        self.assertEqual(w.tick(self.stamp), "busy")
        self.api.assert_not_called()

    def test_power_return_after_success(self):
        w.save(w.ROOT / "active.json", {"started_at": "saved", "work": w.plan(self.stamp)})
        self.status.return_value = dict(running=False, automatic=True, started_at="saved",
                                        step="completed", completed_modules=w.MARKET + w.US,
                                        skipped_modules=[])
        self.assertEqual(w.tick(self.stamp), "recovered")
        self.assertEqual(w.tick(self.stamp), "idle")
        self.api.assert_not_called()

    def test_no_shared_module_during_cooldown(self):
        w.save(w.ROOT / "receipts/2026-12-14-night.json",
               {"completed": w.US, "after": self.stamp.timestamp()+100})
        planned = w.plan(self.stamp)
        self.assertFalse(set(w.PAIR).intersection(planned["2026-12-14-market"]))

    def test_only_needed(self):
        w.log.record("2026-12-14", "market", "done", "完成")
        w.save(w.ROOT / "receipts/2026-12-14-night.json", {"completed": w.US})
        self.api.side_effect = [{"step":"starting"}, dict(automatic=True, running=False,
            step="completed", completed_modules=w.PAIR, skipped_modules=[])]
        self.assertEqual(w.tick(self.stamp), "completed")
        payload = self.api.call_args_list[0].args[0].copy()
        self.assertRegex(payload.pop("dispatch_id"), r"^[0-9a-f]{32}$")
        self.assertEqual(payload, dict(modules=w.PAIR, force=False))
        self.assertEqual(w.tick(self.stamp), "idle")
        self.assertNotIn("night", w.log.summary(self.stamp.date().replace(day=14))[0])

    def test_catchup(self):
        self.api.return_value = {"step": "cooldown"}
        w.tick(self.stamp)
        modules = self.api.call_args.args[0]["modules"]
        self.assertEqual(len(set(modules)), len(modules))
        self.assertLess(modules.index("futures_kbar"), modules.index("futures_report"))

    def test_restart_with_durable_completion(self):
        w.save(w.ROOT / "active.json", {"dispatch_id": "a"*32, "work": w.plan(self.stamp)})
        w.save(w.JOB.with_suffix(".completed.json"), dict(dispatch_id="a"*32,
               completed=w.MARKET, skipped=w.US))
        self.assertEqual(w.tick(self.stamp), "recovered")
        self.assertEqual(w.tick(self.stamp), "idle")
        self.status.assert_not_called()
        self.api.assert_not_called()

    def test_old_completion_cannot_clear_new_work(self):
        w.save(w.ROOT / "active.json", {"dispatch_id": "b"*32, "work": w.plan(self.stamp)})
        w.save(w.JOB.with_suffix(".completed.json"), dict(dispatch_id="a"*32,
               completed=w.MARKET, skipped=w.US))
        self.status.return_value = {"running": True}
        self.assertEqual(w.tick(self.stamp), "busy")
        self.assertTrue(w.plan(self.stamp))

    def test_incomplete_audit_backoff(self):
        day = "2026-12-14"
        receipt = w.ROOT / "receipts" / (day + "-night.json")
        w.log.record(day, "market", "done", "完成")
        for count, delay in enumerate((30, 60, 120, 240, None), 1):
            w.save(receipt, dict(w.read(receipt), completed=w.US + w.PAIR))
            w.missing(day, "night", *w.PAIR)
            stored = w.read(receipt)
            self.assertEqual(stored["attempts"]["futures_report"], count)
            self.assertEqual(stored["limited"], delay is None)
            if delay:
                self.assertAlmostEqual(stored["after"] - w.log.now().timestamp(), delay*60, delta=2)
            self.assertFalse(w.plan(self.stamp))

    def test_limit_does_not_launch_service(self):
        w.log.record("2026-12-14", "night", "done", "完成")
        w.save(w.ROOT / "receipts/2026-12-14-market.json", {"limited": True})
        self.assertEqual(w.tick(self.stamp), "idle")
        self.status.assert_not_called()

    def test_calendar_rollover(self):
        w.register(self.stamp.replace(day=26).date())
        self.assertEqual(sorted(p.stem[-2:] for p in w.ROOT.glob("sessions/*.json")),
                         ["14", "21", "22", "23", "24", "28"])
        w.register(self.stamp.replace(day=31).date())
        self.assertTrue((w.ROOT / "sessions/2027-01-04.json").exists())
        self.assertFalse((w.ROOT / "sessions/2027-01-01.json").exists())

    def test_limit_isolated(self):
        w.save(w.ROOT / "active.json", dict(dispatch_id="x", work={"2026-12-14-night": w.US+w.PAIR}))
        w.save(w.JOB, dict(dispatch_id="x", completed=w.US, skipped=[],
                           retry=dict(next_at=None, module="futures_report")))
        self.assertEqual(w.tick(self.stamp), "retry_limit")
        self.assertFalse(w.JOB.exists())
        self.assertEqual(w.plan(self.stamp), {"2026-12-14-market": w.MARKET})
        self.assertEqual(len(list(w.ROOT.glob("failed/*/automatic-report.json"))), 1)

    def test_only_missing_margin(self):
        bars = [{"time": self.stamp.replace(day=14, hour=13, minute=30).timestamp(), "close": 10}]
        rows = [{"日期": "2026-12-14", "日盤收": 10, "收盤價": 10, "買超_融資_億": 0}]
        path = w.ROOT / "receipts/2026-12-14-market.json"
        w.save(path, {"completed": w.MARKET})
        with patch.object(w, "query", side_effect=[dict(rows=rows), dict(rows=rows),
                          dict(rows=[]), dict(bars=bars), dict(bars=bars)]):
            w.audit_one()
        self.assertEqual(set(w.MARKET)-set(w.read(path)["completed"]), {"tw_margin_maintenance"})
