"""Offline worker tests. Run from code/ with python -m unittest discover -s tests -p test_ac_schedule.py."""
import importlib.util
import ctypes
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import common
from common import ac_power


class SystemPowerTests(unittest.TestCase):
    def test_windows_status(self):
        with patch.object(ctypes, "windll", create=True) as dll:
            for status, ok, expected in [(1, 1, True), (0, 1, False),
                                         (255, 1, False), (1, 0, False)]:
                def read_status(pointer):
                    ctypes.cast(pointer, ctypes.POINTER(ctypes.c_ubyte))[0] = status
                    return ok
                dll.kernel32.GetSystemPowerStatus.side_effect = read_status
                self.assertEqual(ac_power.plugged_in(), expected)


class PowerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        spec = importlib.util.spec_from_file_location(
            "isolated_worker", Path(__file__).resolve().parents[1] / "dashboard/report_updater.py")
        self.worker = w = importlib.util.module_from_spec(spec)
        with patch.object(common, "db", Mock(spec=[]), create=True):
            spec.loader.exec_module(w)
        w._PROGRESS = Path(tmp.name) / "job.json"
        self.online = True
        self.enterContext(patch.object(ac_power, "plugged_in", lambda: self.online))
        w._mark_refresh = Mock(side_effect=lambda *args: ac_power.checkpoint())
        w._run_module = Mock(return_value=(1, {}))
        self.now = 1800000000
        w.time = Mock(time=lambda: self.now, perf_counter=lambda: 0)

    def run_job(self, modules=None, automatic=True, dispatch_id=None):
        w = self.worker
        result = w.start_report_update(modules, automatic=automatic, force=True, dispatch_id=dispatch_id)
        self.assertTrue(w._LOCK.acquire(timeout=3))
        w._LOCK.release()
        return w.get_report_update_status() if result["step"] not in ("idle", "paused") else result

    def test_resume_retains_dispatch_id(self):
        w = self.worker
        def turn_off(*args, **kwargs):
            self.online = False
            return 2, {}
        w._run_module.side_effect = turn_off
        done = w._PROGRESS.with_suffix(".completed.json")
        self.assertEqual(self.run_job(["taiex_report"], dispatch_id="c"*32)["step"], "paused")
        self.assertFalse(done.exists())
        self.online = True
        self.assertEqual(self.run_job()["step"], "completed")
        receipt = json.loads(done.read_text())
        self.assertEqual(receipt["dispatch_id"], "c"*32)
        self.assertEqual(receipt["completed"], ["taiex_report"])
        self.assertFalse(w._PROGRESS.exists())
        self.assertEqual(w._run_module.call_count, 1)

    def test_offline_manual_and_idle(self):
        w = self.worker
        self.online = False
        self.assertEqual(self.run_job(["taiex_report"])["step"], "paused")
        w._run_module.assert_not_called()
        self.assertEqual(self.run_job(["taiex_report"], False)["step"], "completed")
        self.assertFalse(w._PROGRESS.exists())
        self.online = True
        self.assertEqual(self.run_job()["step"], "idle")

    def test_transaction_and_resume(self):
        w = self.worker
        events = []

        def transaction(module, **kwargs):
            ac_power.checkpoint()
            events.append(module)
            if module == "futures_kbar":
                self.online = False
            events.append("commit")
            return 1, {}

        w._run_module.side_effect = transaction
        self.assertEqual(self.run_job(["futures_report", "futures_kbar"])["step"], "paused")
        self.assertEqual(events, ["futures_kbar", "commit"])
        self.assertEqual(json.loads(w._PROGRESS.read_text())["completed"], ["futures_kbar"])
        self.online = True
        self.assertEqual(self.run_job()["step"], "completed")
        self.assertEqual(events, ["futures_kbar", "commit", "futures_report", "commit"])
        self.assertEqual([c.args[0] for c in w._mark_refresh.call_args_list],
                         ["futures_kbar", "futures_report"])
        self.assertFalse(w._PROGRESS.exists())

    def test_backoff_persistent_limit_and_manual_recovery(self):
        w = self.worker
        w._run_module.side_effect = RuntimeError("跨日稽核失敗：報表日=2026-12-18")
        result = self.run_job(["futures_report"])
        for n, minutes in enumerate((30, 60, 120, 240), 1):
            self.assertEqual(result["step"], "cooldown")
            self.assertEqual(result["failure_count"], n)
            self.now += minutes * 60 - 1
            w._STATE.clear()  # Only the on-disk checkpoint survives restart.
            self.assertEqual(self.run_job(["futures_report"])["step"], "cooldown")
            self.assertEqual(w._run_module.call_count, n)
            self.now += 1
            result = self.run_job()
        self.assertEqual(result["step"], "retry_limit")
        self.now += 86400
        self.assertEqual(self.run_job()["step"], "retry_limit")
        self.assertEqual(w._run_module.call_count, 5)
        w._run_module.side_effect = None
        self.online = False
        self.assertEqual(self.run_job(["taiex_report"], False)["step"], "completed")
        self.assertTrue(w._PROGRESS.exists())
        self.assertEqual(self.run_job(["futures_report"], False)["step"], "completed")
        self.assertFalse(w._PROGRESS.exists())

    def test_audit_retries_bars_only_when_due(self):
        w = self.worker
        w._run_module.side_effect = [(1, {}), RuntimeError("跨日稽核失敗：缺少夜盤轉折支撐"), (1, {}), (1, {})]
        self.assertEqual(self.run_job(["futures_report", "futures_kbar"])["step"], "cooldown")
        self.assertEqual(self.run_job()["step"], "cooldown")
        self.assertEqual(w._run_module.call_count, 2)
        self.now += 1800
        self.assertEqual(self.run_job()["step"], "completed")
        self.assertEqual([c.args[0] for c in w._run_module.call_args_list],
                         ["futures_kbar", "futures_report"] * 2)

    def test_fresh_report_must_follow_new_bars(self):
        w = self.worker
        w._is_fresh = lambda m: m == "futures_report"
        w.start_report_update(["futures_report", "futures_kbar"], automatic=True)
        self.assertTrue(w._LOCK.acquire(timeout=3))
        w._LOCK.release()
        self.assertEqual([c.args[0] for c in w._run_module.call_args_list],
                         ["futures_kbar", "futures_report"])

    def test_institutional_gap_does_not_replay_completed_minutes(self):
        w = self.worker
        w._run_module.side_effect = [(1, {}), RuntimeError("跨日稽核失敗：缺少夜法人多單量"), (1, {})]
        self.run_job(["futures_report", "futures_kbar"])
        self.now += 1800
        self.assertEqual(self.run_job()["step"], "completed")
        self.assertEqual([c.args[0] for c in w._run_module.call_args_list],
                         ["futures_kbar", "futures_report", "futures_report"])

    def test_new_error_and_power_pause(self):
        w = self.worker
        w._run_module.side_effect = [RuntimeError("A"), ac_power.PowerPause(),
                                     RuntimeError("B"), (1, {})]
        self.run_job(["futures_report"])
        self.now += 1800
        self.assertEqual(self.run_job()["step"], "paused")
        self.assertEqual(self.run_job()["failure_count"], 1)
        self.now += 1800
        self.assertEqual(self.run_job()["step"], "completed")

    def test_stop_before_new_connection(self):
        w = self.worker
        def interrupted(*args, **kwargs):
            self.online = False
            ac_power.checkpoint()
            self.fail("unexpected second transaction")
        w._run_module.side_effect = interrupted
        self.assertEqual(self.run_job(["taiex_report"])["step"], "paused")
        self.assertEqual(json.loads(w._PROGRESS.read_text())["completed"], [])
        self.online = True
        w._run_module.side_effect = None
        self.assertEqual(self.run_job()["step"], "completed")

    def test_lock(self):
        w = self.worker
        with w._LOCK:
            w.start_report_update(["taiex_report"], automatic=True)
        w._run_module.assert_not_called()
