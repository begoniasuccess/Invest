import tempfile
import unittest
from datetime import date
from pathlib import Path

from tx_offline import clean, NAMES, expected_minutes, prepare, sessions


class OfflineTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.windows = sessions(date(2020, 1, 6), date(2020, 1, 3))
        self.stamps = sorted(expected_minutes(self.windows))

    def sample(self, times):
        return {name: [dict(time=t, open=1, high=2, low=0, close=1, volume=1)
                       for t in times] for name in NAMES}

    def check(self, payload=None):
        return prepare(self.windows, payload, self.root)[0]

    def test_legacy_money_ignored_but_order_flow_preserved(self):
        data = self.sample(self.stamps[:1])
        data["opmf_acc"] = [{"time": self.stamps[0], "low": 77}]
        result = clean(data, self.stamps[0])
        self.assertNotIn("opmf_acc", result)
        self.assertEqual(result["opof"], data["opof"])

    def test_five_sources_ignore_archived_iv(self):
        data = self.sample(self.stamps)
        data.pop("iv")
        report = self.check(data)
        self.assertTrue(report["ready"])
        self.assertEqual(len(report["gaps"]), 5)
        data["iv"] = [dict(time=self.stamps[0], volume=None)]
        self.assertEqual(self.check(data), report)
        data["iv"][0]["volume"] = 7
        self.assertEqual(self.check(data), report)

    def test_merge_and_replay(self):
        partial = self.check(self.sample(self.stamps[840:]))
        self.assertFalse(partial["ready"])
        self.assertEqual(partial["audit"]["missing"]["minutes"], 840)
        night = self.sample(self.stamps[:840])
        night["opof"][0]["low"] = None
        complete = self.check(night)
        self.assertTrue(complete["ready"])
        self.assertEqual(complete["audit"]["nulls"]["minutes"], 1)
        self.assertEqual(self.check(), complete)
        self.assertEqual(self.check(night), complete)
        self.assertEqual(len(list(self.root.rglob("*.json"))), 2)
        night["TX1"][0]["volume"] = 2
        with self.assertRaises(ValueError):
            self.check(night)
        self.assertEqual(self.check(), complete)

    def test_absent_key_is_not_null(self):
        payload = self.sample(self.stamps)
        del payload["opof"][0]["low"]
        report = self.check(payload)
        self.assertFalse(report["ready"])
        self.assertEqual(report["audit"]["source"]["minutes"], 1)
        self.assertTrue(self.check(self.sample(self.stamps[:1]))["ready"])
        self.assertTrue(self.check()["ready"])

    def test_reject_unexpected_fields(self):
        payload = self.sample(self.stamps[:1])
        payload["TX1"][0]["url"] = "ignored"
        with self.assertRaises(ValueError):
            self.check(payload)
        self.assertFalse(list(self.root.rglob("*.json")))

    def test_invalid_ohlc(self):
        payload = self.sample(self.stamps[:1])
        payload["TX1"][0]["high"] = 0
        with self.assertRaises(ValueError):
            self.check(payload)

    def test_holiday_requires_review(self):
        with self.assertRaises(ValueError):
            sessions(date(2026, 10, 23), date(2026, 10, 22))
        with self.assertRaises(ValueError):
            sessions(date(2026, 10, 27), date(2026, 10, 23))
        with self.assertRaises(ValueError):
            sessions(date(2026, 10, 22), date(2026, 10, 19))
        with self.assertRaises(ValueError):
            sessions(date(2020, 1, 7), date(2020, 1, 3))

    def test_verified_closures(self):
        self.assertEqual(sessions(date(2026, 10, 27), date(2026, 10, 22)), [
            ("2026-10-22 15:00", "2026-10-23 05:00"),
            ("2026-10-27 08:45", "2026-10-27 13:45")])
        for month, day, prior in [(10, 12, 8), (2, 23, 11), (9, 29, 24)]:
            windows = sessions(date(2026, month, day), date(2026, month, prior))
            self.assertEqual(len(expected_minutes(windows)), 1140)
