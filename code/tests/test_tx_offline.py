import tempfile
import unittest
from datetime import date
from pathlib import Path

from tx_offline import NAMES, expected_minutes, prepare, sessions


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

    def test_merge_and_replay(self):
        partial = self.check(self.sample(self.stamps[840:]))
        self.assertFalse(partial["ready"])
        self.assertEqual(partial["audit"]["missing"]["minutes"], 840)
        night = self.sample(self.stamps[:840])
        night["iv"][0]["volume"] = None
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
        del payload["iv"][0]["volume"]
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
            sessions(date(2020, 1, 7), date(2020, 1, 3))
