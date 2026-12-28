import unittest

from tx_quality import FIELDS, can_advance, expected_minutes, summarize


class MinuteAuditTest(unittest.TestCase):
    def setUp(self):
        self.raw = {}
        self.rows = {1: {}}
        for series, (_, col, keys) in FIELDS.items():
            raw = self.raw.setdefault((1, "iv" if series == "atm" else series), {})
            raw.update(dict.fromkeys(keys.split(), 0))
            self.rows[1][col] = [0] * len(keys.split()) if " " in keys else 0

    def report(self):
        return summarize({1}, {1}, self.raw, self.rows)

    def test_nulls_count_once_and_allow_progress(self):
        self.assertEqual(self.report()["nulls"]["minutes"], 0)
        self.raw[1, "opof"].update(low=None)
        self.raw[1, "bs_indicator"].update(close=None)
        self.rows[1].update(flow=None, attack=[None,0])
        report = self.report()
        self.assertEqual(report["nulls"]["minutes"], 1)
        self.assertEqual(len(report["nulls"]["details"]), 2)
        self.assertTrue(can_advance(report))

    def test_missing_key_or_source(self):
        del self.raw[1, "bs_indicator"]["close"]
        del self.raw[1, "opof"]
        self.assertEqual(self.report()["source"]["minutes"], 1)
        self.assertEqual(self.report()["nulls"]["minutes"], 0)
        self.assertFalse(can_advance(self.report()))

    def test_missing_bar_not_counted_as_null(self):
        report = summarize({1, 2}, {1}, self.raw, self.rows)
        self.assertEqual(report["missing"]["minutes"], 1)
        self.assertEqual(report["nulls"]["minutes"], 0)
        self.assertFalse(can_advance(report))

    def test_import_mismatch(self):
        self.rows[1]["flow"] = None
        self.assertEqual(self.report()["check"]["minutes"], 1)
        self.assertFalse(can_advance(self.report()))

    def test_overnight_and_weekend(self):
        stamps = expected_minutes([("2020-01-03 15:00", "2020-01-04 05:00"),
                                   ("2020-01-06 08:45", "2020-01-06 13:45")])
        self.assertEqual(len(stamps), 1140)
