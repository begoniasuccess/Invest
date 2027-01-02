import unittest

from tx_chart_store import three_above_high


class BreakoutTest(unittest.TestCase):
    def check(self, closes, levels, missing=()):
        bars = (dict(start_ms=i*180000, high=levels.get(i, close), close=close)
                for i, close in enumerate(closes) if i not in missing)
        return three_above_high(bars, {i*180000 for i in levels})

    def test_strict_later_consecutive_closes(self):
        self.assertFalse(self.check([8, 11, 11, 10, 11, 11], {0: 10}))
        self.assertTrue(self.check([8, 10, 11, 11, 11], {0: 10}))
        self.assertFalse(self.check([8, 11, 11, 11, 11], {0: 10}, missing={2}))

    def test_confirmation_before_1300_taipei(self):
        def confirm(minute, early=True):
            start = (minute - 480) * 60000
            bars = [dict(start_ms=start+i*180000, high=10+i, close=10+i) for i in range(4)]
            return three_above_high(bars, {start}, early)
        self.assertTrue(confirm(12*60+45))
        self.assertFalse(confirm(12*60+48))
        self.assertTrue(confirm(12*60+48, False))

    def test_noon_breakdown(self):
        def check(minute, last):
            start = (minute - 480) * 60000
            bars = [dict(start_ms=start+i*180000, low=min(10, close), close=close)
                    for i, close in enumerate([11, 9, 9, last])]
            return three_above_high(bars, {start}, below=True, before_1230=True)
        self.assertTrue(check(735, 9))
        self.assertFalse(check(735, 10))
        self.assertFalse(check(738, 9))

    def test_each_signal_has_its_own_high(self):
        self.assertTrue(self.check([8, 11, 12, 13], {0: 10, 2: 15}))
        self.assertFalse(self.check([8, 11, 9, 11, 11], {0: 15, 2: 10}))
        self.assertTrue(self.check([8, 11, 9, 11, 11, 11], {0: 15, 2: 10}))
