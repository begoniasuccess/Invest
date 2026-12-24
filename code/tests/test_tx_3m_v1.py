import unittest
from datetime import date

import tx_3m_v1 as tx


def minute(o=1000, h=1000, l=1000):
    return dict(o=o, h=h, l=l, p=o, b=1, z=2500, u=1, v=0, w=1)


class FrozenTest(unittest.TestCase):
    def test_protection(self):
        self.assertEqual([tx.protect(n, -50) for n in (59, 60, 100, 150, 200, 245)],
                         [-50, 4, 30, 80, 140, 185])
        self.assertEqual(tx.protect(65, 30), 30)

    def test_next_minute_and_gap(self):
        rows = [minute(h=1100, l=960), minute(1015, 1020, 990), minute()]
        r = tx.fill(rows, 0, 2, 1, 50, "time")
        self.assertEqual((r["gross"], r["gap"], r["exit_time"]), (15, True, "08:46"))
        self.assertEqual(r["stop_updates"], "08:46@1030")

    def test_short_stop_before_peak(self):
        r = tx.fill([minute(h=1070, l=750), minute()], 0, 1, -1, 50, "cap")
        self.assertEqual((r["net"], r["stop_updates"], r["mfe_uncertain"]), (-54, "", True))

    def test_no_exit_bar_extremes(self):
        r = tx.fill([minute(), minute(980, 1200, 800)], 0, 1, -1, 50, "time")
        self.assertEqual((r["mfe_min"], r["mae"], r["gross"]), (20, 0, 20))

    def test_earliest_confirmation(self):
        rows = [minute() for _ in range(300)]
        b = tx.bars(rows, None)
        for r in b:
            r.update(attack=0, close=1000, atr=30)
        b[23].update(attack=1, h=1020)
        b[24].update(attack=1, h=1010)
        b[25].update(close=1015)
        self.assertEqual(list(tx.signals(b[:26], "A")), [(24, 25, 1)])
        b[26].update(close=1030)
        def first(old):
            return next(tx.replay(date(2026, 1, 5), rows, b, old))["entry_time"]
        self.assertEqual((first(False), first(True)), ("10:03", "10:06"))
        b[26].update(close=1000)
        self.assertEqual(first(False), "10:03")

    def test_gap_in_data(self):
        with self.assertRaises(ValueError):
            tx.validate(date(2026, 1, 5), [minute()]*299)

    def test_confirmation_expires(self):
        b = tx.bars([minute() for _ in range(300)], None)
        for r in b:
            r.update(attack=0)
        b[25].update(attack=1)
        b[29].update(close=1020)
        self.assertFalse(list(tx.signals(b, "A")))
