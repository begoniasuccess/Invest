import unittest
from datetime import date, timedelta
from unittest.mock import MagicMock

from common.trading_calendar import plan, reconcile
from tx_offline import sessions


class CalendarTest(unittest.TestCase):
    def test_2025_reopening(self):
        for day, prior in [(203,122), (303,227), (407,402), (502,430), (602,529),
                           (930,926), (1007,1003), (1013,1009), (1027,1023), (1226,1224)]:
            with self.subTest(day=day):
                d, p = (date(2025, *divmod(i, 100)) for i in (day, prior))
                self.assertEqual(sessions(d, p), [
                    (f"{p} 15:00", f"{p + timedelta(days=1)} 05:00"),
                    (f"{d} 08:45", f"{d} 13:45")])
                with self.assertRaises(ValueError):
                    sessions(d, p - timedelta(days=1))

    def setUp(self):
        self.today = date(2026, 12, 22)
        self.closed = {date(2026, 7, 10), date(2026, 10, 23)}
        start = date(1999, 1, 5)
        self.days = {start + timedelta(days=i) for i in range(6100)} | {self.today}
        self.payload = {"data": [{"date": str(d)} for d in sorted(self.days)]}

    def test_diff(self):
        unknown = date(2026, 7, 9)
        local = self.days | self.closed | {unknown}
        local.remove(date(1999, 1, 6))
        self.assertEqual(plan(self.payload, local, self.today),
                         ({date(1999, 1, 6)}, self.closed, {unknown}))
        self.assertEqual(plan(self.payload, self.days, self.today), (set(), set(), set()))
        self.assertEqual(sessions(date(2026, 7, 13), unknown)[0][0], "2026-07-09 15:00")

    def test_shrink_and_empty(self):
        for data in [[], self.payload["data"][:-1], self.payload["data"][7:]]:
            with self.assertRaises(ValueError):
                plan({"data": data}, self.days, self.today)
        with self.assertRaises(ValueError):
            plan(self.payload, self.days | {date(2026, 3, d) for d in range(1, 9)}, self.today)

    def test_day_market_veto_and_readback(self):
        conn = MagicMock()
        local = self.days | self.closed
        def execute(sql, args=None):
            if sql.startswith("SELECT date"):
                return [(d,) for d in local]
            if "SELECT EXISTS" in sql:
                row = MagicMock()
                row.fetchone.return_value = (args[0].month == 7,)
                return row
            if sql.startswith("DELETE"):
                self.assertIn("fm_taiwan_stock_trading_date", sql)
                local.difference_update(args[0])
        conn.execute.side_effect = execute
        self.assertEqual(reconcile(conn, self.payload, self.today),
                         (0, [date(2026, 10, 23)], [date(2026, 7, 10)], ""))
