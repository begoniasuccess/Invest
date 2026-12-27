import unittest
from datetime import date

import chips_progress as p


class Coverage(unittest.TestCase):
    def test_dependencies(self):
        keys = {s for i in range(10) for s, _, _ in p.sources(i)}
        self.assertEqual(keys, {p.c.MAIN} | {p.c.MAIN+"#"+key for key in p.c.SOURCES})
        self.assertEqual(len(p.sources(6)), 9)
        self.assertEqual(p.sources(7)[0][2], p.c.FIELDS)

    def test_daily(self):
        dates = [date(2026, 12, i) for i in range(14, 19)]
        rows = [None, {"open":None}, {}, "pending", {"open":0}]
        data = {p.stamp("1D", d, ""):v for d,v in zip(dates,rows)}
        self.assertEqual(p.coverage(data, dates, "1D", ["open"]),
                         [{"衝突":""}, {"原始空值":""}, {"缺欄":""}, {"待入庫":""}, {}])

    def test_intraday(self):
        day = date(2026, 12, 24)
        data = {p.stamp("60",day,h):{} for h in p.HOURS}
        self.assertEqual(p.coverage(data,[day],"60"),[{}])
        del data[p.stamp("60",day,"10:45")]
        self.assertEqual(p.coverage(data,[day],"60"),[{"缺":"10:45"}])
        self.assertEqual(p.coverage({},[day],"60"),[{"缺":""}])
