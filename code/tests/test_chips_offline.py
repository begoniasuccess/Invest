"""Synthetic input only. Run from code with unittest discover."""
import unittest

import chips_reports as c


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.data = {c.MAIN: {i: dict(open=i+2, high=i+5, low=i, close=i+3, volume=1)
                              for i in range(300)}}

    def test_all_reports(self):
        for i in range(10):
            frame, plots, _ = c.calculate(self.data, i)
            self.assertEqual(len(frame), 300)
            self.assertEqual(len(frame.columns), 5 + sum(map(len, plots.values())))
        self.assertAlmostEqual(frame.iloc[-1]["MA120 ±1.2%/上軌"], 242.5*1.012)
        self.assertAlmostEqual(frame.iloc[-1]["MA240 ±4.0%/下軌"], 182.5*.96)

    def test_ties_shadows_and_nulls(self):
        self.assertEqual(c.calculate(self.data, 7)[0].iloc[-1]["振幅趨勢/趨勢"], 0)
        last = c.calculate(self.data, 8)[0].iloc[-1]
        self.assertEqual((last["壓盤力度/原值"], last["撐盤力度/原值"]), (-2, 2))
        self.data[c.OPTIONS[0]] = {i: dict(close=.5, volume=2.) for i in range(300)}
        self.assertEqual(c.calculate(self.data, 0)[0].iloc[-1]["全市場/均值 20"], -.5)
        self.assertEqual(c.calculate(self.data, 1)[0].iloc[-1]["全市場/原值"], 1)
        self.data[c.OPTIONS[0]][295] = {}
        self.assertTrue(c.calculate(self.data, 1)[0]["全市場/均值 20"].isna().iloc[-1])

    def test_reject_mismatch(self):
        d = dict(schema="invest.chips.v1", period="60", report=c.REPORTS[9],
                 series=[dict(symbol=c.MAIN, bars=[dict(time=1704067200000, open=4, low=5, high=7, close=6)])])
        with self.assertRaises(ValueError):
            list(c.rows(d, c.REPORTS[9]))
        with self.assertRaises(ValueError):
            list(c.rows(d, c.REPORTS[0]))
