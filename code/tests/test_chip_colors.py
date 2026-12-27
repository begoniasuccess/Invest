import unittest

import chip_colors
from chips_reports import REPORTS


class Colors(unittest.TestCase):
    def setUp(self):
        self.bars = [[(j*39)%71, (j*j)%101] for j in range(135)]
        self.body = [[150-max(o,c), 150-min(o,c), "ff3333"] for o,c in self.bars[9:79]]

    def test_unique_only(self):
        self.assertEqual(chip_colors.align(self.bars, self.body), 9)
        self.assertIsNone(chip_colors.align(self.bars*2, self.body))
        self.assertIsNone(chip_colors.align(self.bars, self.body[:10]))
        self.assertIsNone(chip_colors.align(self.bars[:30]+self.bars[31:], self.body))
        self.body[10][1] += 4
        self.assertIsNone(chip_colors.align(self.bars, self.body))

    def test_gray_is_raw_color_only(self):
        self.body[4][2] = "999999"
        frame = dict(report=REPORTS[3], period="1D", bodies=self.body)
        _, bars = chip_colors.validate(frame, REPORTS[3], REPORTS)
        self.assertEqual(bars[4][2], "999999")
        self.assertEqual(chip_colors.align(self.bars, bars), 9)
        with self.assertRaises(ValueError):
            chip_colors.validate(dict(frame, report=REPORTS[0]), REPORTS[0], REPORTS)

    def test_identity(self):
        frame = dict(report=REPORTS[3], period="1D", bodies=self.body)
        chip_colors.validate(frame, REPORTS[3], REPORTS)
        with self.assertRaises(ValueError):
            chip_colors.validate(frame, REPORTS[1], REPORTS)
        with self.assertRaises(ValueError):
            chip_colors.validate(dict(frame, period="60"), REPORTS[3], REPORTS)
        with self.assertRaises(ValueError):
            chip_colors.validate(dict(frame, report=REPORTS[7]), REPORTS[7], REPORTS)
        self.body[0][2] = "invalid"
        with self.assertRaises(ValueError):
            chip_colors.validate(frame, REPORTS[3], REPORTS)
