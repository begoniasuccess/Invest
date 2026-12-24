import unittest
from datetime import date
import tx_daily as daily


class NativeDailyTest(unittest.TestCase):
    def setUp(self):
        self.day = date(2026,12,14)
        self.raw = {k:dict(time=1797206400000,open=1,high=3,low=1,close=2,volume=4)
                    for k in daily.FIELDS}
        self.doc = dict(period="1d",symbol="TX-1",bars={k:[r] for k,r in self.raw.items()})

    def test_native_only(self):
        self.assertEqual(len(daily.decode(self.doc,self.day)),7)
        for key,value in [("period","1m"),("symbol","TX-2")]:
            with self.assertRaises(ValueError):
                daily.decode({**self.doc,key:value},self.day)
        with self.assertRaises(ValueError):
            daily.decode(self.doc,date(2026,12,13))
        self.raw["iv"]["time"] += 60000
        with self.assertRaises(ValueError):
            daily.decode(self.doc,self.day)

    def test_columns(self):
        values,issues=daily.inspect(self.raw)
        self.assertFalse(issues)
        self.assertEqual(values["direction"],[1,3,1])
        self.assertEqual(values["money"],[1,3,1,2])
        self.assertEqual((values["iv"],values["atm"]),(4,1))
        self.raw["iv"]["volume"]=None
        self.raw["opof"]["low"]=0
        del self.raw["trade_info"]
        values,issues=daily.inspect(self.raw,{"c":3})
        self.assertIsNone(values["iv"])
        self.assertEqual(len(issues),4)

    def test_versions(self):
        group=self.doc["bars"]["iv"]
        group.extend([group[0],dict(group[0],volume=5)])
        self.assertEqual(len(daily.decode(self.doc,self.day)),8)
