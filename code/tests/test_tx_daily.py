import unittest
from datetime import date
import tx_daily as daily


class NativeDailyTest(unittest.TestCase):
    def setUp(self):
        self.day = date(2026,12,14)
        self.raw = {k:dict(time=1797206400000,open=1,high=3,low=1,close=2,volume=4)
                    for k in daily.FIELDS}
        self.doc = dict(period="1d",symbol="TX-1",bars={k:[r] for k,r in self.raw.items()})

    def test_legacy_money_excluded(self):
        expected = daily.decode(self.doc,self.day)
        self.doc["bars"]["opmf_acc"] = self.doc["bars"]["opof"]
        self.assertEqual(daily.decode(self.doc,self.day), expected)

    def test_native_only(self):
        self.assertEqual(len(daily.decode(self.doc,self.day)),6)
        for key,value in [("period","1m"),("symbol","TX-2")]:
            with self.assertRaises(ValueError):
                daily.decode({**self.doc,key:value},self.day)
        with self.assertRaises(ValueError):
            daily.decode(self.doc,date(2026,12,13))
        self.raw["iv"]["time"] += 60000
        with self.assertRaises(ValueError):
            daily.decode(self.doc,self.day)

    def test_columns(self):
        values,issues,_,_=daily.inspect(self.raw)
        self.assertFalse(issues)
        self.assertEqual(values["direction"],[1,3,1])
        self.assertNotIn("money",values)
        self.assertEqual((values["iv"],values["atm"]),(4,1))
        self.raw["iv"]["volume"]=None
        self.raw["opof"]["low"]=0
        del self.raw["trade_info"]
        values,issues,notes,_=daily.inspect(self.raw,{"c":3})
        self.assertIsNone(values["iv"])
        self.assertEqual(len(issues),2)
        self.assertEqual(len(notes),2)

    def test_core_only(self):
        for key in daily.OPTIONAL:
            del self.raw[key]
            del self.doc["bars"][key]
        self.assertEqual(len(daily.decode(self.doc,self.day)),4)
        result=daily.assess(self.raw,{"iv":5,"money":[1,2,3,4]})
        self.assertEqual((result["state"],result["notes"],result["covered"]),("ok",[],[]))
        for key in self.raw:
            self.assertEqual(daily.assess({k:v for k,v in self.raw.items() if k!=key})["state"],"partial")

    def test_optional_differences(self):
        self.raw["opof"]["low"]=0
        result=daily.assess(self.raw,{"iv":5},["iv"])
        self.assertEqual(result["state"],"ok")
        self.assertEqual(len(result["notes"]),3)
        self.assertEqual(len(result["covered"]),2)
        self.assertEqual(daily.assess(self.raw,variants=["trade_info"])["state"],"review")
        self.assertEqual(daily.assess(self.raw,scheduled=False)["state"],"review")

    def test_versions(self):
        group=self.doc["bars"]["iv"]
        group.extend([group[0],dict(group[0],volume=5)])
        self.assertEqual(len(daily.decode(self.doc,self.day)),7)
