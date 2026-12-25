import unittest
from datetime import timedelta
from unittest.mock import Mock, patch

import tx_3m_track as track


class TrackingTest(unittest.TestCase):
    def test_trailing(self):
        rows = [dict(o=1000, h=1210, l=999), dict(o=1200, h=1201, l=1140)]
        for engine, gain in [(track.base,150), (track.ENGINES["V1.1-A"],180),
                             (track.ENGINES["V1.1-B"],190)]:
            self.assertEqual(engine.fill(rows,0,2,1,80,"time")["gross"], gain)
            self.assertEqual(engine.protect(199,-80),80)
        self.assertEqual(track.base.protect(210,-80),150)

    def test_incremental(self):
        a = track.FIRST
        b = a + timedelta(days=1)
        state = dict(seed=10, days={})
        c = Mock()
        def execute(sql, args):
            if sql == track.base.SQL:
                return [{"d": day} for day in dates if day >= args[0]]
            return Mock(fetchall=lambda: [dict(trade_date=d,version="full") for d in dates])
        c.execute.side_effect = execute
        dates = [b]
        with patch.object(track,"compare",side_effect=lambda d,r,v: dict(atr=v+1,trades=[])) as replay:
            track.sync(state,c,b)
            track.sync(state,c,b)
            self.assertEqual(replay.call_count,1)
            dates.insert(0,a)
            track.sync(state,c,b)
            self.assertEqual(state["days"][str(b)]["atr"],12)
            self.assertEqual(replay.call_count,3)
            dates.pop()
            with self.assertRaises(ValueError):
                track.sync(state,c,b)

    def test_net(self):
        trades = [dict(results={k:dict(net=x) for k in ("V1.0",*track.ENGINES)})
                  for x in (10,0,-8,-4,2)]
        self.assertEqual(track.stats(trades)["V1.0"],
                         dict(count=5,net=0,dd=12,wins=2,changed=0))
