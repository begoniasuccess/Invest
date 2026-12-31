import json
import unittest
from unittest.mock import patch

import tx_chart_store as store


class ChartTests(unittest.TestCase):
    def test_candidates(self):
        rows = [dict(stamp=2700000 + i * 60000, session="day", o=101, h=102, l=99,
                     c=100, volume=1, attack=[100, 0]) for i in range(3)]
        summary, events = json.loads(store.engine()(json.dumps([rows, None, True, "test"])))
        self.assertEqual(summary["attack"], [300, 0])
        self.assertIn([2700000, "day", "08:45", "setupP", 300, -1, None], events)

    @patch("tx_chart_store.search", return_value={"manual", "added", "excluded"})
    @patch("tx_chart_store.folders", return_value=[{"name": "a", "attackRule": {"enabled": True}}])
    def test_incremental_and_revised(self, folders, search):
        class Fake:
            def execute(self, sql, args=None):
                return [{"day": "old"}]

        rule = dict(enabled=True, autoDays=["old"], excluded=["excluded"])
        folder = dict(name="a", days=["manual", "old"], attackRule=rule)
        store.update_folders(Fake(), [folder], ["added"])
        self.assertEqual(set(rule["autoDays"]), {"old", "added"})
        rule["criteria"] = dict(store.DEFAULT, end="12:00")
        store.update_folders(Fake(), [folder])
        self.assertEqual(set(folder["days"]), {"manual", "added"})
        self.assertEqual(rule["autoDays"], ["added"])
