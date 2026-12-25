from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import chips_tick


class TickTests(unittest.TestCase):
    def test_incremental_resume(self):
        with TemporaryDirectory() as tmp, patch.object(chips_tick.reports, "sync") as sync:
            root = Path(tmp)
            folder = root / chips_tick.reports.REPORTS[0]
            folder.mkdir()
            for i in range(14):
                (folder / f"{i}.json").write_text("{}")
            sync.return_value = dict(added=2, files=1, errors=[])
            self.assertEqual(chips_tick.tick(root)["files"], 12)
            self.assertEqual(chips_tick.tick(root)["files"], 2)
            self.assertEqual(chips_tick.tick(root)["files"], 0)
            self.assertEqual(sync.call_count, 14)
            f = folder / "new.json"
            f.write_text("bad")
            sync.return_value = dict(added=0, files=0, errors=["invalid"])
            self.assertEqual(chips_tick.tick(root)["errors"], ["invalid"])
            self.assertEqual(chips_tick.tick(root)["errors"], [])
            f.write_text("{}")
            sync.side_effect = ConnectionError()
            with self.assertRaises(ConnectionError):
                chips_tick.tick(root)
            sync.side_effect = None
            sync.return_value = dict(added=2, files=1, errors=[])
            self.assertEqual(chips_tick.tick(root)["added"], 2)
            self.assertEqual(chips_tick.tick(root)["added"], 0)
