import unittest
from unittest.mock import patch
import import_event
import tx_worker
import tx_inbox
import chips_tick


class DownloadTests(unittest.TestCase):
    def test_chips(self):
        with patch.object(chips_tick, "tick", return_value={"errors": []}) as tick:
            self.assertTrue(import_event.handle("chips"))
            tick.assert_called_once()
            with self.assertRaises(ValueError):
                import_event.handle("other")

    @patch("import_event.time.sleep")
    @patch("tx_chart_store.after_import")
    @patch("tx_worker.pending_progress", side_effect=[(1,), (2,), (3,)])
    @patch("tx_worker.drain", side_effect=["pending", "pending", "need_capture"])
    def test_resume_without_another_download(self, drain, progress, refresh, sleep):
        self.assertTrue(import_event.handle("tx"))
        self.assertEqual(drain.call_count, 3)
        self.assertEqual(refresh.call_count, 3)

    @patch("import_event.time.sleep")
    @patch("tx_chart_store.after_import")
    @patch("tx_worker.pending_progress", return_value=(1,))
    @patch("tx_worker.drain", return_value="pending")
    def test_stalled(self, drain, progress, refresh, sleep):
        self.assertFalse(import_event.handle("tx"))
        drain.assert_called_once()

    @patch("tx_worker.pending_progress", lambda: None)
    @patch("import_event.time.sleep")
    @patch("tx_chart_store.after_import")
    def test_tx(self, refresh, sleep):
        with patch.object(tx_inbox, "downloads", return_value=iter([])), \
             patch.object(tx_inbox, "daily_files", return_value=iter([])), \
             patch.object(tx_worker, "drain", side_effect=["busy", "need_capture"]) as drain:
            self.assertTrue(import_event.handle("tx"))
            drain.assert_not_called()
            with patch.object(tx_inbox, "downloads", return_value=iter([True])):
                self.assertTrue(import_event.handle("tx"))
            self.assertEqual(drain.call_count, 2)
            refresh.assert_called_once_with()
            sleep.assert_any_call(3.2)
