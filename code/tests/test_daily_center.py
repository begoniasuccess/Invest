import unittest
import asyncio
from base64 import b64decode
from datetime import datetime
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch
from types import SimpleNamespace

from fastapi import HTTPException
from dashboard import daily_api as api, daily_log as log


class DailyTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.enterContext(patch.object(log, "ROOT", Path(folder.name) / "daily-center"))
        self.enterContext(patch.object(log, "now", return_value=datetime(2026,12,14,18,tzinfo=log.TZ)))
        self.enterContext(patch.object(api, "get_report_update_status", return_value={"running":False}))

    def test_retry_from_receipt_and_current_queue(self):
        day = log.now().date()
        folder = log.ROOT.parent / "daily-worker" / "receipts"
        folder.mkdir(parents=True)
        path = folder / "2026-12-14-night.json"
        path.write_text('{"after": 1800000000}')
        self.assertEqual(api.status()["retry"].timestamp(), 1800000000)
        path.write_text('{"limited": true}')
        self.assertTrue(api.status()["limited"])
        log.record(str(day), "night", "done", "完成")
        self.assertFalse(api.status()["limited"])
        log.record(str(day), "request", "pending", "待核對")
        self.assertTrue(api.status(day.replace(day=11))["queued"])

    def test_history(self):
        self.assertFalse(api.status()["history"][0]["recorded"])
        log.record("2026-12-14","oi","failed","缺前日資料")
        log.record("2026-12-14","check","done","已核對")
        self.assertIsNone(api.status()["retry"])
        self.assertEqual(api.status()["worker"]["count"], 0)
        self.assertIn("期選履約價與 OI",api.status()["history"][0]["gaps"])

    def test_chart_saved_once_outside_log(self):
        data = b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=")

        async def stream():
            yield data

        request = SimpleNamespace(url=SimpleNamespace(hostname="127.0.0.1"),
                                  stream=stream, headers={"content-type":"image/png"})
        def save():
            return asyncio.run(api.save_chart(request, log.now().date(), "taiex-day"))

        with patch.object(log, "ROOT", log.ROOT / "daily-center"):
            with self.assertRaises(HTTPException):
                save()
            request.headers["x-daily-action"] = "chart"
            first = save()
            self.assertEqual(first, save())
            folder = log.ROOT.parent / "daily-center-artifacts" / "2026-12-14"
            self.assertEqual((folder / first["file"]).read_bytes(), data)
            self.assertEqual(len(list(folder.glob("*.png"))), 1)
            data = data[:-1]
            with self.assertRaises(HTTPException):
                save()

    def test_manual(self):
        request=SimpleNamespace(headers={},url=SimpleNamespace(hostname="127.0.0.1"))
        with self.assertRaises(HTTPException):
            api.run(request)
        request.headers["x-daily-action"]="run"
        with patch.object(api.ac_power, "plugged_in", return_value=False):
            with self.assertRaises(HTTPException):
                api.run(request)
        with patch.object(api.ac_power, "plugged_in", return_value=True), patch.object(api.subprocess, "run") as run:
            self.assertTrue(api.run(request)["ok"])
            self.assertEqual(run.call_args.args[0][-1], "Invest-Daily-Local")
        self.assertFalse(api.status()["history"][0]["queued"])
