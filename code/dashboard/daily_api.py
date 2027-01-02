import subprocess
from common import ac_power
import daily_worker
from datetime import date, datetime
import json
from threading import Lock
from hashlib import sha256
from typing import Literal

from fastapi import APIRouter, HTTPException, Request


from dashboard import daily_log as log
from dashboard.report_updater import get_report_update_status

router = APIRouter()
lock = Lock()


def worker_stats(day):
    folder = log.ROOT.parent / "daily-worker" / "runs" / str(day)
    rows = [log.read_event(str(p), st.st_mtime_ns, st.st_size)
            for p in sorted(folder.glob("*.json")) for st in [p.stat()]]
    return dict(count=len(rows), seconds=round(sum(r["seconds"] for r in rows), 2),
                completed=sum(r["step"] == "completed" for r in rows),
                last=rows[-1] if rows else None)


@router.post("/api/daily-center/chart")
async def save_chart(request: Request, day: date,
                     chart: Literal["tx_full-day", "taiex-day", "taiex-1m"]):
    if (request.url.hostname not in ("localhost", "127.0.0.1")
            or request.headers.get("x-daily-action") != "chart"
            or request.headers.get("content-type") != "image/png"):
        raise HTTPException(403, "限本機儲存日報圖")
    data = bytearray()
    async for chunk in request.stream():
        if len(data) + len(chunk) > 8 * 1024 * 1024:
            raise HTTPException(413, "圖檔超過 8 MB")
        data.extend(chunk)
    if not data.startswith(b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR") or not data.endswith(b"IEND\xaeB`\x82"):
        raise HTTPException(400, "PNG 不完整")
    folder = log.ROOT.parent / "daily-center-artifacts" / day.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{chart}-{sha256(data).hexdigest()[:16]}.png"
    with lock:
        if not path.exists():
            with path.open("xb") as out:
                out.write(data)
    return {"file": path.name}


@router.get("/api/daily-center")
def status(day: date | None = None):
    stamp = log.now()
    day = day or stamp.date()
    latest, events = log.summary(day)
    update = get_report_update_status()
    job = log.ROOT.parent / "automatic-report.json"
    try:
        retry = json.loads(job.read_text(encoding="utf8")).get("retry") or {}
    except FileNotFoundError:
        retry = {}
    due = retry.get("next_at")
    limited = bool(retry and due is None)
    if not retry:
        receipts = log.ROOT.parent / "daily-worker" / "receipts"
        for task in ("market", "night"):
            if latest.get("holiday", {}).get("state") == "skip" or latest.get(task, {}).get("state") in ("done", "skip"):
                continue
            path = receipts / f"{day}-{task}.json"
            if not path.exists():
                continue
            entry = json.loads(path.read_text(encoding="utf8"))
            limited |= bool(entry.get("limited"))
            after = entry.get("after")
            if after and not entry.get("limited"):
                due = min(due or after, after)
    today_log = latest if day == stamp.date() else log.summary(stamp.date())[0]
    return dict(day=day, today=stamp.date(), tasks=log.TASKS, latest=latest,
                events=events[-60:][::-1], history=log.history(stamp.date()),
                queued=today_log.get("request", {}).get("state") == "pending",
                worker=worker_stats(stamp.date()), limited=limited,
                retry=datetime.fromtimestamp(due, log.TZ) if due else None,
                local={k:update.get(k) for k in ("running","started_at","finished_at","completed_modules","total_modules","step")},
                failed=bool(update.get("error")))


@router.post("/api/daily-center/run")
def run(request: Request):
    if request.headers.get("x-daily-action") != "run" or request.url.hostname not in ("localhost","127.0.0.1"):
        raise HTTPException(403, "限本機操作")
    with lock:
        stamp = log.now()
        if stamp.hour < 6:
            raise HTTPException(409, "請於早上 6 點後執行")
        if get_report_update_status()["running"]:
            raise HTTPException(409, "已有資料更新執行中")
        if not ac_power.plugged_in():
            raise HTTPException(409, "請接上交流電後再執行")
        try:
            subprocess.run(["schtasks.exe", "/Run", "/TN", "Invest-Daily-Local"],
                           check=True, timeout=10, capture_output=True,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except (OSError, subprocess.SubprocessError):
            raise HTTPException(503, "無法啟動 Invest-Daily-Local，請確認 Windows 排程")
        return {"ok": True}


@router.get("/api/daily-center/brief")
def manual_brief():
    return daily_worker.brief(log.now())
