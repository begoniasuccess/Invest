from datetime import date, datetime, timedelta
from threading import Lock
from hashlib import sha256
from typing import Literal

from fastapi import APIRouter, HTTPException, Request


from dashboard import daily_log as log
from dashboard.report_updater import get_report_update_status, start_report_update, UPDATE_ITEMS

router = APIRouter()
lock = Lock()
modules = ["taiex_report","futures_report","taiex_kbar","futures_kbar","tw_margin_maintenance"]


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
    check = latest.get("check")
    return dict(day=day, today=stamp.date(), tasks=log.TASKS, latest=latest,
                events=events[-60:][::-1], history=log.history(stamp.date()),
                retry=(datetime.fromisoformat(check["at"]) + timedelta(minutes=30)) if check and
                any(latest.get(k, {}).get("state") in ("pending","failed") for k in log.TASKS) else None,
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
        day = stamp.date()
        latest, _ = log.summary(day)
        if latest.get("request",{}).get("state")=="pending":
            raise HTTPException(409, "已排入下輪檢查")
        selected = modules if stamp.hour >= 16 else ["futures_report","futures_kbar"] + [
            key for key in UPDATE_ITEMS if key.startswith("us_")]
        start_report_update(selected, force=False)
        log.record(str(day),"request","pending","已啟動本機更新，等待 Codex 核對最近到期的日報")
        return {"ok":True}
