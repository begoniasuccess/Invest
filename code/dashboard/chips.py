"""Local report viewer and explicit, same-origin file import."""
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

import chips_reports

router = APIRouter(prefix="/tx-chips/reports")


@router.get("")
def page():
    return FileResponse(Path(__file__).parent / "templates" / "chips.html")


@router.get("/progress")
def progress_page():
    return FileResponse(Path(__file__).parent / "templates" / "chips_progress.html")


@router.get("/progress/data")
def progress_data():
    from chips_progress import progress
    return progress()


@router.get("/data")
def data(report: int = 0, window: int = 20):
    if report not in range(10) or window not in (5, 20, 60):
        raise HTTPException(422)
    return chips_reports.view(report, window)


@router.post("/sync")
def sync(request: Request):
    if (request.client.host not in ("127.0.0.1", "::1") or
            request.url.hostname not in ("localhost", "127.0.0.1", "::1") or
            request.headers.get("x-invest-local") != "1" or
            request.headers.get("origin") != str(request.base_url).rstrip("/")):
        raise HTTPException(403)
    return chips_reports.sync()
