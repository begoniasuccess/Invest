"""Local report viewer and explicit, same-origin file import."""
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.templating import Jinja2Templates

import chips_reports

router = APIRouter(prefix="/tx-chips/reports")


templates = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))


@router.get("")
@router.get("/progress")
def page(request: Request):
    return templates.TemplateResponse(
        request=request, name="tx_chips.html",
        context={"reports": True, "progress": request.url.path.endswith("/progress")},
    )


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
