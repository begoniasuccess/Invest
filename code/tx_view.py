"""Read-only loopback viewer for TX backfill and intraday data."""
from datetime import date
from pathlib import Path

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from psycopg.rows import dict_row

from common import db

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)


@app.middleware("http")
async def local_only(request, call_next):
    if request.headers.get("host", "").split(":")[0] not in ("localhost", "127.0.0.1"):
        return JSONResponse({}, status_code=403)
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Security-Policy"] = (
        "default-src 'none'; connect-src 'self'; script-src 'unsafe-inline'; "
        "style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'"
    )
    return response


@app.exception_handler(psycopg.Error)
async def unavailable(request, exc):
    return JSONResponse({"detail": "無法讀取資料庫"}, status_code=503)


def connect():
    return psycopg.connect(
        db._get_dsn(), dbname="tx_chips", row_factory=dict_row, connect_timeout=4,
        options="-c default_transaction_read_only=on -c statement_timeout=10000",
    )


@app.get("/")
def index():
    return FileResponse(Path(__file__).with_suffix(".html"))


@app.get("/progress")
def progress():
    with connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return {
            "progress": c.execute("SELECT * FROM tx.progress ORDER BY period DESC").fetchall(),
            "dates": c.execute("""
                SELECT trade_date, rows_n, quality, loaded_at
                FROM tx.coverage WHERE period='1m' ORDER BY trade_date DESC
            """).fetchall(),
            "runs": c.execute("""
                SELECT period, target, started_at, status FROM tx.batch_log
                ORDER BY started_at DESC, id DESC LIMIT 8
            """).fetchall(),
        }


@app.get("/minute")
def minute(day: date):
    with connect() as c:
        rows = c.execute("""
            SELECT stamp, session, o,h,l,c,volume,direction,attack,orders,money,flow,iv,atm
            FROM tx.bars LEFT JOIN tx.indicators USING(period,stamp)
            WHERE period='1m' AND trade_date=%s ORDER BY stamp
        """, (day,)).fetchall()
    if not rows:
        raise HTTPException(404, "無分鐘資料")
    return rows


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8051, access_log=False)
