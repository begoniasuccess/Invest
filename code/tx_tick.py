"""Low-cost local timer. No browser actions, network downloads or credentials."""
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

import tx_inbox

CODE = Path(__file__).resolve().parent
QUEUE = CODE.parent / "research/tx_chip_feasibility/cache/queue.sqlite3"


def due(now):
    if not QUEUE.exists():
        return True
    with closing(sqlite3.connect(QUEUE, timeout=5)) as db:
        state = dict(db.execute("SELECT k,v FROM state"))
        if tx_inbox.pending(db, tx_inbox.FOLDER) or next(tx_inbox.daily_files(tx_inbox.FOLDER), None):
            return True
        if state.get("retry") == "null":
            return False
        retry = int(state.get("retry", 0))
        if retry:
            return now >= retry
        return (state.get("cleanup_pending") == "true" or
                time.localtime(now).tm_hour == 19 and 30 <= time.localtime(now).tm_min < 35 or
                state.get("status") != '"need_capture"' or
                now - int(state.get("tick", 0)) >= 3600 or
                db.execute("SELECT 1 FROM inbox WHERE done IS NULL").fetchone() is not None)


if __name__ == "__main__":
    status = 0
    if "--startup" in sys.argv or due(time.time()):
        interpreter = Path(sys.executable).with_name("python.exe")
        result = subprocess.run([str(interpreter), "-B", str(CODE / "tx_worker.py"), "--tick"],
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW,
                                cwd=CODE, timeout=240)
        status = result.returncode
    # Manual imports can arrive even when the inbox worker is idle.
    from tx_3m_track import update
    update()
    sys.exit(status)
