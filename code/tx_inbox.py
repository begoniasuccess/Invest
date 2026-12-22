"""Small, dependency-free inbox probe shared by the timer and the worker."""
import re
import stat
import time
from pathlib import Path

FOLDER = Path.home() / "Downloads" / "Invest-TX-Inbox"
NAME = re.compile(r"invest-tx-1m-\d{13}(?: \(\d+\))?\.json")


def candidates(q, folder):
    if not folder.is_dir():
        return
    if folder.resolve() != folder.absolute():
        raise ValueError("收件匣路徑不可為連結")
    known = dict(q.execute("SELECT name,signature FROM deliveries"))
    for path in sorted(folder.glob("invest-tx-1m-*.json")):
        if not NAME.fullmatch(path.name):
            continue
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            continue
        signature = f"{info.st_size}:{info.st_mtime_ns}:{info.st_ctime_ns}"
        if known.get(path.name) != signature:
            yield path, signature, time.time()-info.st_mtime >= 3


def pending(q, folder):
    if not q.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='deliveries'").fetchone():
        return True
    return next(candidates(q, folder), None) is not None
