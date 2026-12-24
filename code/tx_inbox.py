"""Small, dependency-free inbox probe shared by the timer and the worker."""
import re
import stat
import time
from pathlib import Path

FOLDER = Path.home() / "Downloads" / "Invest-TX-Inbox"
NAME = re.compile(r"invest-tx-1m-\d{13}(?: \(\d+\))?\.json")


def daily_files(folder):
    for path in sorted(folder.parent.glob("invest-tx-day-*.json")):
        if not re.fullmatch(r"invest-tx-day-\d{13}(?: \(\d+\))?\.json", path.name):
            continue
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if (stat.S_ISREG(info.st_mode) and time.time()-info.st_mtime >= 3
                and not getattr(info,"st_file_attributes",0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            yield path


def downloads(folder):
    for path in folder.parent.glob("invest-tx-inbox-*.json"):
        name = path.name.replace("invest-tx-inbox-", "invest-tx-1m-", 1)
        if not NAME.fullmatch(name):
            continue
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISREG(info.st_mode) and not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            yield path, name, time.time() - info.st_mtime >= 3


def collect(folder, limit):
    if folder.resolve() != folder.absolute():
        raise ValueError("收件匣路徑不可為連結")
    for path, name, stable in downloads(folder):
        if not stable:
            continue
        dest = folder / name
        # Windows rename never replaces an existing file.
        if dest.exists() or dest.is_symlink():
            dest = folder / (name.split(" ")[0].removesuffix(".json") + f" ({time.time_ns()}).json")
        path.rename(dest)
        limit -= 1
        if not limit:
            break


def candidates(q, folder):
    if not folder.is_dir():
        return
    if folder.resolve() != folder.absolute():
        raise ValueError("收件匣路徑不可為連結")
    known = dict(q.execute("""SELECT name,signature FROM deliveries
                           WHERE NOT (status='rejected' AND reason IN ('快取數值衝突','同一分鐘數值衝突','K 線欄位缺漏或高低價異常'))"""))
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
    if next(downloads(folder), None) is not None:
        return True
    if not q.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='deliveries'").fetchone():
        return True
    return next(candidates(q, folder), None) is not None
