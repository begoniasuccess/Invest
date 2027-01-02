"""Per-event files let the local scheduler and dashboard share verified progress."""
import json
from functools import lru_cache
from os import scandir
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2] / "output" / "daily-center"
TZ = timezone(timedelta(hours=8))
TASKS = dict(market="台股日線、分 K 與融資", sheets="期、股及分析分頁",
             charts="三張 K 線與盤勢摘要", options="月選 Repository",
             oi="期選履約價與 OI", levels="加權點位 E 欄",
             night="夜盤轉折與美股", morning="期頁回補與期貨 F 欄")
STATES = {"done", "pending", "failed", "running", "skip", "unknown"}


def now():
    return datetime.now(TZ)


def record(day, task, state, note):
    if date.fromisoformat(day).isoformat() != day or task not in (*TASKS, "request", "check", "holiday"):
        raise ValueError("日期或工作代號錯誤")
    if state not in STATES or not note.strip() or len(note) > 300:
        raise ValueError("狀態或說明錯誤")
    folder = ROOT / day
    folder.mkdir(parents=True, exist_ok=True)
    stamp = now()
    path = folder / f"{stamp:%H%M%S%f}-{uuid4().hex}.json"
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(dict(at=stamp.isoformat(), task=task, state=state, note=note),
                               ensure_ascii=False), encoding="utf-8")
    temp.replace(path)


@lru_cache(maxsize=32768)
def read_event(path, modified, size):
    # Each event is atomically published under a unique name.
    return json.loads(Path(path).read_text(encoding="utf-8"))


def summary(day):
    events = []
    folder = ROOT / day.isoformat()
    if not folder.exists():
        return {}, []
    with scandir(folder) as entries:
        for entry in entries:
            if entry.name.endswith(".json"):
                stat = entry.stat()
                events.append(read_event(entry.path, stat.st_mtime_ns, stat.st_size).copy())
    events.sort(key=lambda e: e["at"])
    latest = {e["task"]: e for e in events}
    return latest, events


def history(today):
    rows = []
    for i in range(31):
        day = today - timedelta(days=i)
        latest, events = summary(day)
        holiday = latest.get("holiday", {}).get("state") == "skip"
        gaps = [v for k,v in TASKS.items() if latest.get(k, {}).get("state") not in ("done","skip")]
        rows.append(dict(day=day, gaps=[] if holiday else gaps, holiday=holiday,
                         recorded=bool(events), queued=latest.get("request", {}).get("state")=="pending"))
    return rows


if __name__ == "__main__":
    if sys.argv[1:] == ["queue"]:
        print([str(r["day"]) for r in history(now().date()) if r["queued"]])
    else:
        record(*sys.argv[1:])
