"""Local AC-only dispatcher. All market writes go through the automatic API."""
import json
import subprocess
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from uuid import uuid4
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler

from common import ac_power
from dashboard import daily_log as log

CODE = Path(__file__).resolve().parent
OUT = CODE.parent / "output"
JOB = OUT / "automatic-report.json"
ROOT = OUT / "daily-worker"
BASE = "http://127.0.0.1:8050/api/report-update/"
PAIR = ["futures_kbar", "futures_report"]
US = ["us_ixic", "us_sox", "us_dji", "us_gspc", "us_vix", "us_tsm"]
MARKET = ["taiex_report", "taiex_kbar", "tw_margin_maintenance", *PAIR]


class LocalOnly(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def check():
    if not ac_power.plugged_in():
        raise ac_power.PowerPause()


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data), encoding="utf8")
    tmp.replace(path)


def read(path):
    return json.loads(path.read_text(encoding="utf8")) if path.exists() else {}


def request(body=False):
    check()
    post = body is not False
    data = json.dumps(body).encode() if post and body else None
    req = Request(BASE + ("automatic" if post else "status"), data=data,
                  headers={"Content-Type": "application/json"}, method="POST" if post else "GET")
    with build_opener(ProxyHandler({}), LocalOnly()).open(req, timeout=10) as stream:
        return json.load(stream)


def status():
    try:
        return request()
    except OSError as exc:
        if not isinstance(getattr(exc, "reason", None), ConnectionRefusedError):
            raise
    check()
    subprocess.Popen([sys.executable, "-B", "start_dashboard.py", "--background"],
                     cwd=CODE, creationflags=subprocess.CREATE_NO_WINDOW,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL)
    for _ in range(30):
        time.sleep(1)
        try:
            return request()
        except OSError:
            continue
    raise TimeoutError()


def plan(stamp):
    # Only exchange-confirmed dates. Collate missing modules across dates once.
    work = {}
    blocked = set()
    for path in sorted(ROOT.glob("sessions/*.json")):
        day = date.fromisoformat(path.stem)
        if day > stamp.date():
            continue
        latest, _ = log.summary(day)
        if latest.get("holiday", {}).get("state") == "skip":
            continue
        for name, modules, offset, hour in (("market", MARKET, 0, 16), ("night", US + PAIR, 1, 6)):
            due = day + timedelta(days=offset)
            if (stamp.date(), stamp.hour) < (due, hour):
                continue
            key = f"{day}-{name}"
            if latest.get(name, {}).get("state") in ("done", "skip"):
                continue
            receipt = read(ROOT / "receipts" / (key + ".json"))
            missing = [m for m in modules if m not in receipt.get("completed", [])]
            if receipt.get("limited") or receipt.get("after", 0) > stamp.timestamp():
                blocked.update(missing)
                continue
            if missing:
                work[key] = missing
    return {key: [m for m in names if m not in blocked] for key, names in work.items()
            if set(names) - blocked}


def missing(day, task, *modules):
    day = date.fromisoformat(day)
    allowed = {"market": MARKET, "night": US + PAIR}[task]
    if not modules or not set(modules) <= set(allowed) or JOB.exists():
        raise ValueError("Invalid modules or active checkpoint")
    if task == "night" and set(modules).intersection(PAIR):
        modules = sorted(set(modules).union(PAIR))
    key = f"{day}-{task}"
    path = ROOT / "receipts" / (key + ".json")
    old = read(path)
    if old.get("limited") or not set(modules) <= set(old.get("completed", [])):
        return
    counts = old.setdefault("attempts", {})
    for name in modules:
        counts[name] = counts.get(name, 0) + 1
    count = max(counts[name] for name in modules)
    old["limited"] = count > 4
    if not old["limited"]:
        old["after"] = log.now().timestamp() + 60 * (30, 60, 120, 240)[count-1]
    old["completed"] = sorted(set(old["completed"]) - set(modules))
    check()
    save(path, old)


def brief(stamp):
    due = {}
    for row in log.history(stamp.date()):
        day = row["day"]
        if day < date(2026, 12, 14) or row["holiday"]:
            continue
        latest, _ = log.summary(day)
        if not latest and not (ROOT / "sessions" / f"{day}.json").exists():
            continue
        gaps = []
        for item in log.TASKS:
            morning = item in ("night", "morning")
            if (stamp.date(), stamp.hour) < (day + timedelta(days=int(morning)), 6 if morning else 16):
                continue
            if latest.get(item, {}).get("state") not in ("skip", "done"):
                gaps.append(item)
        if gaps:
            due[str(day)] = gaps
    return dict(due=due, local=plan(stamp), retry=(read(JOB).get("retry") or {}).get("next_at"),
                checkpoint=JOB.exists(), limited=[p.stem for p in ROOT.glob("receipts/*.json")
                                                   if read(p).get("limited")])


def acknowledge(work, state, stamp, active):
    finished = set(state["completed_modules"] + state["skipped_modules"])
    for key, modules in work.items():
        check()
        path = ROOT / "receipts" / (key + ".json")
        old = read(path)
        done = set(old.get("completed", [])) | (finished & set(modules))
        save(path, dict(old, completed=sorted(done), after=0, at=stamp.isoformat()))
    active.unlink(missing_ok=True)


def tick(stamp):
    check()
    job = read(JOB)
    retry = job.get("retry") or {}
    if retry:
        if retry["next_at"] is None:
            return "retry_limit"
        if retry["next_at"] > stamp.timestamp():
            return "cooldown"
    active = ROOT / "active.json"
    claim = read(active)
    if not job and claim.get("dispatch_id"):
        completed = read(JOB.with_suffix(".completed.json"))
        if completed.get("dispatch_id") == claim["dispatch_id"]:
            acknowledge(claim["work"], dict(completed_modules=completed["completed"],
                        skipped_modules=completed["skipped"]), stamp, active)
            return "recovered"
    work = claim.get("work", {}) if job else plan(stamp)
    if not job and not work:
        return "idle"
    state = status()
    if state["running"]:
        return "busy"
    if (not job and claim.get("started_at") and state.get("automatic")
            and state.get("started_at") == claim["started_at"] and state["step"] == "completed"):
        # Power may have disappeared during the last API call. Reconcile before dispatch.
        acknowledge(claim["work"], state, stamp, active)
        return "recovered"
    if not job:
        modules = [m for m in dict.fromkeys(US + MARKET) if any(m in v for v in work.values())]
        # Do not let a new date force a refresh of unrelated, already fresh inputs.
        retry_modules = set()
        for key, names in work.items():
            receipt = read(ROOT / "receipts" / (key + ".json"))
            retry_modules.update(set(names) & set(receipt.get("attempts", {})))
        if retry_modules:
            modules = [m for m in modules if m in retry_modules]
            work = {k: [m for m in names if m in retry_modules] for k, names in work.items()
                    if retry_modules.intersection(names)}
        dispatch_id = uuid4().hex
        save(active, {"work": work, "dispatch_id": dispatch_id})
        body = dict(modules=modules, force=bool(retry_modules), dispatch_id=dispatch_id)
    else:
        dispatch_id = job.get("dispatch_id")
        if dispatch_id != claim.get("dispatch_id"):
            work = {}
        body = None
    result = request(body)
    if result["step"] in ("paused", "cooldown", "retry_limit", "failed", "idle"):
        return result["step"]
    save(active, {"work": work, "dispatch_id": dispatch_id, "started_at": result.get("started_at")})
    while True:
        state = request()
        if not state.get("automatic") or state.get("started_at") != result.get("started_at"):
            return "busy"
        if not state["running"]:
            break
        time.sleep(10)
    if state["step"] != "completed":
        return state["step"]
    acknowledge(work, state, stamp, active)
    return "completed"


def main():
    check()
    stamp = log.now()
    start = time.monotonic()
    try:
        step = tick(stamp)
    except Exception as error:
        step = "error:" + type(error).__name__
    check()
    save(ROOT / "runs" / str(stamp.date()) / (stamp.strftime("%H%M%S%f") + ".json"),
         dict(at=stamp.isoformat(), step=step, seconds=round(time.monotonic() - start, 2)))
    if step.startswith("error:"):
        sys.exit(1)


if __name__ == "__main__":
    try:
        power = subprocess.run([sys.executable, "-B", str(CODE / "common/ac_power.py")],
                               capture_output=True, text=True, timeout=15)
        if power.returncode or power.stdout.strip() != "AC":
            sys.exit(0)
        check()
        if sys.argv[1:] == ["--brief"]:
            print(json.dumps(brief(log.now())))
        elif sys.argv[1:2] == ["--missing"]:
            missing(*sys.argv[2:])
        elif len(sys.argv) > 1:
            for value in sys.argv[1:]:
                check()
                day = date.fromisoformat(value)
                save(ROOT / "sessions" / (str(day) + ".json"), {"day": str(day)})
        else:
            main()
    except ac_power.PowerPause:
        pass
