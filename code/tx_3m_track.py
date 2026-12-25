"""Local paired TX exit experiments. Never mutate the frozen module or its files."""
import importlib.util
import json
import os
import tempfile
from collections import defaultdict
from datetime import date, datetime, timedelta

import tx_3m_v1 as base

ROOT = base.OUTPUT.parent / "tx-3m-tracking"
STATE = ROOT / "comparison.json"
FIRST = base.END + timedelta(days=1)


def variant(distance):
    # Private module globals keep the original fill engine and stop ordering intact.
    spec = importlib.util.spec_from_file_location("tx_experiment", base.__file__)
    engine = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(engine)
    engine.protect = lambda peak, level: (max(level, peak-distance) if peak >= 200
                                         else base.protect(peak, level))
    return engine


ENGINES = {"V1.1-A": variant(30), "V1.1-B": variant(20)}


def minute(clock):
    h, m = map(int, clock.split(":"))
    return h*60+m-525


def compare(day, rows, atr):
    base.validate(day, rows)
    bars = base.bars(rows, atr)
    trades = []
    for r in base.replay(day, rows, bars, False):
        if r["status"] != "filled":
            continue
        results = {"V1.0": r}
        for name, engine in ENGINES.items():
            results[name] = engine.fill(
                rows, minute(r["entry_time"]), minute(r["lock_end"]), r["side"],
                abs(r["initial_stop"]-r["entry"]), r["reason"])
        item = {k: r[k] for k in ("day", "strategy", "side", "entry_time", "entry")}
        item["results"] = {name: {k: v[k] for k in (
            "exit_time", "exit_price", "net", "reason", "stop_updates")} for name, v in results.items()}
        trades.append(item)
    return dict(atr=bars[-1]["atr"], trades=trades)


def stats(trades):
    result = {}
    for name in ("V1.0", *ENGINES):
        values = [r["results"][name]["net"] for r in trades]
        equity = peak = dd = 0
        for n in values:
            equity += n
            peak = max(peak, equity)
            dd = max(dd, peak-equity)
        result[name] = dict(count=len(values), net=equity, dd=dd,
                            wins=sum(n > 0 for n in values),
                            changed=sum(n != r["results"]["V1.0"]["net"]
                                        for n, r in zip(values, trades)))
    return result


def seed():
    days, digest = base.load()
    atr, trades = None, []
    for day, rows in days.items():
        v = compare(day, rows, atr)
        atr = v["atr"]
        trades.extend(v["trades"])
    history = stats(trades)
    if len(trades) != 139 or [r["net"] for r in history.values()] != [3213, 3441, 3513]:
        raise ValueError("Frozen sample mismatch")
    return dict(history=history, seed=atr, digest=digest, days={})


def read():
    return json.loads(STATE.read_text(encoding="utf8")) if STATE.exists() else {}


def save(state):
    ROOT.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=ROOT, delete=False, encoding="utf8") as f:
        json.dump(state, f, allow_nan=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, STATE)


def sync(state, c, today):
    # Reuse a verified prefix. Late imports invalidate ATR and all subsequent days.
    sources = c.execute("""
        SELECT trade_date, max(version) version FROM (
        SELECT trade_date, 'full-' || loaded_at::text version FROM tx.coverage
          WHERE period='1m' AND trade_date BETWEEN %s AND %s
        UNION ALL
        SELECT trade_date, 'core-' || count(*) FROM tx.core_1m
          WHERE trade_date BETWEEN %s AND %s GROUP BY trade_date
        ) s GROUP BY trade_date ORDER BY trade_date""", (FIRST,today,FIRST,today)).fetchall()
    old = state["days"]
    versions = {str(r["trade_date"]): r["version"] for r in sources}
    if old.keys()-versions.keys():
        raise ValueError("Previously tracked dates missing")
    new = {}
    for key, version in versions.items():
        if old.get(key, {}).get("version") != version:
            break
        new[key] = old[key]
    pending = list(versions)[len(new):]
    if pending:
        lo = date.fromisoformat(pending[0])
        groups = defaultdict(list)
        for r in c.execute(base.SQL, (lo, today, lo, today)):
            groups[str(r["d"])].append(r)
        atr = new[next(reversed(new))]["atr"] if new else state["seed"]
        for key in pending:
            day = compare(date.fromisoformat(key), groups[key], atr)
            new[key] = dict(version=versions[key], **day)
            atr = day["atr"]
    state["days"] = new


def update():
    from tx_view import connect
    now = datetime.now(base.TAIPEI)
    today = now.date() - timedelta(days=int((now.hour, now.minute) < (13,45)))
    state = read()
    try:
        if not state.get("history"):
            state = seed()
        with connect() as c:
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            sync(state, c, today)
        state.update(error=None, checked=now.isoformat(timespec="seconds"))
    except Exception as exc:
        state["error"] = type(exc).__name__
        save(state)
        raise
    save(state)


def dashboard():
    state = read()
    days = state.get("days", {})
    trades = [r for day in days.values() for r in day["trades"]]
    return dict(history=state.get("history"), live=stats(trades), first=str(FIRST),
                last=max(days, default=None), days=len(days), recent=trades[-30:][::-1],
                checked=state.get("checked"), error=state.get("error"))


if __name__ == "__main__":
    update()
    d = dashboard()
    print(d["history"], d["days"], d["live"])
