"""TX-3M V1.0. Frozen sample, local read-only input, offline research only."""
import csv
import hashlib
import json
import math
import tempfile
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

VERSION = "TX-3M V1.0"
START, END = date(2025, 1, 3), date(2026, 12, 23)
COST = 4
TAIPEI = timezone(timedelta(hours=8))
OUTPUT = Path(__file__).resolve().parents[1] / "output" / "backtest" / "tx-3m-v1"
SQL = """
SELECT trade_date d, stamp t, o::float8 o, h::float8 h, l::float8 l, c::float8 p,
       direction[2]::float8 b, direction[3]::float8 z,
       attack[1]::float8 u, attack[2]::float8 v, orders[3]::float8 w
FROM tx.bars LEFT JOIN tx.indicators USING(period,stamp)
WHERE period='1m' AND session='day' AND trade_date BETWEEN %s AND %s
UNION ALL
SELECT trade_date,stamp,(payload->'TX1'->>'open')::float8,
       (payload->'TX1'->>'high')::float8,(payload->'TX1'->>'low')::float8,
       (payload->'TX1'->>'close')::float8,(payload->'bs_indicator_acc'->>'high')::float8,
       (payload->'bs_indicator_acc'->>'open')::float8,(payload->'bs_indicator'->>'close')::float8,
       (payload->'bs_indicator'->>'volume')::float8,(payload->'trade_info'->>'high')::float8
FROM tx.core_1m k WHERE session='day' AND trade_date BETWEEN %s AND %s
AND NOT EXISTS (SELECT 1 FROM tx.coverage v WHERE v.period='1m' AND v.trade_date=k.trade_date)
ORDER BY d,t
"""


def load():
    from tx_view import connect
    with connect() as conn:
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute("SET LOCAL statement_timeout=30000")
        rows = conn.execute(SQL, (START, END, START, END)).fetchall()
    days = defaultdict(list)
    digest = hashlib.sha256()
    for row in rows:
        days[row["d"]].append(row)
        digest.update(repr(tuple(row.values())).encode())
    if len(days) != 478 or min(days) != START or max(days) != END:
        raise ValueError("Frozen sample dates changed")
    return days, digest.hexdigest()


def validate(day, rows):
    origin = int(datetime.combine(day, time(8, 45), TAIPEI).timestamp()*1000)
    if len(rows) != 300:
        raise ValueError(f"{day}: expected 300 minutes")
    for i, r in enumerate(rows):
        if r["t"] != origin + i*60000 or any(
                r[k] is None or not math.isfinite(r[k]) for k in "ohlpbzuvw"):
            raise ValueError(f"{day} minute {i}: timestamp or source error")
        if not 0 < r["l"] <= min(r["o"], r["p"]) <= max(r["o"], r["p"]) <= r["h"]:
            raise ValueError(f"{day} minute {i}: invalid OHLC")


def bars(rows, atr):
    # Reset previous close overnight, retain Wilder smoothing across sessions.
    result = []
    prev = rows[0]["o"]
    seed = []
    for i in range(0, len(rows), 3):
        group = rows[i:i+3]
        r = group[-1]
        high = max(x["h"] for x in group)
        low = min(x["l"] for x in group)
        tr = max(high, prev) - min(low, prev)
        if atr is None:
            seed.append(tr)
            if len(seed) == 14:
                atr = sum(seed)/14
        else:
            atr = (13*atr + tr)/14
        prev = r["p"]
        result.append(dict(h=high, l=low, close=prev, z=r["z"], main=r["b"], w=r["w"],
                           attack=sum(x["u"]-x["v"] for x in group), atr=atr))
    return result


def signals(b, kind):
    """Yield first valid close breaks in confirmation order. No order at 13:30."""
    waiting = []
    for j, r in enumerate(b[:94]):
        pending = []
        for i, s in waiting:
            if not (2000 <= s*r["z"] <= 4000 and s*r["main"] > 0):
                continue
            line = b[i]["h" if s == 1 else "l"]
            if s*(r["close"]-line) > 0:
                minute = 525 + 3*(j+1)
                if minute < 660 and (kind == "B" or (minute >= 600 and s*r["w"] > 0)):
                    yield i, j, s
            elif j-i < 3:
                pending.append((i, s))
        waiting = pending
        s = 1 if r["z"] > 0 else -1
        if not (2000 < s*r["z"] <= 4000 and s*r["main"] > 0):
            continue
        if kind == "A" and s*r["attack"] > 0:
            waiting.append((j, s))
        if (kind == "B" and j and s*r["attack"] < 0
                and s*(r["close"]-b[j-1]["close"]) < 0 and s*(r["w"]-b[j-1]["w"]) > 0):
            waiting.append((j, s))


def protect(peak, level):
    if peak < 60:
        return level
    return max(level, peak-60 if peak >= 200 else 80 if peak >= 150 else 30 if peak >= 100 else COST)


def clock(m):
    return f"{(525+m)//60:02d}:{(525+m)%60:02d}"


def fill(rows, t, end, s, distance, reason):
    entry = rows[t]["o"]
    level = -distance
    peak = adverse = 0
    changes = []
    gap = ambiguous = False
    for k in range(t, end):
        r = rows[k]
        start = s*(r["o"]-entry)
        up = s*(r["h" if s == 1 else "l"]-entry)
        down = s*(r["l" if s == 1 else "h"]-entry)
        if down <= level:
            gross = min(start, level)
            gap = start < level
            reason = "initial_stop" if level < 0 else "trailing_stop"
            # Intraminute ordering unknown. Count only the open and fill on stop minute.
            ambiguous = start > level and up > max(peak, start)
            peak = max(peak, start)
            exit_minute, free = k, k+1
            break
        peak, adverse = max(peak, up), max(adverse, -down)
        new = protect(peak, level)
        if new > level:
            changes.append(f"{clock(k+1)}@{entry+s*new:g}")
            level = new
    else:
        gross = s*(rows[end]["o"]-entry)
        exit_minute = free = end
    return dict(entry=entry, exit_time=clock(exit_minute), exit_price=entry+s*gross,
                reason=reason, free=free, gap=gap, initial_stop=entry-s*distance,
                stop_updates="|".join(changes), gross=gross, fee=COST, net=gross-COST,
                mfe_min=max(peak, gross), mae=max(adverse, -gross), mfe_uncertain=ambiguous)


def replay(day, rows, b, legacy):
    candidates = []
    for kind in "AB":
        lock = 0
        stream = signals(b, kind)
        # Historical replay only. Sorting by setup can suppress an earlier confirmation.
        for i, j, s in (sorted(stream) if legacy else stream):
            if i < lock:
                continue
            r = b[j]
            if r["atr"] is None:
                raise ValueError("ATR not ready")
            t = 3*(j+1)
            # Independent strategy lock persists to the indicator exit even if stopped.
            lock = next((k+1 for k in range(j+1, 94) if not 2000 <= s*b[k]["z"] <= 4000), 95)
            reason = "time" if lock == 95 else "cap" if s*b[lock-1]["z"] > 4000 else "fade"
            distance = min(100, max(50, math.ceil(1.5*r["atr"])))
            candidates.append(dict(day=day.isoformat(), strategy=kind, side=s, setup=clock(3*i),
                confirm_bar=clock(3*j), entry_time=clock(t), setup_total=b[i]["z"],
                setup_main=b[i]["main"], attack=b[i]["attack"], setup_w=b[i]["w"],
                delta_w=b[i]["w"]-b[i-1]["w"] if i else None, line=b[i]["h" if s==1 else "l"],
                confirm_close=r["close"], total=r["z"], main=r["main"], w=r["w"], atr=r["atr"],
                lock_end=clock(3*lock), **fill(rows, t, 3*lock, s, distance, reason)))
    free, last = "", ""
    for r in sorted(candidates, key=lambda x: (x["entry_time"], x["strategy"])):
        t = r["entry_time"]
        r["status"] = "duplicate" if t == last else "overlap" if t < free else "filled"
        if r["status"] == "filled":
            free, last = clock(r["free"]), t
        yield r


def summarize(rows):
    filled = [r for r in rows if r["status"] == "filled"]
    equity = peak = drawdown = 0
    for r in filled:
        equity += r["net"]
        peak = max(peak, equity)
        drawdown = max(drawdown, peak-equity)
        r.update(equity=equity, drawdown=peak-equity)
    return filled, dict(counts=Counter(r["status"] for r in rows), days=len({r["day"] for r in filled}),
                        net=equity, gross=sum(r["gross"] for r in filled), max_drawdown=drawdown,
                        wins=sum(r["net"] > 0 for r in filled), flat=sum(r["net"] == 0 for r in filled),
                        gaps=sum(r["gap"] for r in filled), uncertain=sum(r["mfe_uncertain"] for r in filled))


def save(path, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(dict.fromkeys(k for r in rows for k in r)))
        writer.writeheader()
        writer.writerows(rows)


def main():
    days, digest = load()
    runs = {"replay": [], "chronological": []}
    atr = None
    for day, rows in days.items():
        validate(day, rows)
        b = bars(rows, atr)
        atr = b[-1]["atr"]
        for name, records in runs.items():
            records.extend(replay(day, rows, b, name == "replay"))
    OUTPUT.mkdir(parents=True, exist_ok=True)
    folder = Path(tempfile.mkdtemp(prefix="run-", dir=OUTPUT))
    summary = dict(version=VERSION, input_sha256=digest, script_sha256=hashlib.sha256(
        Path(__file__).read_bytes()).hexdigest(), start=str(START), end=str(END), days=len(days))
    keys = {}
    for name, records in runs.items():
        filled, summary[name] = summarize(records)
        save(folder / (name+".csv"), filled)
        save(folder / (name+"_signals.csv"), records)
        keys[name] = {(r["day"], r["strategy"], r["entry_time"], r["net"]): r for r in filled}
    changes = keys["replay"].keys() ^ keys["chronological"].keys()
    summary["different_days"] = sorted({key[0] for key in changes})
    save(folder/"differences.csv", [dict(mode=name, **rows[key]) for name, rows in keys.items()
                                    for key in sorted(changes) if key in rows])
    summary["baseline_match"] = all(
        (s["counts"] == {"filled": 139, "overlap": 14, "duplicate": 5}
         and (s["net"], s["max_drawdown"], s["wins"], s["flat"]) == (net, 312, 82, 21))
        for s, net in [(summary["replay"], 3018), (summary["chronological"], 3213)])
    (folder/"summary.json").write_text(json.dumps(summary, indent=2), encoding="utf8")
    print(folder)
    print(summary)
    if not summary["baseline_match"]:
        raise SystemExit("Baseline mismatch. Compare source and trade files before use.")


if __name__ == "__main__":
    main()
