"""Audit one TX trading day inside the caller's PostgreSQL transaction."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from psycopg.rows import tuple_row
from psycopg.types.json import Jsonb

TAIPEI = timezone(timedelta(hours=8))
FIELDS = {
    "bs_indicator_acc": ("主散方向", "direction", "low high open"),
    "bs_indicator": ("攻擊力道", "attack", "close volume"),
    "trade_info": ("掛單能量", "orders", "open low high"),
    "opmf_acc": ("選擇權金流", "money", "open high low close"),
    "opof": ("選擇權訂單流", "flow", "low"),
    "iv": ("隱含波動率", "iv", "volume"),
    "atm": ("價平時間價值", "atm", "open"),
}


def expected_minutes(windows):
    """Verified Taipei session intervals, end exclusive. Never infer from rows."""
    result = set()
    for start, end in windows:
        a, b = [int(datetime.fromisoformat(s).replace(tzinfo=TAIPEI).timestamp())
                for s in (start, end)]
        if a % 60 or b % 60 or not 0 < b - a <= 86400:
            raise ValueError("Invalid session")
        result.update(range(a * 1000, b * 1000, 60000))
    if not result:
        raise ValueError("No verified sessions")
    return result


# Retain the original schema for daily history and archived conflict queries.
MINUTE_FIELDS = {k:v for k,v in FIELDS.items() if k not in ("iv", "atm")}


def summarize(expected, bars, sources, indicators):
    issues = defaultdict(lambda: defaultdict(set))
    for t in expected - bars:
        issues["missing"]["1 分 K"].add(t)
    for t in bars - expected:
        issues["check"]["時段外"].add(t)
    for t in expected & bars:
        for series, (label, column, keys) in MINUTE_FIELDS.items():
            raw = sources.get((t, series))
            keys = keys.split()
            if not raw or any(k not in raw for k in keys):
                issues["source"][label].add(t)
                continue
            values = [raw[k] for k in keys]
            if None in values:
                issues["nulls"][label].add(t)
            row = indicators.get(t, {})
            if column not in row or row[column] != (values[0] if len(keys) == 1 else values):
                issues["check"][label].add(t)
    result = {}
    for kind in ("missing", "source", "nulls", "check"):
        groups = issues[kind]
        result[kind] = {
            "minutes": len(set().union(*groups.values())),
            "details": [{"label": label, "count": len(times), "first": min(times)}
                        for label, times in sorted(groups.items())],
        }
    return result


def audit_day(conn, day, windows):
    """Call after writing coverage and before advancing the cursor."""
    expected = expected_minutes(windows)
    with conn.cursor(row_factory=tuple_row) as cur:
        cur.execute("""
            SELECT b.stamp, s.series, s.payload, to_jsonb(i)
            FROM tx.bars b LEFT JOIN tx.source s USING(period,stamp)
            LEFT JOIN tx.indicators i USING(period,stamp)
            WHERE b.period='1m' AND b.trade_date=%s
        """, (day,))
        bars, sources, indicators = set(), {}, {}
        for t, series, raw, row in cur:
            bars.add(t)
            sources[t, series] = raw
            indicators[t] = row or {}
        report = summarize(expected, bars, sources, indicators)
        cur.execute("""
            UPDATE tx.coverage SET minute_audit=%s
            WHERE period='1m' AND trade_date=%s
        """, (Jsonb(report), day))
        if cur.rowcount != 1:
            raise ValueError("Missing coverage row")
    return report


def can_advance(report):
    return not any(report[k]["minutes"] for k in ("missing", "source", "check"))
