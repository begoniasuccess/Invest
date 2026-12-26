"""FinMind daily calendar reconciliation. No writes to quotes or bars."""
from datetime import date, datetime, timedelta, timezone


# TAIFEX 114 年修正版（台期交字第1140001929號）、115 年開休市表
# （台期交字第1140003036號）及 2026 年 7/9、10/22 颱風休市公告。
# Only full closures. Never infer a holiday from a missing stock calendar row.
CLOSED_2025 = {date(2025, m, d) for m, d in (
    (1, 1), (2, 28), (4, 3), (4, 4), (5, 1), (5, 30), (9, 29),
    (10, 6), (10, 10), (10, 24), (12, 25)
)} | {date(2025, 1, d) for d in range(23, 32)}
TX_CLOSED = sorted(CLOSED_2025 | {date(2026, m, d) for m, d in (
    (1, 1), (2, 27), (4, 3), (4, 6), (5, 1), (6, 19), (7, 10), (9, 25),
    (9, 28), (10, 9), (10, 23), (10, 26), (12, 25)
)} | {date(2026, 2, d) for d in range(12, 23)})


def plan(payload, local, today):
    if not isinstance(payload, dict) or payload.get("status", 200) != 200:
        raise ValueError("交易日 API 狀態異常")
    try:
        rows = payload["data"]
        remote = {date.fromisoformat(r["date"]) for r in rows}
    except (KeyError, TypeError, ValueError):
        raise ValueError("交易日格式異常") from None
    if (len(remote) < 6000 or len(remote) != len(rows) or min(remote) != date(1999, 1, 5)
            or max(remote) < today - timedelta(days=20)
            or max(remote) > date(today.year + 1, 12, 31)
            or any(d >= today and d.weekday() >= 5 for d in remote - local)):
        raise ValueError("交易日範圍或筆數異常")
    missing = local - remote
    if len(missing) > 5 or (local and (max(remote) < max(local) or len(remote - local) > 300)):
        raise ValueError("交易日回傳縮水，停止同步")
    # A disappeared date alone is insufficient evidence of a full market closure.
    candidates = {d for d in missing if d in TX_CLOSED and d < today}
    review = (missing - candidates) | remote.intersection(TX_CLOSED)
    return remote - local - set(TX_CLOSED), candidates, review


def reconcile(conn, payload, today):
    conn.execute("SET LOCAL lock_timeout='3s'")
    conn.execute("SET LOCAL statement_timeout='15s'")
    conn.execute("LOCK TABLE fm_taiwan_stock_trading_date IN SHARE ROW EXCLUSIVE MODE")
    conn.execute("""CREATE TABLE IF NOT EXISTS raw_finmind.calendar_sync_log(
        id bigserial PRIMARY KEY, checked_at timestamptz DEFAULT now(),
        added integer NOT NULL, removed date[] NOT NULL, review date[] NOT NULL, problem text NOT NULL)""")
    def read():
        return {r[0] for r in conn.execute("SELECT date FROM fm_taiwan_stock_trading_date")}
    local = read()
    try:
        added, removed, review = plan(payload, local, today)
        problem = ""
    except ValueError as error:
        if not local:
            raise
        added, removed, review, problem = set(), set(), set(), str(error)
    for day in tuple(removed):
        traded = conn.execute("""
            SELECT EXISTS(SELECT FROM fm_taiwan_stock_daily WHERE stock_id='TAIEX' AND date=%s)
                OR EXISTS(SELECT FROM fm_taiwan_futures_daily WHERE futures_id='TX'
                          AND trading_session='position' AND date=%s)""", (day, day)).fetchone()[0]
        if traded:
            removed.remove(day)
            review.add(day)
    if added:
        conn.execute("INSERT INTO fm_taiwan_stock_trading_date(date) SELECT unnest(%s::date[])", (sorted(added),))
    if removed:
        conn.execute("DELETE FROM fm_taiwan_stock_trading_date WHERE date=ANY(%s::date[])", (sorted(removed),))
    if read() != (local | added) - removed:
        raise RuntimeError("交易日讀回不符，取消同步")
    result = (len(added), sorted(removed), sorted(review), problem)
    conn.execute("""INSERT INTO raw_finmind.calendar_sync_log(added,removed,review,problem)
                    VALUES(%s,%s,%s,%s)""", result)
    return result


def synchronize(payload):
    from common import db
    with db.get_connection() as conn:
        result = reconcile(conn, payload, datetime.now(timezone(timedelta(hours=8))).date())
        conn.commit()
        return result
