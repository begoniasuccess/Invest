"""Opt-in PostgreSQL integration test. Only synthetic rows in TEMP tables."""
from datetime import date
from unittest.mock import MagicMock, patch

import psycopg

import tx_offline as tx


class TemporaryCursor(psycopg.Cursor):
    @staticmethod
    def local(query):
        if query == "SET LOCAL lock_timeout='3s'":
            return query
        if "tx." not in query:
            raise AssertionError("Expected an isolated table operation")
        return query.replace("tx.", "pg_temp.")

    def execute(self, query, *args, **kwargs):
        return super().execute(self.local(query), *args, **kwargs)

    def copy(self, query, *args, **kwargs):
        return super().copy(self.local(query), *args, **kwargs)


def check(conn):
    for table in ("bars", "indicators", "source", "coverage", "cursor_state", "batch_log"):
        conn.execute(f"CREATE TEMP TABLE {table} (LIKE tx.{table} INCLUDING CONSTRAINTS INCLUDING INDEXES)")
    # No inherited production sequences or defaults.
    conn.execute("ALTER TABLE pg_temp.batch_log ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY")
    conn.execute("INSERT INTO pg_temp.cursor_state(period,before_or_on) VALUES ('1m','2020-01-02')")
    day, prev = date(2020, 1, 6), date(2020, 1, 3)
    windows = tx.sessions(day, prev)
    stamps = sorted(tx.expected_minutes(windows))
    value = dict(open=1, high=1, low=1, close=1, volume=1)
    sources = {(t, name): dict(value, time=t) for t in stamps for name in tx.NAMES}
    rows = {t: {col: 1 if " " not in fields else [1]*len(fields.split())
                for _, col, fields in tx.FIELDS.values()} for t in stamps}
    audit = tx.summarize(set(stamps), set(stamps), sources, rows)
    conn.cursor_factory = TemporaryCursor

    calendar = MagicMock()
    calendar.execute.return_value.fetchall.return_value = [(day,), (prev,)]
    batch = (calendar, conn)
    report = dict(fingerprint="synthetic", audit=audit)
    with conn.transaction(force_rollback=True), patch.object(tx, "prepare", return_value=(report, sources, rows)):
        conn.execute("UPDATE tx.cursor_state SET before_or_on='2020-01-07'")
        try:
            tx.process(day, fingerprint="changed", ahead=True, batch=batch)
        except ValueError:
            pass
        else:
            raise AssertionError("Changed fingerprint accepted")
        assert conn.execute("SELECT count(*) FROM tx.bars").fetchone()[0] == 0
        assert tx.process(day, fingerprint="synthetic", ahead=True, batch=batch)["committed"]
        assert conn.execute("SELECT count(*) FROM tx.bars").fetchone()[0] == 1140
        assert conn.execute("SELECT before_or_on FROM tx.cursor_state").fetchone()[0] == date(2020, 1, 7)

    with conn.transaction(force_rollback=True):
        conn.execute("UPDATE tx.cursor_state SET before_or_on='2020-01-07'")
        for _ in range(2):
            tx.commit_cached(conn, day, prev, windows, sources, rows, audit, True)
        assert conn.execute("SELECT before_or_on FROM tx.cursor_state").fetchone()[0] == date(2020,1,7)
        conn.execute("UPDATE tx.cursor_state SET before_or_on=%s", (day,))
        tx.commit_cached(conn, day, prev, windows, sources, rows, audit, False)
        assert conn.execute("SELECT before_or_on FROM tx.cursor_state").fetchone()[0] == prev
        assert conn.execute("SELECT count(*) FROM tx.bars").fetchone()[0] == 1140

    def apply():
        tx.write_day(conn, day, prev, windows, sources, rows, audit, repair=True)

    with conn.transaction(force_rollback=True):
        apply()
    assert conn.execute("SELECT count(*) FROM tx.bars").fetchone()[0] == 0
    apply()
    conn.execute("DELETE FROM tx.source WHERE stamp=%s AND series='iv'", (stamps[0],))
    conn.execute("DELETE FROM tx.indicators WHERE stamp=%s", (stamps[1],))
    conn.execute("DELETE FROM tx.bars WHERE stamp=%s", (stamps[2],))
    apply()
    assert tx.verify_day(conn, day, windows, sources, rows)
    assert conn.execute("SELECT before_or_on FROM tx.cursor_state").fetchone()[0] == date(2020, 1, 2)
    conn.execute("UPDATE tx.bars SET volume=2 WHERE stamp=%s", (stamps[0],))
    try:
        with conn.transaction():
            apply()
    except ValueError:
        pass
    else:
        raise AssertionError("Unexpected overwrite")
    assert conn.execute("SELECT volume FROM tx.bars WHERE stamp=%s", (stamps[0],)).fetchone()[0] == 2


if __name__ == "__main__":
    with psycopg.connect(tx.db._get_dsn(), dbname="tx_chips", connect_timeout=4) as c:
        with c.transaction(force_rollback=True):
            check(c)
    print("TEMP rollback, repair, cursor and conflict tests OK")
