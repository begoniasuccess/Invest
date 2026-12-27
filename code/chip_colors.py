"""Align visible candle bodies with unique, ordered TXAM-1 raw bars."""
import numpy as np
from psycopg.types.json import Jsonb


def align(main, bodies):
    n = len(bodies)
    if n < 20 or n > len(main):
        return None
    y = np.array([b[:2] for b in bodies], dtype=float)
    if np.ptp(y.mean(1)) < 15:
        return None
    prices = np.sort(np.asarray(main, dtype=float), axis=1)[:, ::-1]
    windows = np.lib.stride_tricks.sliding_window_view(prices.mean(1), n)
    z = windows - windows.mean(1, keepdims=True)
    center = y.mean(1) - y.mean()
    slope = (z @ center) / np.maximum(1, (z*z).sum(1))
    errors = np.sqrt(np.mean((z*slope[:, None] - center)**2, axis=1))
    candidates = np.flatnonzero((slope < 0) & (errors < 1.5))
    if len(candidates) != 1:
        return None
    i = int(candidates[0])
    x = prices[i:i+n]
    residual = np.abs((x - x.mean()) * slope[i] + y.mean() - y)
    if errors[i] > .55 or residual.max() > 1.25:
        return None
    return i


def validate(data, name, names):
    period = "60" if name == names[9] else "1D"
    if data["report"] != name or data["period"] != period:
        raise ValueError("報表或週期不符")
    i = names.index(name)
    palette = ("43a047 d42f2f ffcc00 999999" if i == 8 else "38a169 e53e3e" if i >= 6 else
               "ff3333 999999 0066ff ff6600 00aaff" if i == 2 else
               "03c8a7 00aaff 0055ff ff6600 ff3333 ffcc00" if i == 5 else
               "0066ff 00aaff 2ba7ab ffcc00 ff6600 ff3333").split()
    if i < 6 and "999999" not in palette:
        palette.append("999999")
    bodies = data["bodies"]
    if not isinstance(bodies, list) or not 20 <= len(bodies) <= 2000:
        raise ValueError("樣本不足")
    for top, end, color in bodies:
        if type(top) is not int or type(end) is not int or not 0 <= top <= end < 16384 or color not in palette:
            raise ValueError("色階格式錯誤")
    return period, bodies


def setup(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS chip_reports.frames(
        digest text PRIMARY KEY REFERENCES chip_reports.files(digest),
        report text NOT NULL, period text NOT NULL, bodies jsonb NOT NULL,
        matched boolean DEFAULT false);
        CREATE TABLE IF NOT EXISTS chip_reports.colors(
        report text NOT NULL, period text NOT NULL, stamp bigint NOT NULL, color text NOT NULL,
        first_frame text REFERENCES chip_reports.frames(digest),
        PRIMARY KEY(report,period,stamp,color))""")


def resolve(conn, period):
    frames = conn.execute("""SELECT digest,report,bodies FROM chip_reports.frames
        WHERE period=%s AND NOT matched FOR UPDATE""", (period,)).fetchall()
    if not frames:
        return
    bars = conn.execute("""SELECT stamp, CASE WHEN count(*)=1 THEN min((val->>'open')::float) END,
        CASE WHEN count(*)=1 THEN min((val->>'close')::float) END
        FROM chip_reports.bars WHERE period=%s AND symbol='TXAM-1' GROUP BY stamp ORDER BY stamp""",
                        (period,)).fetchall()
    for digest, report, bodies in frames:
        start = align([(o, c) for _, o, c in bars], bodies)
        if start is None:
            continue
        expected = [(bars[start+j][0], row[2]) for j, row in enumerate(bodies)]
        conn.execute("""INSERT INTO chip_reports.colors
            SELECT %s,%s,stamp,color,%s FROM unnest(%s::bigint[],%s::text[]) AS src(stamp,color)
            ON CONFLICT DO NOTHING""", (report, period, digest, *map(list, zip(*expected))))
        saved = conn.execute("""SELECT stamp,color FROM chip_reports.colors WHERE report=%s
            AND period=%s AND stamp BETWEEN %s AND %s""",
                             (report, period, expected[0][0], expected[-1][0])).fetchall()
        if not set(expected).issubset(saved):
            raise ValueError("色階讀回失敗")
        conn.execute("UPDATE chip_reports.frames SET matched=true WHERE digest=%s", (digest,))


def record(conn, digest, data, name, names):
    period, bodies = validate(data, name, names)
    conn.execute("""INSERT INTO chip_reports.frames(digest,report,period,bodies)
                    VALUES(%s,%s,%s,%s)""", (digest, name, period, Jsonb(bodies)))
    resolve(conn, period)


def read(conn, title, period):
    if not conn.execute("SELECT to_regclass('chip_reports.colors')").fetchone()[0]:
        return {}, 0
    pending = conn.execute("""SELECT count(*) FROM chip_reports.frames
        WHERE report=%s AND period=%s AND NOT matched""", (title, period)).fetchone()[0]
    return dict(conn.execute("""SELECT stamp,CASE WHEN count(*)=1 THEN min(color) ELSE 'conflict' END
        FROM chip_reports.colors WHERE report=%s AND period=%s GROUP BY stamp""", (title, period))), pending
