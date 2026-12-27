"""Passive Invest report exports. No remote requests or inferred missing values."""
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import hashlib
import json
import math
from pathlib import Path

import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from common import db
import chip_colors

ROOT = Path.home() / "Downloads" / "Invest-Chips-Reports"
REPORTS = "選擇權賣方熱度 選擇權買方熱度 選擇權價平和 三大法人持倉 大額交易人 散戶多空情緒 市場個股趨勢 振幅排行 壓盤力度 高低檔及MA乖離程度".split()
FIELDS = "open high low close volume".split()
MAIN = "TXAM-1"
OPTIONS = ["options_oi|contract_type@" + day + "|strike_range@" + strike
           for day, strike in [("All", "All"), ("Wed", "ATM"), ("Fri", "ATM")]]
SIMPLE = {
    3: {"上市買賣超": "foreigner_twse", "上櫃買賣超": "foreigner_tpex", "期貨留倉": "foreigner_txf"},
    4: {name: "large_trader_futures_" + code for name, code in
        [("前五大", "top5"), ("前十大", "top10"), ("後五大", "last5")]},
    5: {"小台留倉": "retail_mxf", "微台留倉": "retail_tmf"},
}
SOURCES = {"iv", "temperature", *OPTIONS, *(v for group in SIMPLE.values() for v in group.values())}
SOURCES.update(f"stock_moving_average_stats|ma@{ma}|market@{m}"
               for ma in ["2", "60", "above_60_20", "above_60_20_5"] for m in ["TWSE", "OTC"])


def connect():
    return psycopg.connect(db._get_dsn(), dbname="tx_chips", connect_timeout=4, autocommit=True)


def rows(data, report):
    period = data["period"]
    if (data["schema"] != "invest.chips.v1" or data["report"] != report or report not in REPORTS
            or period not in ("1D", "60") or (period == "60" and report != REPORTS[9])):
        raise ValueError("格式或週期錯誤")
    for group in data["series"]:
        symbol = group["symbol"]
        if symbol != MAIN and (period == "60" or symbol not in {MAIN + "#" + s for s in SOURCES}):
            raise ValueError("未核對來源")
        for bar in group["bars"]:
            t = bar["time"]
            if type(t) is not int or not 315532800000 <= t < 4102444800000 or t % 60000:
                raise ValueError("時間錯誤")
            if period == "1D" and t % 86400000:
                raise ValueError("非 UTC 日標籤")
            values = {k: bar[k] for k in FIELDS if k in bar}
            if not values or any(v is not None and (type(v) not in (float, int) or not math.isfinite(v))
                                 for v in values.values()):
                raise ValueError("欄位錯誤")
            if symbol == MAIN:
                o, h, l, c = [values[k] for k in FIELDS[:4]]
                if not l <= min(o, c) <= max(o, c) <= h:
                    raise ValueError("K 棒錯誤")
            yield period, symbol, t, values


def sync(root=ROOT, *, paths=None):
    result = dict(files=0, added=0, errors=[])
    with connect() as conn:
        conn.execute("""CREATE SCHEMA IF NOT EXISTS chip_reports;
            CREATE TABLE IF NOT EXISTS chip_reports.files(
              digest text PRIMARY KEY, report text NOT NULL, imported timestamptz DEFAULT now());
            CREATE TABLE IF NOT EXISTS chip_reports.bars(
              period text NOT NULL, symbol text NOT NULL, stamp bigint NOT NULL, val jsonb NOT NULL,
              first_file text REFERENCES chip_reports.files(digest),
              PRIMARY KEY(period,symbol,stamp,val))""")

        chip_colors.setup(conn)
        known = {r[0] for r in conn.execute("SELECT digest FROM chip_reports.files")}
        for path in (sorted(root.glob("*/*.json")) if paths is None else paths):
            name = path.parent.name
            if name not in REPORTS or not path.resolve().is_relative_to(root.resolve()):
                continue
            try:
                raw = path.read_bytes()
                digest = hashlib.sha256(raw).hexdigest()
                if digest in known:
                    continue
                data = json.loads(raw)
                if not isinstance(data, dict):
                    raise ValueError("格式錯誤")
                if data.get("schema") == "invest.colors.v1":
                    with conn.transaction():
                        if conn.execute("""INSERT INTO chip_reports.files(digest,report)
                                VALUES(%s,%s) ON CONFLICT DO NOTHING RETURNING digest""",
                                        (digest, name)).fetchone():
                            chip_colors.record(conn, digest, data, name, REPORTS)
                            result["files"] += 1
                    known.add(digest)
                    continue
                batch = list(rows(data, name))
                if not batch:
                    raise ValueError("空檔")
                with conn.transaction():
                    if not conn.execute("""INSERT INTO chip_reports.files(digest,report)
                            VALUES(%s,%s) ON CONFLICT DO NOTHING RETURNING digest""", (digest, name)).fetchone():
                        continue
                    conn.execute("""CREATE TEMP TABLE incoming(period text,symbol text,stamp bigint,val jsonb)
                                    ON COMMIT DROP""")
                    with conn.cursor().copy("COPY incoming FROM STDIN") as copy:
                        for period, symbol, t, val in batch:
                            copy.write_row((period, symbol, t, Jsonb(val)))
                    added = conn.execute("""INSERT INTO chip_reports.bars SELECT *,%s FROM incoming
                                            ON CONFLICT DO NOTHING""", (digest,)).rowcount
                    if conn.execute("""SELECT * FROM incoming EXCEPT SELECT period,symbol,stamp,val
                                       FROM chip_reports.bars LIMIT 1""").fetchone():
                        raise ValueError("讀回不符")
                    if any(s == MAIN for _, s, _, _ in batch):
                        chip_colors.resolve(conn, data["period"])
                known.add(digest)
                result["files"] += 1
                result["added"] += added
            except (ValueError, TypeError, KeyError, OSError, psycopg.Error) as exc:
                result["errors"].append(name + " " + type(exc).__name__)
    return result


def load(period):
    data = defaultdict(dict)
    conflicts = 0
    with connect() as conn:
        for symbol, stamp, val, count in conn.execute("""
            SELECT symbol,stamp,(array_agg(val))[1],count(*) FROM chip_reports.bars
            WHERE period=%s GROUP BY symbol,stamp ORDER BY stamp""", (period,)):
            if count > 1:
                conflicts += 1
            data[symbol.removeprefix(MAIN + "#")][stamp] = val if count == 1 else {}
    return data, conflicts


def calculate(data, report, window=20):
    index = sorted({t for series in data.values() for t in series})
    def field(source, key="open"):
        return pd.Series({t: row.get(key) for t, row in data.get(source, {}).items()},
                         dtype=float).reindex(index)
    o, h, l, c, v = [field(MAIN, k) for k in FIELDS]
    frame = pd.DataFrame(dict(zip(FIELDS, [o, h, l, c, v])))
    plots = {}
    note = ""
    def plot(title, **lines):
        plots[title] = list(lines)
        for key, values in lines.items():
            frame[title + "/" + key] = values

    def pair(title, values):
        plot(title, **{"原值": values, f"均值 {window}": values.rolling(window).mean()})

    if report < 2:
        for title, source in zip(["全市場", "週三選", "週五選"], OPTIONS):
            pair(title, field(source, "volume" if report else "close") - 1)
    elif report == 2:
        pair("隱含波動率", field("iv", "volume"))
        for title, source in zip(["週三價平和", "週五價平和"], OPTIONS[1:]):
            pair(title, field(source, "low"))
    elif report in SIMPLE:
        for title, source in SIMPLE[report].items():
            pair(title, field(source))
    elif report == 6:
        for market, label in [("TWSE", "上市"), ("OTC", "上櫃")]:
            for ma, title in [("2", "漲跌家數百分比"), ("above_60_20", "個股趨勢")]:
                src = f"stock_moving_average_stats|ma@{ma}|market@{market}"
                up, down = field(src), field(src, "low")
                plot(label + title, 數值=100 * (up - down if ma == "2" else up) /
                     (up + down).replace(0, float("nan")))
    elif report == 7:
        spread = h - l
        for n in (20, 60, 120):
            plot(f"{n} 日區間", 最高=h.rolling(n).max(), 最低=l.rolling(n).min())
        for title, values in [("成交量", v), ("振幅", spread)]:
            r = values.rolling(20)
            mean, sd = r.mean(), r.std(ddof=0)
            plot(title, 原值=values, 上一=mean+sd, 下一=mean-sd, 上二=mean+2*sd, 下二=mean-2*sd)
        ranks = {f"{n} 日": (spread.rolling(n).rank(method="min") - 1) * 100 / n
                 for n in (5, 10, 20, 60)}
        plot("振幅排名", **ranks)
        plot("振幅趨勢", 趨勢=(sum(ranks.values()) / 4).rolling(5).mean())
    elif report == 8:
        upper, lower = h - o.combine(c, max), o.combine(c, min) - l
        baseline = upper.rolling(20).mean()
        plot("壓盤力度", 原值=-upper, 基準=-baseline, 門檻=-baseline-lower.rolling(20).std(ddof=0))
        plot("撐盤力度", 原值=lower, 基準=baseline, 門檻=baseline+upper.rolling(20).std(ddof=0))
        body = c - o
        # Observed asymmetric samples. Never include the current candle.
        def limits(sign, n):
            valid = body[body*sign > 0]
            rolling = valid.rolling(n)
            center = rolling.mean().reindex(index).ffill().shift()
            width = rolling.std(ddof=1).reindex(index).ffill().shift()
            return center, center + sign*width
        red, top = limits(1, 20)
        green, bottom = limits(-1, 21)
        plot("紅綠 K", 實體=body, 紅均=red, 紅上限=top, 綠均=green, 綠下限=bottom)
        note = "紅綠 K 門檻依歷史抽樣推算，採前 20 根紅 K、21 根綠 K，不含當根。"
    else:
        note = "120、240 根均線通道已抽驗。網站乖離點標記待核對，另列本機收盤與均線差。"
        for n, pct in [(120, .012), (240, .04)]:
            ma = c.rolling(n).mean()
            plot(f"MA{n} ±{pct:.1%}", 上軌=ma*(1+pct), 下軌=ma*(1-pct), 均線=ma)
            plot(f"本機收盤減 MA{n}", 點數=c-ma)
    return frame, plots, note


def view(report, window):
    period = "60" if report == 9 else "1D"
    data, conflicts = load(period)
    frame, plots, note = calculate(data, report, window)
    zone = timezone(timedelta(hours=8))
    dates = [datetime.fromtimestamp(t/1000, zone).strftime("%Y-%m-%d %H:%M" if report == 9 else "%Y-%m-%d")
             for t in frame.index]
    with connect() as conn:
        colors, pending = chip_colors.read(conn, REPORTS[report], period)
    mapped = [colors.get(t) if data.get(MAIN, {}).get(t) else None for t in frame.index]
    return dict(colors=mapped, pending=pending, names=REPORTS, dates=dates, plots=plots, note=note, conflicts=conflicts,
                values=json.loads(frame.to_json(orient="split"))["data"])


if __name__ == "__main__":
    print(sync())
