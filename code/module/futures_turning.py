"""TX five-minute session turning levels. No candles after the session are used."""
from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import json
import math

from module.futures_kline_contract import TX_FIXED_CONTRACT_CTES

COLUMNS = ('日盤轉折支撐', '日盤轉折壓力', '夜盤轉折支撐', '夜盤轉折壓力')
TURNING_RULE_VERSION = '2026-11-16-v5-preserve-incomplete-tail'


def calculate_bars(rows, seed=None):
    """SMA-seeded EMA12/26, continuous across sessions, with resumable state."""
    state = dict(seed or {'n': 0, 'fast_sum': 0., 'slow_sum': 0.,
                          'fast': None, 'slow': None, 'dif': None})
    result = []
    for source in rows:
        row = dict(source)
        close = float(row['close'])
        state['n'] += 1
        n = state['n']
        if n <= 12: state['fast_sum'] += close
        if n <= 26: state['slow_sum'] += close
        if n == 12: state['fast'] = state['fast_sum'] / 12
        elif n > 12: state['fast'] += (close - state['fast']) * 2 / 13
        if n == 26: state['slow'] = state['slow_sum'] / 26
        elif n > 26: state['slow'] += (close - state['slow']) * 2 / 27
        previous = state['dif']
        dif = None if state['slow'] is None else state['fast'] - state['slow']
        direction = None if dif is None or previous is None else (1 if dif > previous else -1 if dif < previous else 0)
        state['dif'] = dif
        row.update(dif=dif, direction=direction, ema_state=dict(state))
        result.append(row)
    return result


def find_turning_match(bars, support=True, previous_direction=None, previous_close=None):
    """Return provenance using the same ranking/search used for report values."""
    key = 'low' if support else 'high'
    wanted = 1 if support else -1
    candidates = sorted(range(len(bars)), key=lambda i: (float(bars[i][key]) * (1 if support else -1), bars[i]['time']))
    # Only the session's first candle at its absolute extreme may bypass reversal.
    # The exception depends on DIF direction only; price movement versus the
    # previous close is not part of the agreed turning rule.
    if candidates and candidates[0] == 0:
        first = bars[0]
        if first['direction'] == wanted and previous_direction == wanted:
            return dict(value=float(first['close']), candidate_index=0,
                        selected_index=0, candidate_rank=1,
                        rule='優先例外：首根極值K、前後DIF同向')
    for rank, index in enumerate(candidates, 1):
        direction = bars[index]['direction']
        selected = None
        rule = ''
        if direction == -wanted:
            selected = next((i for i in range(index + 1, len(bars)) if bars[i]['direction'] == wanted), None)
            rule = '規則1：右側第一根DIF反向K'
        elif direction == wanted:
            left = bars[index - 1]['direction'] if index else previous_direction
            if left == -wanted:
                selected = index
                rule = '規則2：左側立即前一根DIF反向'
            elif rank == 1:
                # 絕對最低點 DIF 已向上（或絕對最高點 DIF 已向下）時，
                # 極值 K 本身就是優先關鍵 K；不可改找次低／次高，也不可留白。
                selected = index
                rule = '規則3：絕對極值DIF已朝轉折方向，採極值K收盤'
        if selected is not None:
            return dict(value=float(bars[selected]['close']), candidate_index=index,
                        selected_index=selected, candidate_rank=rank, rule=rule)
    return None


def find_turning(bars, support=True, previous_direction=None, previous_close=None):
    match = find_turning_match(bars, support, previous_direction, previous_close)
    return match['value'] if match else None


def session_trend(bars):
    """依最後一次最高／最低點的實際一分 K 時間判定時段走勢。"""
    if not bars:
        return None
    highest = max(float(bar['high']) for bar in bars)
    lowest = min(float(bar['low']) for bar in bars)
    if highest == lowest:
        return None
    last_high_time = max(
        bar.get('high_time', bar['time'])
        for bar in bars if float(bar['high']) == highest
    )
    last_low_time = max(
        bar.get('low_time', bar['time'])
        for bar in bars if float(bar['low']) == lowest
    )
    if last_high_time > last_low_time:
        return '漲勢盤'
    if last_low_time > last_high_time:
        return '跌勢盤'
    return None


def _is_settlement_session(items, session):
    """Whether the selected day-session contract expires on this trading day."""
    return session == 'position' and any(
        bool(item.get('is_settlement_day', False)) for item in items
    )


def _session_window(day, session, settlement_day=False):
    start = datetime.combine(day, datetime.min.time()) + (
        timedelta(hours=8, minutes=45)
        if session == 'position'
        else timedelta(hours=15)
    )
    # The expiring TX contract stops at 13:30 on its final settlement day.
    # Other day sessions still have to cover the normal 13:45 close.
    if session == 'position' and settlement_day:
        return start, datetime.combine(day, datetime.min.time()) + timedelta(hours=13, minutes=30)
    return start, start + (
        timedelta(hours=5) if session == 'position' else timedelta(hours=14)
    )


def _session_is_complete(items, day, session, now):
    start, end = _session_window(
        day, session, _is_settlement_session(items, session)
    )
    return (
        now >= end
        and items[0]['time'] <= start + timedelta(minutes=5)
        and items[-1]['last_time'] >= end - timedelta(minutes=5)
    )


def session_results(bars, now=None, previous_direction=None, previous_close=None):
    now = now or datetime.now(ZoneInfo('Asia/Taipei')).replace(tzinfo=None)
    groups = {}
    previous = previous_direction
    prior_close = previous_close
    for bar in bars:
        key = (bar['session_date'], bar['session'])
        if key not in groups: groups[key] = ([], previous, prior_close)
        groups[key][0].append(bar)
        previous = bar['direction']
        prior_close = bar['close']
    results = []
    for (date, session), (items, left, left_close) in groups.items():
        # Incomplete/in-progress sessions cannot represent the whole interval.
        complete = _session_is_complete(items, date, session, now)
        # Do not emit an incomplete session.  A full rebuild must never replace
        # a previously valid turning result with NULL merely because the newest
        # source tail has not arrived completely yet.
        if not complete:
            continue
        results.append((date, session,
                        find_turning(items, True, left, left_close),
                        find_turning(items, False, left, left_close)))
    return results


DDL = '''
CREATE TABLE IF NOT EXISTS report.futures_turning_5m_bars (
 bar_time timestamp PRIMARY KEY, session_date date NOT NULL, session text NOT NULL,
 contract_date text, is_settlement_day boolean NOT NULL DEFAULT false,
 high numeric NOT NULL, low numeric NOT NULL, close numeric NOT NULL,
 last_time timestamp NOT NULL, dif double precision, direction smallint, ema_state jsonb NOT NULL
);
ALTER TABLE report.futures_turning_5m_bars
 ADD COLUMN IF NOT EXISTS contract_date text;
ALTER TABLE report.futures_turning_5m_bars
 ADD COLUMN IF NOT EXISTS is_settlement_day boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS report.futures_turning_levels (
 futures_id text NOT NULL DEFAULT 'TX', "日期" date NOT NULL,
 "日盤轉折支撐" numeric, "日盤轉折壓力" numeric,
 "夜盤轉折支撐" numeric, "夜盤轉折壓力" numeric,
 "日盤走勢" text, "夜盤走勢" text,
 PRIMARY KEY (futures_id, "日期")
);
ALTER TABLE report.futures_turning_levels
 ADD COLUMN IF NOT EXISTS "日盤走勢" text;
ALTER TABLE report.futures_turning_levels
 ADD COLUMN IF NOT EXISTS "夜盤走勢" text;
'''


def ensure_turning_views():
    """Wrap the public report, keeping old dependent views/cache layouts intact."""
    from common import db
    current_comment = str(db.query_single_value(
        "SELECT obj_description(to_regclass('report.futures_turning_levels'), 'pg_class')"
    ) or '')
    rule_changed = TURNING_RULE_VERSION not in current_comment
    if not db.execute_sql(DDL): raise RuntimeError('建立轉折結果資料表失敗')
    # Renaming preserves existing dependent objects; the new public name exposes
    # columns at the required ordinal positions without DROP ... CASCADE.
    statement = '''
DO $turning$
DECLARE fields text;
DECLARE additions text :=
 't."日盤走勢", '
 't."日盤轉折支撐", t."日盤轉折壓力", '
 't."夜盤走勢", '
 't."夜盤轉折支撐", t."夜盤轉折壓力"';
BEGIN
 PERFORM pg_advisory_xact_lock(26100451);
 IF to_regclass('report.v_futures_report_daily_without_turning') IS NULL THEN
   ALTER VIEW report.v_futures_report_daily RENAME TO v_futures_report_daily_without_turning;
 END IF;
 -- PostgreSQL cannot insert columns in the middle with CREATE OR REPLACE VIEW.
 -- Rename the old wrappers instead of dropping them: database objects depending
 -- on their OIDs remain valid, while the public names can expose the new order.
 IF EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='report' AND c.relname='v_futures_report_daily')
    AND NOT EXISTS (SELECT 1 FROM pg_attribute
                    WHERE attrelid=to_regclass('report.v_futures_report_daily')
                      AND attname='日盤走勢' AND attnum>0 AND NOT attisdropped) THEN
   IF to_regclass('report.v_futures_report_daily_without_session_trend') IS NULL THEN
     ALTER VIEW report.v_futures_report_daily RENAME TO v_futures_report_daily_without_session_trend;
   ELSE
     RAISE EXCEPTION '舊版相容 View 已存在，但公開 View 尚無日盤走勢，請檢查資料庫遷移狀態';
   END IF;
 END IF;
 IF to_regclass('report.v_futures_report_daily_corrected_turning') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM pg_attribute
                    WHERE attrelid=to_regclass('report.v_futures_report_daily_corrected_turning')
                      AND attname='日盤走勢' AND attnum>0 AND NOT attisdropped) THEN
   IF to_regclass('report.v_futures_report_daily_corrected_turning_without_session_trend') IS NULL THEN
     ALTER VIEW report.v_futures_report_daily_corrected_turning
       RENAME TO v_futures_report_daily_corrected_turning_without_session_trend;
   ELSE
     RAISE EXCEPTION '舊版修正版相容 View 已存在，但公開 View 尚無日盤走勢';
   END IF;
 END IF;
 IF to_regclass('report.v_futures_dashboard_turning') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM pg_attribute
                    WHERE attrelid=to_regclass('report.v_futures_dashboard_turning')
                      AND attname='日盤走勢' AND attnum>0 AND NOT attisdropped) THEN
   IF to_regclass('report.v_futures_dashboard_turning_without_session_trend') IS NULL THEN
     ALTER VIEW report.v_futures_dashboard_turning
       RENAME TO v_futures_dashboard_turning_without_session_trend;
   ELSE
     RAISE EXCEPTION '舊版 Dashboard 相容 View 已存在，但公開 View 尚無日盤走勢';
   END IF;
 END IF;
 SELECT string_agg(format('b.%I', attname) || CASE WHEN attname='買賣權比_週五' THEN ', '||additions ELSE '' END, ', ' ORDER BY attnum)
 INTO fields FROM pg_attribute WHERE attrelid='report.v_futures_report_daily_without_turning'::regclass AND attnum>0 AND NOT attisdropped;
 EXECUTE 'CREATE OR REPLACE VIEW report.v_futures_report_daily AS SELECT '||fields||
 ' FROM report.v_futures_report_daily_without_turning b LEFT JOIN report.futures_turning_levels t ON t.futures_id=b.futures_id AND t."日期"=b."日期"';
 SELECT string_agg(format('b.%I', attname) || CASE WHEN attname='買賣權比_週五' THEN ', '||additions ELSE '' END, ', ' ORDER BY attnum)
 INTO fields FROM pg_attribute WHERE attrelid='report.v_futures_report_daily_corrected'::regclass AND attnum>0 AND NOT attisdropped;
 EXECUTE 'CREATE OR REPLACE VIEW report.v_futures_report_daily_corrected_turning AS SELECT '||fields||
 ' FROM report.v_futures_report_daily_corrected b LEFT JOIN report.futures_turning_levels t ON t.futures_id=b.futures_id AND t."日期"=b."日期"';
 IF to_regclass('report.futures_report_daily_dashboard_cache') IS NOT NULL THEN
   SELECT string_agg(format('b.%I', attname) || CASE WHEN attname='買賣權比_週五' THEN ', '||additions ELSE '' END, ', ' ORDER BY attnum)
   INTO fields FROM pg_attribute WHERE attrelid='report.futures_report_daily_dashboard_cache'::regclass AND attnum>0 AND NOT attisdropped;
   EXECUTE 'CREATE OR REPLACE VIEW report.v_futures_dashboard_turning AS SELECT '||fields||
   ' FROM report.futures_report_daily_dashboard_cache b LEFT JOIN report.futures_turning_levels t ON t.futures_id=b.futures_id AND t."日期"=b."日期"';
 END IF;
END $turning$;
'''
    if not db.execute_sql(statement): raise RuntimeError('安裝轉折報表 View 失敗')
    return rule_changed


SOURCE_SQL = f'''
WITH tx_contract_candidates AS (
 SELECT bar_datetime, trading_date, trading_session, contract_date,
        open, high, low, close, volume
 FROM fm_taiwan_futures_kbar_1m
 WHERE futures_id='TX'
   AND trading_session IN ('position','after_market')
   AND contract_date ~ '^[0-9]{{6}}$'
   AND bar_datetime >= ?
)
{TX_FIXED_CONTRACT_CTES}
, sessions AS (
 SELECT selected.*,
   CASE WHEN trading_session='position' THEN bar_datetime::date
   WHEN bar_datetime::time >= TIME '15:00' THEN bar_datetime::date ELSE bar_datetime::date-1 END AS session_date
  , EXISTS (
      SELECT 1
      FROM fm_taiwan_futures_final_settlement_price settlement
      WHERE settlement.futures_id = 'TX'
        AND settlement.futures_type = 'index'
        AND settlement.contract_month = selected.contract_date
        AND settlement.date = selected.trading_date
    ) AS is_settlement_day
 FROM tx_selected_minutes selected
 WHERE TRUE
 AND ((trading_session='position' AND bar_datetime::time BETWEEN TIME '08:45' AND TIME '13:45')
 OR (trading_session='after_market' AND (bar_datetime::time>=TIME '15:00' OR bar_datetime::time<=TIME '05:00')))
), buckets AS (
 SELECT *, session_date + CASE WHEN trading_session='position' THEN TIME '08:45' ELSE TIME '15:00' END AS origin
 FROM sessions
), grouped AS (
 SELECT *, origin + floor(extract(epoch FROM (bar_datetime-origin))/300)*INTERVAL '5 minutes' AS bar_time
 FROM buckets
)
SELECT min(bar_datetime) AS time, session_date, trading_session AS session,
 min(contract_date) AS contract_date,
 bool_or(is_settlement_day) AS is_settlement_day,
 max(high) AS high, min(low) AS low,
 (array_agg(bar_datetime ORDER BY high DESC, bar_datetime DESC))[1] AS high_time,
 (array_agg(bar_datetime ORDER BY low ASC, bar_datetime DESC))[1] AS low_time,
 (array_agg(close ORDER BY bar_datetime DESC))[1] AS close, max(bar_datetime) AS last_time
FROM grouped GROUP BY session_date,trading_session,bar_time ORDER BY time
'''


AUDIT_FIELDS = ['日期', '時段', '選用契約', '是否結算日', '欄位', '轉折值', '狀態', '規則', '候選順位',
    '候選K時間', '候選高', '候選低', '候選收', '候選DIF', '候選前DIF', '候選DIF方向',
    '取價K時間', '取價K最後1分時間', '取價K收', '取價DIF', '取價前DIF', '取價DIF方向',
    '左側K時間', '左側DIF', '左側DIF方向', '區間開始', '區間結束', '實際首K時間', '實際末1分時間', '是否首根極值例外', '左側K收盤']


def turning_audit_rows(bars, now=None):
    now = now or datetime.now(ZoneInfo('Asia/Taipei')).replace(tzinfo=None)
    groups = {}
    previous = None
    for source in bars:
        bar = dict(source)
        bar['previous_dif'] = previous.get('dif') if previous else None
        key = (bar['session_date'], bar['session'])
        if key not in groups: groups[key] = ([], previous)
        groups[key][0].append(bar)
        previous = bar
    output = []
    direction_name = lambda value: {1: '上', -1: '下', 0: '平'}.get(value, '不足')
    for (day, session), (items, prior) in groups.items():
        settlement_day = _is_settlement_session(items, session)
        start, end = _session_window(day, session, settlement_day)
        status = '尚未收盤' if now < end else ('區間資料不完整' if items[0]['time'] > start + timedelta(minutes=5) or items[-1]['last_time'] < end - timedelta(minutes=5) else '完整')
        for support, field in zip((True, False), COLUMNS[:2] if session == 'position' else COLUMNS[2:]):
            row = dict.fromkeys(AUDIT_FIELDS, '')
            row.update({'日期': day, '時段': '日盤' if session == 'position' else '夜盤',
                '選用契約': items[0].get('contract_date', ''), '是否結算日': '是' if settlement_day else '否', '欄位': field,
                '狀態': status, '區間開始': start, '區間結束': end,
                '實際首K時間': items[0]['time'], '實際末1分時間': items[-1]['last_time']})
            match = find_turning_match(items, support, prior.get('direction') if prior else None, prior.get('close') if prior else None) if status == '完整' else None
            if match:
                candidate = items[match['candidate_index']]
                selected = items[match['selected_index']]
                left = items[match['candidate_index'] - 1] if match['candidate_index'] else prior
                row.update({'轉折值': match['value'], '狀態': '命中',
                    '是否首根極值例外': '是' if match['rule'].startswith('優先例外') else '否',
                    '左側K收盤': left['close'] if left else '', '規則': match['rule'], '候選順位': match['candidate_rank'],
                    '候選K時間': candidate['time'], '候選高': candidate['high'], '候選低': candidate['low'], '候選收': candidate['close'],
                    '候選DIF': candidate.get('dif'), '候選前DIF': candidate.get('previous_dif'), '候選DIF方向': direction_name(candidate['direction']),
                    '取價K時間': selected['time'], '取價K最後1分時間': selected['last_time'], '取價K收': selected['close'],
                    '取價DIF': selected.get('dif'), '取價前DIF': selected.get('previous_dif'), '取價DIF方向': direction_name(selected['direction']),
                    '左側K時間': left['time'] if left else '', '左側DIF': left.get('dif') if left else '',
                    '左側DIF方向': direction_name(left['direction']) if left else '不足'})
            elif status == '完整': row['狀態'] = '未找到符合規則的轉折'
            output.append(row)
    return output


def export_turning_audit(output_path=None):
    """Overwrite one UTF-8 BOM CSV from the full cached bar history, atomically."""
    import csv
    import os
    import tempfile
    from pathlib import Path
    from common import db
    path = Path(output_path) if output_path else Path(__file__).resolve().parents[2] / 'output' / 'futures_turning_debug.csv'
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = db.query_to_df('SELECT bar_time AS time, session_date, session, contract_date, is_settlement_day, high, low, close, last_time, dif, direction FROM report.futures_turning_5m_bars ORDER BY bar_time')
    bars = frame.to_dict('records')
    for bar in bars:
        for key in ('dif', 'direction'):
            if bar[key] is not None and not math.isfinite(float(bar[key])): bar[key] = None
        if hasattr(bar['session_date'], 'date'): bar['session_date'] = bar['session_date'].date()
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8-sig', newline='', dir=path.parent, delete=False) as stream:
            temporary = stream.name
            writer = csv.DictWriter(stream, fieldnames=AUDIT_FIELDS)
            writer.writeheader()
            writer.writerows(turning_audit_rows(bars))
        os.replace(temporary, path)
    finally:
        if temporary and os.path.exists(temporary): os.unlink(temporary)
    print(f'[轉折除錯CSV] {path}')
    return path


def _refresh_turning_levels(*, full=False, start_date=None):
    """Initial history build, then exact EMA continuation over a refreshed tail.

    For revisions earlier than the tail, use full=True or the earliest changed
    start_date; all later EMA/session results are rebuilt from that point.
    """
    from common import db
    rule_changed = ensure_turning_views()
    latest = db.query_single_value('SELECT max(bar_time) FROM report.futures_turning_5m_bars')
    start = datetime(1900,1,1) if full or rule_changed or latest is None else datetime.combine((latest - timedelta(days=14)).date(), datetime.min.time()) + timedelta(hours=8, minutes=45)
    if start_date is not None and not full:
        start = min(start, datetime.combine(start_date, datetime.min.time()) + timedelta(hours=8, minutes=45))
    checkpoint = db.query_to_df('SELECT direction,close,ema_state FROM report.futures_turning_5m_bars WHERE bar_time < ? ORDER BY bar_time DESC LIMIT 1', (start,))
    seed = None if checkpoint.empty else checkpoint.iloc[0]['ema_state']
    if isinstance(seed, str): seed = json.loads(seed)
    prior_value = None if checkpoint.empty else checkpoint.iloc[0]['direction']
    prior = int(prior_value) if prior_value is not None and math.isfinite(float(prior_value)) else None
    frame = db.query_to_df(SOURCE_SQL, (start,))
    rows = frame.to_dict('records')
    for row in rows:
        row['time'] = row['time'].to_pydatetime() if hasattr(row['time'],'to_pydatetime') else row['time']
        row['last_time'] = row['last_time'].to_pydatetime() if hasattr(row['last_time'],'to_pydatetime') else row['last_time']
        if hasattr(row['session_date'],'date'): row['session_date'] = row['session_date'].date()
    bars = calculate_bars(rows, seed)
    now = datetime.now(ZoneInfo('Asia/Taipei')).replace(tzinfo=None)
    results = session_results(bars, now=now, previous_direction=prior,
                              previous_close=None if checkpoint.empty else checkpoint.iloc[0].get('close'))
    grouped_bars = {}
    for bar in bars:
        grouped_bars.setdefault((bar['session_date'], bar['session']), []).append(bar)
    trends = {
        key: session_trend(items) if _session_is_complete(items, key[0], key[1], now) else None
        for key, items in grouped_bars.items()
    }
    # Replace the refreshed tail and its levels in one transaction.
    with db.get_connection() as conn:
        conn.execute('DELETE FROM report.futures_turning_5m_bars WHERE bar_time >= %s', (start,))
        # Do not wholesale-delete levels here.  Only complete sessions returned
        # above are upserted below.  This preserves the last valid result when
        # the API/database currently contains an incomplete recent session.
        with conn.cursor() as cur:
            cur.executemany('''
                INSERT INTO report.futures_turning_5m_bars
                    (bar_time, session_date, session, contract_date, is_settlement_day,
                     high, low, close, last_time, dif, direction, ema_state)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
            ''',
                [(b['time'],b['session_date'],b['session'],b.get('contract_date'),bool(b.get('is_settlement_day',False)),float(b['high']),float(b['low']),float(b['close']),b['last_time'],b['dif'],b['direction'],json.dumps(b['ema_state'])) for b in bars])
            for date, session, support, resistance in results:
                names = COLUMNS[:2] if session=='position' else COLUMNS[2:]
                trend_name = '日盤走勢' if session == 'position' else '夜盤走勢'
                trend = trends.get((date, session))
                cur.execute(f'INSERT INTO report.futures_turning_levels (futures_id,"日期","{names[0]}","{names[1]}","{trend_name}") VALUES (\'TX\',%s,%s,%s,%s) ON CONFLICT (futures_id,"日期") DO UPDATE SET "{names[0]}"=EXCLUDED."{names[0]}","{names[1]}"=EXCLUDED."{names[1]}","{trend_name}"=EXCLUDED."{trend_name}"', (date,support,resistance,trend))
        conn.commit()
    if not db.execute_sql(
        "COMMENT ON TABLE report.futures_turning_levels IS "
        f"'{TURNING_RULE_VERSION}；走勢依最後一次最高／最低點時間判定。'"
    ):
        raise RuntimeError('寫入轉折規則版本失敗')
    try:
        export_turning_audit()
    except OSError as exc:
        print(f'[轉折除錯CSV] 寫入失敗（資料庫結果已提交）：{exc}')
    return len(results)


def refresh_turning_levels(*, full=False, start_date=None):
    from common import db
    # Serialize report/minute-bar refreshes to protect the exact EMA checkpoint.
    with db.get_connection() as lock_connection:
        lock_connection.execute('SELECT pg_advisory_lock(26100450)')
        try:
            return _refresh_turning_levels(full=full, start_date=start_date)
        finally:
            lock_connection.execute('SELECT pg_advisory_unlock(26100450)')


if __name__ == '__main__':
    import argparse
    parser=argparse.ArgumentParser();parser.add_argument('--full',action='store_true');parser.add_argument('--audit-only',action='store_true')
    args=parser.parse_args()
    if args.audit_only: export_turning_audit()
    else: print(f'轉折支撐壓力更新完成：{refresh_turning_levels(full=args.full)} 個時段')
