"""台指期全日放量趨勢／縮量回檔回測。Python 3 + pandas + numpy.
輸入每分鐘 OHLCV，trade_date 必須是交易所歸屬交易日，非自然日。
欄位：trade_date,timestamp,session,open,high,low,close,volume
session: night/day；timestamp: 台灣當地時間，K棒起始時間。
"""
import argparse
from pathlib import Path
import pandas as pd
import numpy as np


def load_db(start, end):
    from common import db
    sql = r"""
    WITH calendar AS (
      SELECT DISTINCT trading_date FROM raw_finmind.fm_taiwan_futures_kbar_1m
      WHERE futures_id='TX' AND trading_date BETWEEN ? AND ?
    ), selected AS (
      SELECT c.trading_date, f.contract_month
      FROM calendar c LEFT JOIN LATERAL (
        SELECT contract_month FROM raw_finmind.fm_taiwan_futures_final_settlement_price
        WHERE futures_id='TX' AND futures_type='index'
          AND contract_month ~ '^[0-9]{6}$' AND date >= c.trading_date
        ORDER BY date LIMIT 1
      ) f ON TRUE
    )
    SELECT k.trading_date AS trade_date, k.bar_datetime AS timestamp,
           CASE k.trading_session WHEN 'position' THEN 'day' ELSE 'night' END AS session,
           k.open,k.high,k.low,k.close,k.volume,k.contract_date
    FROM selected s JOIN raw_finmind.fm_taiwan_futures_kbar_1m k
      ON k.trading_date=s.trading_date AND k.contract_date=s.contract_month
    WHERE k.futures_id='TX' AND k.trading_session IN ('position','after_market')
    ORDER BY k.bar_datetime
    """
    x=db.sql_to_df(sql,params=((start-pd.Timedelta(days=60)).date(),end.date()),parse_dates=['trade_date','timestamp'])
    if x.empty: raise ValueError('查無近月 TX 分K，請確認資料及結算日表')
    return x


def load(path):
    x = path.copy() if isinstance(path, pd.DataFrame) else pd.read_csv(path)
    cols = ['trade_date','timestamp','session','open','high','low','close','volume']
    if not set(cols).issubset(x):
        raise ValueError(f'缺少欄位: {set(cols)-set(x)}')
    x['trade_date'] = pd.to_datetime(x.trade_date).dt.normalize()
    x['timestamp'] = pd.to_datetime(x.timestamp)
    x['session'] = x.session.str.strip().str.lower()
    for c in cols[3:]: x[c] = pd.to_numeric(x[c], errors='raise')
    if x[cols].isna().any().any() or not np.isfinite(x[cols[3:]]).all().all(): raise ValueError('資料有空值或無限值')
    if x.timestamp.duplicated().any(): raise ValueError('時間重複：請先選定單一連續合約')
    if not x.session.isin(['day','night']).all(): raise ValueError('session 必須為 day/night')
    if ((x.high < x[['open','close','low']].max(axis=1)) | (x.low > x[['open','close','high']].min(axis=1)) | (x.volume<0)).any(): raise ValueError('OHLCV 不合理')
    x = x.sort_values('timestamp')
    if not x.trade_date.is_monotonic_increasing: raise ValueError('交易日歸屬順序錯誤')
    groups = {}
    issues = {}
    for d,g in x.groupby('trade_date',sort=True):
        day=g[g.session=='day']; night=g[g.session=='night']
        reasons=[]
        if day.empty or day.iloc[0].timestamp.strftime('%H:%M')!='08:45': reasons.append('missing_day_open')
        if night.empty: reasons.append('missing_night')
        if not day.empty and not night.empty and night.timestamp.max()>=day.timestamp.min(): reasons.append('session_order')
        if reasons: issues[d]=';'.join(reasons)
        groups[d]=(g,day,night)
    daily=x.groupby('trade_date').agg(open=('open','first'),high=('high','max'),low=('low','min'),close=('close','last'),volume=('volume','sum'))
    daily['data_issue']=pd.Series(issues,dtype=str).reindex(daily.index).fillna('')
    daily['first_day_bar']=[groups[d][1].timestamp.min() for d in daily.index]
    daily['day_bars']=[len(groups[d][1]) for d in daily.index]
    daily['night_bars']=[len(groups[d][2]) for d in daily.index]
    daily.loc[daily.data_issue.ne(''),['open','high','low','close','volume']]=np.nan
    daily['prev_close']=daily.close.shift()
    if 'contract_date' in x:
        daily['contract_date']=x.groupby('trade_date').contract_date.first()
        daily.loc[daily.contract_date.ne(daily.contract_date.shift()),'prev_close']=np.nan
    daily['ma5']=daily.volume.shift().rolling(5).mean()
    daily['ma10']=daily.volume.shift().rolling(10).mean()
    daily['ratio']=daily.volume/daily[['ma5','ma10']].max(axis=1,skipna=False)
    daily['direction']=np.select([(daily.close>daily.open)&(daily.close>daily.prev_close),(daily.close<daily.open)&(daily.close<daily.prev_close)],[1,-1],default=0)
    return daily,groups


def run(daily,groups,threshold,cost,start,end):
    trades=[]; signals=[]; streak=0; trend=0; pending=None; pos=None
    def close(bar,price,reason):
        nonlocal pos
        gross=pos['side']*(price-pos['entry_price'])
        trades.append({**pos,'exit_time':bar.timestamp,'exit_price':price,'exit_reason':reason,'gross_points':gross,'net_points':gross-cost})
        pos=None
    for i,(d,r) in enumerate(daily.iterrows()):
        if d>end: break
        g,day,night=groups[d]; prev=daily.iloc[i-1] if i else None
        if r.data_issue:
            if pending is not None:
                side,n,sd=pending
                signals.append(dict(signal_date=sd,entry_date=d,side=side,trend_days=n,threshold=threshold,status=r.data_issue))
            if pos is not None:
                # Unknown price path: exclude the affected trade from performance.
                signals.append(dict(signal_date=pos['signal_date'],entry_date=pos['entry_date'],side=pos['side'],trend_days=pos['trend_days'],threshold=threshold,status='trade_excluded_data_gap:'+str(d.date())))
                pos=None
            pending=None; streak=0; trend=0
            continue
        if pos is not None and 'contract_date' in g and g.iloc[0].contract_date != groups[daily.index[i-1]][0].iloc[0].contract_date:
            close(groups[daily.index[i-1]][0].iloc[-1], prev.close, 'contract_roll')
        if pos is not None:
            stop=prev.low if pos['side']==1 else prev.high
            target=prev.close if pos['side']*(prev.close-prev.prev_close)<0 else None
        else: stop=target=None
        entry=None
        if pending is not None:
            side,n,signal_date=pending; pending=None
            stop_candidate=prev.low if side==1 else prev.high
            op=day.iloc[0].open
            ok=not night.empty and (night.low.min()>=stop_candidate if side==1 else night.high.max()<=stop_candidate)
            valid_open=side*(op-stop_candidate)>=0
            status='contract_roll' if 'contract_date' in g and g.iloc[0].contract_date != groups[daily.index[i-1]][0].iloc[0].contract_date else 'occupied' if pos is not None else 'missing_night' if night.empty else 'night_break' if not ok else 'open_break' if not valid_open else 'outside_window' if d<start else 'entered'
            signals.append(dict(signal_date=signal_date,entry_date=d,side=side,trend_days=n,threshold=threshold,status=status))
            if status=='entered': entry=(side,n,signal_date,stop_candidate)
        if pos is not None or entry is not None:
            for bar in g.itertuples(index=False):
                if entry is not None and bar.session=='day':
                    side,n,sd,stop=entry; entry=None; target=None
                    pos=dict(threshold=threshold,side=side,trend_days=n,signal_date=sd,entry_date=d,entry_time=bar.timestamp,entry_price=bar.open)
                if pos is None: continue
                side=pos['side']
                # 嚴格突破才觸發；整點價格假設，停損成交於前低-1／前高+1。
                trigger=stop-side
                if side*(bar.open-stop)<0:
                    close(bar,bar.open,'stop_gap'); continue
                # 昨收目標在開盤已達到時，採開盤成交；同分鐘不明先後採停損優先。
                if target is not None and side*(bar.open-target)>=0:
                    close(bar,bar.open,'recovery_open'); continue
                hit_stop=bar.low<stop if side==1 else bar.high>stop
                hit_target=target is not None and (bar.high>=target if side==1 else bar.low<=target)
                if hit_stop: close(bar,trigger,'stop_both' if hit_target else 'stop_break')
                elif hit_target: close(bar,target,'recovery_touch')
        # 收盤後才更新訊號，不可用於本日開盤。
        if i and 'contract_date' in g and g.iloc[0].contract_date != groups[daily.index[i-1]][0].iloc[0].contract_date:
            streak=0; trend=0
        highvol=pd.notna(r.ratio) and r.ratio>1+threshold
        direction=int(r.direction)
        if highvol and direction:
            streak=streak+1 if trend==direction else 1; trend=direction
        else:
            if pd.notna(r.ratio) and not highvol and streak>=2 and direction==-trend:
                pending=(trend,streak,d)
            streak=0; trend=0
        last_bar=g.iloc[-1]
    if pos is not None: close(last_bar,last_bar.close,'end_of_data')
    return trades,signals


def summarize(t,threshold,side):
    a=t if side==0 else t[t.side==side]
    p=a.net_points if len(a) else pd.Series(dtype=float)
    eq=pd.concat([pd.Series([0.]),p.reset_index(drop=True)]).cumsum()
    loss=-p[p<0].sum(); gain=p[p>0].sum()
    return dict(threshold=threshold,side=side,trades=len(p),win_rate=(p>0).mean() if len(p) else np.nan,net_points=p.sum(),avg_points=p.mean(),profit_factor=gain/loss if loss else (np.inf if gain else np.nan),max_closed_trade_drawdown=(eq.cummax()-eq).max())


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--input',help='選用 CSV；預設直接讀 PostgreSQL'); ap.add_argument('--out',default='../output/backtest/volume_pullback')
    ap.add_argument('--start',default='2018-01-01'); ap.add_argument('--end',default='2099-12-31')
    ap.add_argument('--thresholds',default='0,0.05,0.10,0.15,0.20,0.30,0.50')
    ap.add_argument('--cost',type=float,default=0,help='每筆來回總成本（點）')
    a=ap.parse_args(); start,end=pd.Timestamp(a.start),pd.Timestamp(a.end)
    thresholds=list(dict.fromkeys(map(float,a.thresholds.split(','))))
    if start>end or a.cost<0 or any(not np.isfinite(v) or v<0 for v in thresholds): ap.error('日期、成本或門檻不合理')
    daily,groups=load(a.input if a.input else load_db(start,end)); out=Path(a.out); out.mkdir(parents=True,exist_ok=True)
    all_t=[]; all_s=[]; summary=[]; yearly=[]
    tc='threshold side trend_days signal_date entry_date entry_time entry_price exit_time exit_price exit_reason gross_points net_points'.split()
    sc='signal_date entry_date side trend_days threshold status'.split()
    for h in thresholds:
        trades,signals=run(daily,groups,h,a.cost,start,end)
        t=pd.DataFrame(trades,columns=tc); all_t.append(t); all_s.append(pd.DataFrame(signals,columns=sc))
        for side in [0,1,-1]: summary.append(summarize(t,h,side))
        if len(t):
            for year,g in t.groupby(t.entry_date.dt.year):
                for side in [0,1,-1]: yearly.append(dict(year=year,**summarize(g,h,side)))
    for name,df in [('detail',pd.concat(all_t,ignore_index=True)),('signals',pd.concat(all_s,ignore_index=True)),('summary',pd.DataFrame(summary)),('year_summary',pd.DataFrame(yearly,columns=['year']+list(summary[0]))),('daily',daily.reset_index()),('data_issues',daily.loc[daily.data_issue.ne('')].reset_index())]:
        df.to_csv(out/f'{name}.csv',index=False,encoding='utf-8-sig')
    print(pd.DataFrame(summary).to_string(index=False)); print(f'輸出：{out.resolve()}')

if __name__=='__main__': main()
