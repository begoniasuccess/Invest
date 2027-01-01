"""Native TX-1 daily responses. Never aggregate minute bars or update display samples."""
import json
import math
import time
from datetime import datetime, timezone

from psycopg.types.json import Jsonb

import tx_inbox
import tx_offline as tx
from tx_quality import TAIPEI

DAY = 86400000
LIMIT = 32*1024*1024
OPTIONAL = ("opof","iv")
FIELDS = {"TX1":tx.KEYS}
for key, (_,_,cols) in tx.FIELDS.items():
    k = "iv" if key=="atm" else key
    FIELDS[k] = (*FIELDS.get(k,()), *cols.split())


def decode(doc, cutoff):
    if (not isinstance(doc,dict) or set(doc)!={"period","symbol","bars"} or
            doc["period"]!="1d" or doc["symbol"]!="TX-1" or
            not isinstance(doc["bars"],dict) or set(doc["bars"])-set(tx.NAMES)-{"opmf_acc"}):
        raise ValueError("日線格式不符")
    rows = {}
    for key, group in doc["bars"].items():
        if key == "opmf_acc":
            continue
        if not isinstance(group,list) or len(group)>24000:
            raise ValueError("日線來源格式不符")
        for row in group:
            if not isinstance(row,dict) or set(row)-{"time",*tx.KEYS}:
                raise ValueError("日線欄位不符")
            t = row.get("time")
            if type(t)!=int or t%DAY or not 1262304000000<=t<4102444800000:
                raise ValueError("日線時間非 UTC 零時")
            day = datetime.fromtimestamp(t/1000,timezone.utc).date()
            if day>cutoff:
                raise ValueError("日線未收盤")
            for n in row.values():
                if n is not None and (type(n) not in (int,float) or not math.isfinite(n) or abs(n)>1e15):
                    raise ValueError("日線數值異常")
            rows[day,key,tx.digest(json.dumps(row,sort_keys=True).encode())]=row
    if not rows:
        raise ValueError("空日線")
    return rows


def verify(conn):
    return conn.execute("""SELECT count(*) FROM incoming_day a
        JOIN tx.daily_history b USING(trade_date,series,version)
        WHERE a.payload=b.payload""").fetchone()[0]


def save(writer, reader, rows):
    with writer.transaction():
        writer.execute("""CREATE TABLE IF NOT EXISTS tx.daily_history(
            trade_date date NOT NULL, series text NOT NULL, version text NOT NULL,
            payload jsonb NOT NULL, received_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY(trade_date,series,version))""")
        writer.execute("""CREATE TEMP TABLE incoming_day
            (trade_date date,series text,version text,payload jsonb) ON COMMIT DROP""")
        with writer.cursor() as cur, cur.copy("COPY incoming_day FROM STDIN") as cp:
            for key, row in rows.items():
                cp.write_row((*key,Jsonb(row)))
        added=writer.execute("""INSERT INTO tx.daily_history(trade_date,series,version,payload)
            SELECT * FROM incoming_day ON CONFLICT DO NOTHING""").rowcount
        if verify(writer)!=len(rows):
            raise ValueError("日線交易內核對失敗")
    versions=[k[2] for k in rows]
    found=reader.execute("""SELECT trade_date,series,version,payload FROM tx.daily_history
        WHERE trade_date BETWEEN %s AND %s AND version=ANY(%s)""",
        (min(rows)[0],max(rows)[0],versions))
    if {(d,k,h):r for d,k,h,r in found if (d,k,h) in rows}!=rows:
        raise ValueError("日線讀回異常")
    return added


def collect(connection):
    folder=tx_inbox.FOLDER
    files=list(tx_inbox.daily_files(folder))[:6]
    if not files:
        return None
    dest=folder/"daily"
    dest.mkdir(parents=True,exist_ok=True)
    if dest.resolve()!=dest.absolute():
        raise ValueError("日線收件匣路徑異常")
    rows, accepted, size, rejected={},[],0,0
    for path in files:
        length=path.stat().st_size
        if size+length>LIMIT:
            break
        raw=path.read_bytes()
        size+=len(raw)
        try:
            rows.update(decode(json.loads(raw),tx.close_limit(datetime.now(TAIPEI))))
        except (ValueError,OverflowError,RecursionError):
            rejected+=1
            if not (dest/("review-"+path.name)).exists() and path.read_bytes()==raw:
                path.rename(dest/("review-"+path.name))
            continue
        accepted.append((path,tx.digest(raw)))
    added=0
    if rows:
        with tx.batch_connections() as (_,writer), connection() as reader:
            added=save(writer,reader,rows)
        for path, sha in accepted:
            target=dest/path.name
            if target.exists():
                target=dest/(str(time.time_ns())+"-"+path.name)
            if tx.digest(path.read_bytes())!=sha:
                raise ValueError("日線檔已變更")
            path.rename(target)
            if tx.digest(target.read_bytes())!=sha:
                raise ValueError("日線封存異常")
    return dict(at=int(time.time()),files=len(accepted),added=added,rejected=rejected)


def inspect(raw, display=None):
    issues,notes,covered=[],[],[]
    available=set()
    values={}
    for key,cols in FIELDS.items():
        row=raw.get(key)
        if row is None or not set(cols)<=row.keys():
            if key not in OPTIONAL:
                issues.append(key+" 缺來源或欄位")
            continue
        available.add(key)
        if key in OPTIONAL:
            covered.append(key)
        nums=[row[c] for c in cols]
        if key=="TX1":
            o,h,l,c,v=nums
            if None in nums or not 0<l<=min(o,c)<=max(o,c)<=h or v<0:
                issues.append("主圖異常")
            values.update(zip(("o","h","l","c","volume"),nums))
        elif all(n==0 for n in nums):
            notes.append(key+" 全零")
        if None in nums:
            (notes if key in OPTIONAL else issues).append(key+" 原始 Null")
    for key,(_,name,cols) in tx.FIELDS.items():
        row=raw.get("iv" if key=="atm" else key,{})
        nums=[row.get(c) for c in cols.split()]
        values[name]=nums[0] if len(nums)==1 else nums
    sources={name:("iv" if k=="atm" else k) for k,(_,name,_) in tx.FIELDS.items()}
    if display:
        for col,val in values.items():
            source=sources.get(col,"TX1")
            if source not in available:
                continue
            old=display.get(col)
            if old is not None:
                if isinstance(old,list):
                    old=[float(n) if n is not None else None for n in old]
                else:
                    old=float(old)
                if old!=val:
                    (notes if source in OPTIONAL else issues).append(col+" 與舊畫面不同")
    return values,issues,notes,covered


def assess(raw, display=None, variants=(), scheduled=True):
    values,issues,notes,covered=inspect(raw,display)
    if not scheduled:
        issues.append("日曆待核對")
    for key in sorted(variants):
        (notes if key in OPTIONAL else issues).append(key+" 版本衝突")
    state = ("absent" if not raw else "partial" if any("缺來源" in i for i in issues)
             else "review" if issues else "ok")
    return dict(state=state,issues=issues if raw else [],notes=notes,covered=covered,
                scheduled=scheduled,**values)
