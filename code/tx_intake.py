"""Per-source quarantine and intake statistics. No browser or database writes outside the local queue."""
import json
import time

import tx_offline as tx

SESSION_GAP = 1800
REQUIRED = {name: set() for name in tx.NAMES}
REQUIRED["TX1"].update(tx.KEYS)
for name, (_, _, fields) in tx.FIELDS.items():
    REQUIRED["iv" if name == "atm" else name].update(fields.split())


def collect(payload, conflicts):
    """Exclude only the contested (source, minute). Never overwrite an existing value."""
    incoming = {k: {r["time"]: r for r in rows} for k, rows in payload.items()}
    times = {t for group in incoming.values() for t in group}
    before = {}
    if times:
        for key, rows in tx.cached(tx.ROOT, (min(times), max(times))):
            if key == "iv" and not incoming.get(key):
                continue
            for row in rows:
                stamp = row["time"]
                if stamp not in times:
                    continue
                old = before.setdefault(stamp, {}).setdefault(key, {})
                if any(old[k] != row[k] for k in old.keys() & row.keys()):
                    raise ValueError("既有快取互相衝突，請核對")
                old.update(row)
    chunks = {}
    counts = dict(added=0, duplicate=0, isolated=0, filled=0, fresh=0)
    changed = set()
    for key, group in incoming.items():
        for t, row in group.items():
            old = before.get(t, {}).get(key, {})
            if (key, t) in conflicts:
                continue
            if any(row[k] != old[k] for k in old.keys() & row.keys()):
                conflicts[key, t] = (old, row, "數值衝突")
                continue
            if row.keys() <= old.keys():
                counts["duplicate"] += 1
                continue
            if key == "TX1":
                o, h, low, close, v = [row.get(k) for k in tx.KEYS]
                if None in (o,h,low,close,v) or not low <= min(o,close) <= max(o,close) <= h or v < 0:
                    conflicts[key, t] = (old, row, "K 線異常")
                    continue
            chunk = chunks.setdefault(t // 345600000, {k: [] for k in tx.NAMES})
            chunk[key].append(row)
            changed.add(t)
            counts["added"] += 1
    counts["isolated"] = len(conflicts)
    for t in changed:
        existing = before.get(t, {})
        if all(REQUIRED[k] <= existing.get(k, {}).keys() for k in tx.ACTIVE):
            continue
        if all(REQUIRED[k] <= (existing.get(k, {}).keys() |
                               (incoming[k].get(t, {}).keys() if (k,t) not in conflicts else set()))
               for k in tx.ACTIVE):
            counts["filled" if existing else "fresh"] += 1
    return chunks, counts


def record(q, sha, counts, conflicts, filename=None):
    now = int(time.time())
    for (key, stamp), pair in conflicts.items():
        old, new, reason = pair[:3]
        if len(pair)>3:
            for pos, variant in enumerate(pair[3]):
                q.execute("INSERT OR IGNORE INTO conflict_extra VALUES(?,?,?,?,?)",
                          (sha, key, stamp, pos, json.dumps(variant, sort_keys=True)))
        q.execute("INSERT OR IGNORE INTO quarantine VALUES(?,?,?,?,?,?,?)",
                  (sha, key, stamp, reason, json.dumps(old,sort_keys=True), json.dumps(new,sort_keys=True), now))
    if conflicts and filename:
        q.execute("INSERT OR IGNORE INTO conflict_origin VALUES(?,?)", (sha, filename))
    last = q.execute("SELECT session,at FROM intake ORDER BY rowid DESC LIMIT 1").fetchone()
    session = last[0] if last and now-last[1] < SESSION_GAP else now
    q.execute("INSERT INTO intake VALUES(?,?,?,?,?,?,?,?)",
              (session, now, sha, *(counts[k] for k in ("added","duplicate","isolated","filled","fresh"))))


def summary(q):
    batch = q.execute("""SELECT session,max(at) AS latest,count(*) AS files,sum(added) AS added,
                        sum(duplicate) AS duplicates,sum(isolated) AS conflicts,sum(filled) AS filled,
                        sum(fresh) AS fresh FROM intake
                        WHERE session=(SELECT session FROM intake ORDER BY rowid DESC LIMIT 1)
                        GROUP BY session""").fetchone()
    if not batch:
        return {}
    result = dict(batch)
    result["verified"] = q.execute("""SELECT count(DISTINCT target) FROM events
                                   WHERE at>=? AND status='ok'""", (batch["session"],)).fetchone()[0]
    result["isolated_total"] = q.execute("SELECT count(*) FROM quarantine").fetchone()[0]
    result["examples"] = [
        dict(stamp=stamp, source=key, reason=reason,
             fields=sorted(k for k in old.keys() | new.keys() if old.get(k) != new.get(k)))
        for stamp,key,reason,a,b in q.execute(
            "SELECT stamp,series,reason,existing,incoming FROM quarantine ORDER BY rowid DESC LIMIT 12")
        for old,new in [(json.loads(a),json.loads(b))]]
    return result
