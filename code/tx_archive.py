"""Append-only TX quarantine snapshots. Local numeric data only."""
import hashlib
import json
import os
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

from tx_quality import TAIPEI


def local(seconds):
    return datetime.fromtimestamp(seconds, TAIPEI).isoformat()


def store(folder, document):
    data = json.dumps(document, ensure_ascii=False, sort_keys=True, indent=1).encode()
    digest = hashlib.sha256(data).hexdigest()
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / (digest + ".json")
    if not path.exists():
        with NamedTemporaryFile(dir=folder, delete=False) as tmp:
            temp = Path(tmp.name)
            tmp.write(data)
            tmp.flush()
            os.fsync(tmp.fileno())
        try:
            if os.name == "nt":
                temp.rename(path)  # Windows rejects existing destinations.
            else:
                os.link(temp, path)
        except FileExistsError:
            pass
        finally:
            temp.unlink(missing_ok=True)
    if path.read_bytes() != data:
        raise OSError("封存讀回不一致")


def export_batches(q, folder, progress):
    cursor = progress.get("cursor", 0)
    total = progress.get("rows", 0)
    files = progress.get("files", 0)
    for _ in range(6):
        rows = q.execute("""SELECT q.rowid,q.sha,q.series,q.stamp,q.reason,q.existing,
                            q.incoming,q.at,o.filename FROM quarantine q
                            LEFT JOIN conflict_origin o ON q.sha=o.sha
                            WHERE q.rowid>? ORDER BY q.rowid LIMIT 2000""", (cursor,)).fetchall()
        if not rows:
            return
        records = []
        for seq, sha, key, stamp, reason, old, new, at, filename in rows:
            extras = [json.loads(r[0]) for r in q.execute(
                "SELECT payload FROM conflict_extra WHERE sha=? AND series=? AND stamp=? ORDER BY pos",
                (sha, key, stamp))] if reason == "檔內衝突" else []
            records.append(dict(id=seq, batch=sha, file=filename, series=key, reason=reason,
                                minute=local(stamp/1000), quarantined_at=local(at),
                                baseline=json.loads(old), alternatives=[json.loads(new), *extras]))
        document = dict(schema=1, symbol="TX-1", resolution="1m", records=records)
        store(folder / local(rows[0][7])[:10], document)
        cursor = rows[-1][0]
        total += len(rows)
        files += 1
        yield dict(cursor=cursor, rows=total, files=files)
