from __future__ import annotations

import hashlib
import threading
import time
import traceback
from datetime import datetime, timedelta
from typing import Iterable

import json
import os
from pathlib import Path
from common import ac_power, db

_PROGRESS = Path(__file__).resolve().parents[2] / "output" / "automatic-report.json"


_DELAYS = (30, 60, 120, 240)


def _write_job(job):
    _PROGRESS.parent.mkdir(parents=True, exist_ok=True)
    tmp = _PROGRESS.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as stream:
        json.dump(job, stream)
        stream.flush()
        os.fsync(stream.fileno())
    tmp.replace(_PROGRESS)


def _retry_status(retry):
    due = retry["next_at"]
    if due is not None and time.time() >= due:
        return None
    when = datetime.fromtimestamp(due).astimezone().isoformat(timespec="seconds") if due else None
    return dict(running=False, automatic=True, step="cooldown" if due else "retry_limit",
                failure_count=retry["count"], retry_at=when, failed_module=retry["module"],
                message=f"自動更新冷卻至 {when}" if due else "已達自動重試上限，請檢查後手動更新失敗模組")


def _manual_recovery(completed):
    # Only actual successful runs under the shared worker lock can clear a block.
    if not _PROGRESS.exists():
        return
    job = json.loads(_PROGRESS.read_text(encoding="utf-8"))
    retry = job.get("retry")
    if not retry or retry["module"] not in completed or job.get("pending_marks"):
        return
    done = set(job["completed"]) | set(job["skipped"]) | set(completed)
    if "futures_report" in completed:
        # The standalone report pipeline synchronizes minutes internally.
        done.add("futures_kbar")
    if set(job["modules"]) <= done:
        _PROGRESS.unlink()
    else:
        job["completed"] = [m for m in job["modules"] if m in done and m not in job["skipped"]]
        job.pop("retry")
        _write_job(job)


# 三大區塊與其中項目。前端直接讀這份 catalog，避免 UI 與後端名稱分叉。
UPDATE_SECTIONS = (
    {
        "id": "raw",
        "name": "原始資料",
        "icon": "bi-database-down",
        "description": "更新加權指數與台指期日資料／報表來源。",
        "items": (
            {"id": "taiex_report", "name": "加權指數日資料", "ttl_minutes": 10},
            {"id": "futures_report", "name": "台指期日資料", "ttl_minutes": 10},
        ),
    },
    {
        "id": "kline",
        "name": "K 線",
        "icon": "bi-bar-chart-steps",
        "description": "增量更新一分 K；近期區間會回看以補齊遲到資料。",
        "items": (
            {"id": "taiex_kbar", "name": "加權指數分 K", "ttl_minutes": 5},
            {"id": "futures_kbar", "name": "台指期分 K", "ttl_minutes": 5},
        ),
    },
    {
        "id": "foreign",
        "name": "外國股市資料",
        "icon": "bi-globe-americas",
        "description": "FinMind 美股日資料；只補資料庫最新日期附近，不重抓完整歷史。",
        "items": (
            {"id": "us_ixic", "name": "NASDAQ", "symbol": "^IXIC", "ttl_minutes": 360},
            {"id": "us_sox", "name": "費城半導體", "symbol": "^SOX", "ttl_minutes": 360},
            {"id": "us_dji", "name": "道瓊", "symbol": "^DJI", "ttl_minutes": 360},
            {"id": "us_gspc", "name": "S&P 500", "symbol": "^GSPC", "ttl_minutes": 360},
            {"id": "us_vix", "name": "VIX", "symbol": "^VIX", "ttl_minutes": 360},
            {"id": "us_tsm", "name": "TSM ADR", "symbol": "TSM", "ttl_minutes": 360},
        ),
    },
    {
        "id": "other",
        "name": "其他資料",
        "icon": "bi-collection",
        "description": "獨立更新尚未併入報表總表的研究資料。",
        "items": (
            {
                "id": "tw_margin_maintenance",
                "name": "大盤融資維持率",
                "ttl_minutes": 360,
            },
        ),
    },
)

UPDATE_ITEMS = {
    item["id"]: {**item, "section_id": section["id"], "section_name": section["name"]}
    for section in UPDATE_SECTIONS
    for item in section["items"]
}
UPDATE_NAMES = {module: meta["name"] for module, meta in UPDATE_ITEMS.items()}
DEFAULT_UPDATE_ORDER = tuple(UPDATE_NAMES)
CACHE_PREFIX = "dashboard_update:"

_LOCK = threading.Lock()
_STATE_LOCK = threading.Lock()
_STATE = {
    "running": False,
    "step": "idle",
    "message": "尚未執行更新",
    "started_at": None,
    "finished_at": None,
    "error": None,
    "modules": [],
    "completed_modules": [],
    "skipped_modules": [],
    "results": {},
    "current_index": 0,
    "total_modules": 0,
    "force": False,
}


def _set_state(**values) -> None:
    with _STATE_LOCK:
        _STATE.update(values)


def get_report_update_status() -> dict:
    with _STATE_LOCK:
        return dict(_STATE)


def _cache_name(module: str) -> str:
    return f"{CACHE_PREFIX}{module}"


def _get_cache_rows() -> dict[str, dict]:
    try:
        frame = db.query_to_df(
            """
            SELECT cache_name, refreshed_at, row_count, elapsed_seconds
            FROM core.report_cache_status
            WHERE cache_name LIKE ?
            """,
            (f"{CACHE_PREFIX}%",),
        )
    except Exception:
        return {}
    rows: dict[str, dict] = {}
    for row in frame.to_dict("records"):
        module = str(row["cache_name"])[len(CACHE_PREFIX):]
        refreshed = row.get("refreshed_at")
        rows[module] = {
            "refreshed_at": None if refreshed is None else refreshed.isoformat(timespec="seconds"),
            "row_count": int(row.get("row_count") or 0),
            "elapsed_seconds": row.get("elapsed_seconds"),
        }
    return rows


def _last_refresh(module: str) -> datetime | None:
    value = db.query_single_value(
        "SELECT refreshed_at FROM core.report_cache_status WHERE cache_name = ?",
        (_cache_name(module),),
    )
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value))


def _is_fresh(module: str) -> bool:
    ttl = int(UPDATE_ITEMS[module].get("ttl_minutes", 0))
    if ttl <= 0:
        return False
    try:
        refreshed = _last_refresh(module)
    except Exception:
        return False
    return refreshed is not None and datetime.now() - refreshed < timedelta(minutes=ttl)


def _mark_refresh(module: str, row_count: int, elapsed_seconds: float) -> None:
    ok = db.execute_sql(
        """
        INSERT INTO core.report_cache_status (cache_name, refreshed_at, row_count, elapsed_seconds)
        VALUES (?, CURRENT_TIMESTAMP, ?, ?)
        ON CONFLICT (cache_name) DO UPDATE SET
            refreshed_at = EXCLUDED.refreshed_at,
            row_count = EXCLUDED.row_count,
            elapsed_seconds = EXCLUDED.elapsed_seconds
        """,
        (_cache_name(module), int(row_count), float(elapsed_seconds)),
    )
    if not ok:
        print(f"[Dashboard 更新快取] 無法記錄 {module} 的完成時間；不影響資料更新結果。")


def get_update_catalog() -> dict:
    cache = _get_cache_rows()
    sections = []
    for section in UPDATE_SECTIONS:
        items = []
        for item in section["items"]:
            module = item["id"]
            items.append({**item, "cache": cache.get(module)})
        sections.append({
            "id": section["id"],
            "name": section["name"],
            "icon": section["icon"],
            "description": section["description"],
            "items": items,
        })
    return {"sections": sections, "status": get_report_update_status()}


def _normalize_modules(modules: Iterable[str] | None) -> tuple[str, ...]:
    values = list(modules or ("taiex_report", "futures_report"))
    seen: set[str] = set()
    ordered: list[str] = []
    for value in values:
        module = str(value).strip()
        if not module or module in seen:
            continue
        if module not in UPDATE_ITEMS:
            raise ValueError(f"不支援的更新模組：{module}")
        seen.add(module)
        ordered.append(module)
    if not ordered:
        raise ValueError("請至少選擇一個更新模組")
    if "futures_report" in ordered and "futures_kbar" in ordered:
        if ordered.index("futures_report") < ordered.index("futures_kbar"):
            ordered.remove("futures_kbar")
            ordered.insert(ordered.index("futures_report"), "futures_kbar")
    return tuple(ordered)


def _row_count_from_result(result) -> int:
    if result is None:
        return 0
    if hasattr(result, "shape"):
        return int(result.shape[0])
    if isinstance(result, dict):
        total = 0
        for value in result.values():
            if hasattr(value, "shape"):
                total += int(value.shape[0])
            elif isinstance(value, (int, float)):
                total += int(value)
        return total
    try:
        return int(len(result))
    except Exception:
        return 0


def _run_module(module: str, *, selected_modules: set[str]) -> tuple[int, dict]:
    if module == "taiex_report":
        from main.stock_report_taiex import run_report_pipeline
        result = run_report_pipeline(export_csv=False)
        return _row_count_from_result(result), {}

    if module == "taiex_kbar":
        from main.intraday_pipeline import update_taiex_kbar_1m
        result = update_taiex_kbar_1m(datetime.now())
        return _row_count_from_result(result), {}

    if module == "futures_report":
        from main.futures import run_report_pipeline
        # 同一輪若另有 futures_kbar，就不要在報表流程裡再打一輪 Tick API。
        result = run_report_pipeline(
            refresh_cache=False,
            export_csv=False,
            sync_intraday="futures_kbar" not in selected_modules,
        )
        return _row_count_from_result(result), {}

    if module == "futures_kbar":
        from main.intraday_pipeline import update_tx_kbar_1m
        result = update_tx_kbar_1m(
            datetime.now(),
            refresh_turning="futures_report" not in selected_modules,
        )
        return _row_count_from_result(result), {}

    if module == "tw_margin_maintenance":
        from module.margin_maintenance import update_taiwan_total_margin_maintenance

        result = update_taiwan_total_margin_maintenance(datetime.now())
        return int(result.written_rows), {
            "requested_start": result.requested_start.isoformat(),
            "requested_end": result.requested_end.isoformat(),
            "first_date": None if result.first_date is None else result.first_date.isoformat(),
            "last_date": None if result.last_date is None else result.last_date.isoformat(),
        }

    raise ValueError(f"模組 {module} 必須由批次更新器處理")


def _run_us_batch(modules: list[str]) -> dict[str, dict]:
    from module.us_market import update_us_stock_daily_incremental

    symbols = [UPDATE_ITEMS[module]["symbol"] for module in modules]
    by_symbol = update_us_stock_daily_incremental(symbols, datetime.now(), lookback_days=7)
    return {
        module: by_symbol.get(UPDATE_ITEMS[module]["symbol"], {})
        for module in modules
    }


def _run(modules: tuple[str, ...], force: bool, automatic=False, saved=None, dispatch_id=None) -> None:
    token = ac_power.automatic.set(automatic)
    completed = list((saved or {}).get("completed", []))
    skipped = list((saved or {}).get("skipped", []))
    results: dict[str, dict] = {}
    selected_set = set(modules)
    marks = dict((saved or {}).get("pending_marks", {}))
    retry = (saved or {}).get("retry")
    module = modules[0]

    def use_cache(name):
        # A timestamp predating a known failure cannot prove it has recovered.
        if force or (retry and name == retry["module"]):
            return False
        if name == "futures_report" and "futures_kbar" in completed:
            return False
        return _is_fresh(name)

    def save():
        if automatic:
            _write_job(dict(modules=modules, force=force, completed=completed, dispatch_id=dispatch_id,
                            skipped=skipped, pending_marks=marks, retry=retry))

    def flush_marks():
        # A module can commit before its cache timestamp is written.
        save()
        for name in list(marks):
            ac_power.checkpoint()
            _mark_refresh(name, *marks[name])
            del marks[name]
            save()

    try:
        # Older checkpoints could finish/skip the report before its minute bars.
        if "futures_kbar" in modules and "futures_kbar" not in completed + skipped:
            for group in (completed, skipped):
                if "futures_report" in group:
                    group.remove("futures_report")
                    marks.pop("futures_report", None)
        flush_marks()
        remaining = [m for m in modules if m not in completed and m not in skipped]
        index = 0
        while index < len(remaining):
            ac_power.checkpoint()
            module = remaining[index]

            if module.startswith("us_"):
                batch: list[str] = []
                while index < len(remaining) and remaining[index].startswith("us_"):
                    candidate = remaining[index]
                    if use_cache(candidate):
                        skipped.append(candidate)
                        results[candidate] = {"status": "cached"}
                    else:
                        batch.append(candidate)
                    index += 1
                if batch:
                    module = batch[0]
                    ac_power.checkpoint()
                    _set_state(
                        step=batch[0],
                        current_index=len(completed) + len(skipped) + 1,
                        message=f"正在更新外國股市資料（{len(batch)} 項）…",
                    )
                    started = time.perf_counter()
                    batch_result = _run_us_batch(batch)
                    elapsed = time.perf_counter() - started
                    each_elapsed = elapsed / max(1, len(batch))
                    for candidate in batch:
                        info = batch_result.get(candidate, {})
                        rows = int(info.get("written_rows") or info.get("rows") or 0)
                        marks[candidate] = (rows, each_elapsed)
                        completed.append(candidate)
                        results[candidate] = {"status": "updated", **info}
                    flush_marks()
                    _set_state(completed_modules=list(completed), skipped_modules=list(skipped), results=dict(results))
                save()
                continue

            _set_state(
                step=module,
                current_index=len(completed) + len(skipped) + 1,
                message=f"正在更新{UPDATE_NAMES[module]}…",
            )
            if use_cache(module):
                skipped.append(module)
                save()
                results[module] = {"status": "cached"}
                _set_state(skipped_modules=list(skipped), results=dict(results))
                index += 1
                continue

            started = time.perf_counter()
            ac_power.checkpoint()
            rows, details = _run_module(module, selected_modules=selected_set)
            elapsed = time.perf_counter() - started
            completed.append(module)
            marks[module] = (rows, elapsed)
            flush_marks()
            results[module] = {"status": "updated", "rows": rows, "elapsed_seconds": round(elapsed, 3), **details}
            _set_state(completed_modules=list(completed), results=dict(results))
            index += 1

        if automatic:
            # Retain a durable acknowledgement until the dispatcher can reconnect.
            if dispatch_id:
                _PROGRESS.replace(_PROGRESS.with_suffix(".completed.json"))
            else:
                _PROGRESS.unlink(missing_ok=True)
        else:
            try:
                _manual_recovery(completed)
            except (OSError, ValueError, KeyError, TypeError):
                traceback.print_exc()
        updated_names = "、".join(UPDATE_NAMES[module] for module in completed)
        if skipped:
            cached_names = "、".join(UPDATE_NAMES[module] for module in skipped)
            message = f"更新完成；已更新：{updated_names or '無'}；快取略過：{cached_names}"
        else:
            message = f"{updated_names}更新完成"
        _set_state(
            running=False,
            step="completed",
            message=message,
            current_index=len(modules),
            completed_modules=list(completed),
            skipped_modules=list(skipped),
            results=dict(results),
            finished_at=datetime.now().isoformat(timespec="seconds"),
        )
    except ac_power.PowerPause:
        _set_state(running=False, step="paused", message="等待接回 AC 後補漏",
                   completed_modules=completed, skipped_modules=skipped,
                   finished_at=datetime.now().isoformat(timespec="seconds"))
    except Exception as exc:
        if automatic:
            failed = next(iter(marks), module)
            key = hashlib.sha256(f"{failed}:{type(exc).__name__}:{exc}".encode()).hexdigest()
            count = retry["count"] + 1 if retry and retry["key"] == key else 1
            due = time.time() + 60 * _DELAYS[count-1] if count <= len(_DELAYS) else None
            retry = dict(module=failed, key=key, count=count, next_at=due)
            # Missing turning inputs require fresh bars on the next eligible attempt.
            if (failed == "futures_report" and "跨日稽核失敗" in str(exc)
                    and "夜盤轉折" in str(exc)):
                for group in (completed, skipped):
                    if "futures_kbar" in group:
                        group.remove("futures_kbar")
            try:
                save()
            except OSError:
                _set_state(running=False, step="failed", error="無法儲存重試狀態",
                           message="請檢查進度檔寫入權限")
                return
            _set_state(**_retry_status(retry), error=str(exc), completed_modules=completed,
                       skipped_modules=skipped, results=results,
                       finished_at=datetime.now().isoformat(timespec="seconds"))
            return
        if getattr(exc, "is_data_pending", False):
            _set_state(
                running=False,
                step="pending",
                message=str(exc),
                error=None,
                completed_modules=list(completed),
                skipped_modules=list(skipped),
                results=dict(results),
                finished_at=datetime.now().isoformat(timespec="seconds"),
            )
        else:
            traceback.print_exc()
            _set_state(
                running=False,
                step="failed",
                message=f"更新失敗：{exc}",
                error=str(exc),
                completed_modules=list(completed),
                skipped_modules=list(skipped),
                results=dict(results),
                finished_at=datetime.now().isoformat(timespec="seconds"),
            )
    finally:
        ac_power.automatic.reset(token)
        _LOCK.release()


def start_report_update(
    modules: list[str] | tuple[str, ...] | None = None,
    *,
    force: bool = False,
    automatic: bool = False,
    dispatch_id: str | None = None,
) -> dict:
    if automatic and not ac_power.plugged_in():
        return {"running": False, "step": "paused", "message": "未確認 AC 供電"}
    ordered = _normalize_modules(modules)
    if not _LOCK.acquire(blocking=False):
        return get_report_update_status()
    saved = None
    try:
        if automatic:
            if _PROGRESS.exists():
                saved = json.loads(_PROGRESS.read_text(encoding="utf-8"))
                dispatch_id = saved.get("dispatch_id")
                status = _retry_status(saved["retry"]) if saved.get("retry") else None
                if status:
                    _set_state(**status)
                    _LOCK.release()
                    return status
                ordered = _normalize_modules(saved["modules"])
                force = saved["force"]
            elif modules is None:
                _LOCK.release()
                return {"running": False, "step": "idle"}
    except Exception:
        _LOCK.release()
        raise
    _set_state(
        automatic=automatic,
        failure_count=0, retry_at=None, failed_module=None,
        running=True,
        step="starting",
        message="正在準備更新…",
        started_at=datetime.now().isoformat(timespec="seconds"),
        finished_at=None,
        error=None,
        modules=list(ordered),
        completed_modules=[],
        skipped_modules=[],
        results={},
        current_index=0,
        total_modules=len(ordered),
        force=bool(force),
    )
    threading.Thread(
        target=_run,
        args=(ordered, bool(force), automatic, saved, dispatch_id),
        name="dashboard-global-update",
        daemon=not automatic,
    ).start()
    return get_report_update_status()
