"""数据画像 API —— 让前端知道"我们本地有什么数据"。"""
from __future__ import annotations

import contextlib
import json
import logging
import os
import threading
import time
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Literal, Optional

import polars as pl
from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field

from app.enriched_generation import EnrichedPublication
from app.indicators.pipeline import ENRICHED_COLUMNS
from app.market_time import cn_today
from app.services.data_status_cache import DataStatusCache
from app.services.local_strategy_config import focus_default_strategy_id
from app.services.pipeline_jobs import job_store
from app.services.strategy_date import latest_strategy_date

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/data", tags=["data"])


@router.get("/workload")
def get_workload(request: Request) -> dict:
    """进程级请求/实际计算计数, 不含用户参数; 沿用面板认证。"""
    from app.services import minute_shared_pull, screener_work, strategy_run_queue
    from app.services.heavy_job_limiter import shared_heavy_job_limiter
    from app.services.workload import workload

    result = workload.snapshot()
    result["resources"] = {
        "heavy_jobs": shared_heavy_job_limiter.snapshot(),
        "strategy_queue": strategy_run_queue.MANAGER.snapshot(),
        "strategy_results": screener_work.batch_results.cache_info(),
        "minute_results": minute_shared_pull.cache_info(),
    }
    qs = getattr(request.app.state, "quote_service", None)
    if qs is not None:
        result["resources"]["sse"] = qs.stream_versions()
    return result


class IntegrityScanIn(BaseModel):
    lookback_days: int = Field(default=30, ge=1, le=366)
    asset_types: list[Literal["stock", "etf", "index"]] | None = Field(default=None, min_length=1, max_length=3)


class IntegrityRepairIn(BaseModel):
    report_id: str = Field(pattern=r"^[a-f0-9]{32}$")


def _start_integrity_job(request: Request, operation: Callable, *, repair: bool) -> dict:
    from app.services.pipeline_jobs import (
        JobCancelledError,
        release_run_slot,
        run_with_capacity,
        try_acquire_run_slot,
    )

    job_id, is_new = job_store.create()
    if not is_new:
        raise HTTPException(status_code=409, detail="已有数据任务正在运行, 请等待完成后再自检或修补")

    def progress(stage, pct, message, **kwargs):
        job_store.progress(job_id, stage, pct, message, **kwargs)

    def run():
        qs = getattr(request.app.state, "quote_service", None)
        with qs.paused() if repair and qs else contextlib.nullcontext():
            return operation(progress)

    def execute():
        try:
            if not try_acquire_run_slot(job_id):
                job_store.fail(job_id, "已有数据任务尚未结束, 请稍后重试")
                return
            report = run_with_capacity(job_id, run)
            job_store.succeed(job_id, {"integrity_report": report})
        except JobCancelledError:
            pass
        except Exception as exc:
            logger.exception("日K自检/修补失败: %s", job_id)
            job_store.fail(job_id, str(exc))
        finally:
            release_run_slot(job_id)
            invalidate_data_cache()
            qs = getattr(request.app.state, "quote_service", None)
            notify = getattr(qs, "notify_daily_integrity_updated", None)
            if callable(notify):
                from app.services.integrity_check import latest_report
                report = latest_report(request.app.state.repo.store.data_dir)
                notify(report["asset_types"] if report else [], data_changed=repair)

    try:
        threading.Thread(target=execute, daemon=True, name=f"integrity-{job_id}").start()
    except RuntimeError:
        job_store.fail(job_id, "无法启动数据自检任务")
        raise
    return {"job_id": job_id}


@router.get("/integrity")
def get_integrity_report(request: Request) -> dict:
    from app.services import daily_health
    from app.services.integrity_check import latest_report

    root = request.app.state.repo.store.data_dir
    return {"report": latest_report(root), "blocking_assets": sorted({
        e["asset_type"] for e in daily_health.snapshot(root)["entries"]
    }), "data_revisions": {
        asset: daily_health.revision(root, asset) for asset in daily_health.ASSET_LABELS
    }}


@router.post("/integrity/scan")
def scan_integrity(body: IntegrityScanIn, request: Request) -> dict:
    from app.services.integrity_check import run_check

    root = request.app.state.repo.store.data_dir
    return _start_integrity_job(request, lambda progress: run_check(
        root, lookback_days=body.lookback_days, asset_types=body.asset_types, on_progress=progress,
    ), repair=False)


@router.post("/integrity/repair")
def repair_integrity(body: IntegrityRepairIn, request: Request) -> dict:
    from app.data_providers import custom
    from app.data_providers.capability_set import Cap
    from app.services import preferences
    from app.services.integrity_check import latest_report, run_repair

    state = request.app.state
    report = latest_report(state.repo.store.data_dir)
    if report is None or report.get("id") != body.report_id:
        raise HTTPException(status_code=409, detail="自检报告已变化, 请重新自检后再修补")
    if not report.get("repairable_count"):
        raise HTTPException(status_code=400, detail="当前没有可自动修补的问题")
    provider = preferences.get_daily_data_provider()
    custom_daily = provider != "tickflow" and custom.provider_has_dataset(provider, "daily")
    if not custom_daily and not state.capabilities.has(Cap.KLINE_DAILY_BATCH):
        raise HTTPException(status_code=403, detail="当前日K数据源不可用, 请先检查数据源配置")
    return _start_integrity_job(request, lambda progress: run_repair(
        state.repo, state.capabilities, body.report_id, on_progress=progress,
    ), repair=True)

# 表统计仍沿用 TTL + 写入事件失效; 请求只返回快照, 重统计由单个后台线程执行。
_TABLE_TTLS = {
    name: 120.0 if name == "minute" else 30.0
    for name in (
        "daily", "enriched", "index_daily", "index_enriched", "index_instruments",
        "etf_daily", "etf_enriched", "etf_instruments", "minute", "adj_factor",
        "instruments", "financials", "auction_snapshot",
    )
}
_status_cache = DataStatusCache({**_TABLE_TTLS, "storage": 60.0, "last_runs": float("inf")})


def invalidate_data_cache(table: str | None = None, *, discard_stale: bool = False) -> None:
    """写入后标记统计过期; 普通刷新保留旧快照, 清空数据时丢弃旧值。"""
    _status_cache.invalidate(table, discard_stale=discard_stale)


def invalidate_storage_cache() -> None:
    """向后兼容入口 — 清全部缓存。新代码请用 invalidate_data_cache(table)。"""
    invalidate_data_cache(None)


def _safe_aggregate(repo, view: str) -> dict | None:
    """聚合视图基础统计;视图不存在或为空时返 None。"""
    try:
        row = repo.execute_one(
            f"""SELECT count(*) AS rows,
                       min(date) AS earliest,
                       max(date) AS latest,
                       count(DISTINCT symbol) AS symbols,
                       count(DISTINCT date) AS trading_days
                FROM {view}"""
        )
    except Exception as e:  # noqa: BLE001
        logger.debug("aggregate %s failed: %s", view, e)
        return None
    if not row or not row[0]:
        return None
    return {
        "rows": int(row[0]),
        "earliest_date": str(row[1]) if row[1] else None,
        "latest_date": str(row[2]) if row[2] else None,
        "symbols_covered": int(row[3] or 0),
        "trading_days": int(row[4] or 0),
    }


def _latest_partition_stats(root: Path, latest: str) -> tuple[int, int]:
    """读取最新分区的实际行数和标的数，不扫描全历史。"""
    import polars as pl
    import pyarrow.parquet as pq

    files = sorted((root / f"date={latest}").glob("*.parquet"))
    if not files:
        return 0, 0
    try:
        rows = sum(int(pq.ParquetFile(path).metadata.num_rows) for path in files)
        symbols = int(pl.read_parquet(files, columns=["symbol"])["symbol"].n_unique())
        return rows, symbols
    except Exception as e:  # noqa: BLE001
        logger.debug("latest partition stats failed(%s): %s", root, e)
        return 0, 0


def _safe_aggregate_daily(repo, view: str = "kline_daily") -> dict | None:
    """日K轻量统计 — 只读取最新分区的 symbol 列。

    symbols_covered 必须表示实际数据覆盖，不能用 instruments 总数冒充。
    """
    daily_dir = repo.store.data_dir / "kline_daily"
    if not daily_dir.exists():
        return None
    dates: list[str] = []
    for d in daily_dir.iterdir():
        if d.is_dir() and d.name.startswith("date="):
            dates.append(d.name[5:])
    if not dates:
        return None
    dates.sort()

    latest_rows, symbols = _latest_partition_stats(daily_dir, dates[-1])

    return {
        "rows": 0,
        "latest_rows": latest_rows,
        "earliest_date": dates[0],
        "latest_date": dates[-1],
        "symbols_covered": symbols,
        "trading_days": len(dates),
    }


def _safe_aggregate_enriched(repo) -> dict | None:
    """Enriched 轻量统计 — 只读取最新分区的 symbol 列。

    字段数从 DESCRIBE 读 schema（不碰数据），毫秒级。
    日期范围从分区目录名获取（同 minute 策略），不读任何 parquet。
    symbols_covered 表示最新分区实际覆盖。
    """
    # 字段数：读 schema，不碰数据
    fields = 0
    try:
        cols = repo.execute_all("DESCRIBE kline_enriched")
        fields = len(cols)
    except Exception:  # noqa: BLE001
        pass

    # 日期范围：从分区目录名获取，不扫数据
    enriched_dir = repo.store.data_dir / "kline_daily_enriched"
    if not enriched_dir.exists():
        return None
    dates: list[str] = []
    for d in enriched_dir.iterdir():
        if d.is_dir() and d.name.startswith("date="):
            dates.append(d.name[5:])
    if not dates:
        return None
    dates.sort()

    latest_rows, symbols = _latest_partition_stats(enriched_dir, dates[-1])

    return {
        "rows": 0,
        "latest_rows": latest_rows,
        "fields": fields,
        "earliest_date": dates[0],
        "latest_date": dates[-1],
        "symbols_covered": symbols,
        "trading_days": len(dates),
    }


_AUCTION_FIELDS = (
    "auction_result_price",
    "auction_tick_seconds",
    "auction_trade_pressure_score",
)


def _safe_aggregate_auction_snapshot(repo) -> dict | None:
    """竞价快照客观状态灯 — 只读分区目录名与最新分区 schema，毫秒级。

    不复读秒级明细、不触发任何拉取或推送；仅回答「本地有哪些竞价数据」。
    字段来自 eltdx 0x056A 竞价过程回填，落在 kline_daily_enriched 宽表。
    """
    enriched_dir = repo.store.data_dir / "kline_daily_enriched"
    if not enriched_dir.exists():
        return None
    dates: list[str] = []
    for d in enriched_dir.iterdir():
        if d.is_dir() and d.name.startswith("date="):
            dates.append(d.name[5:])
    if not dates:
        return None
    dates.sort()

    latest = dates[-1]
    part = enriched_dir / f"date={latest}" / "part.parquet"
    fields: list[str] = []
    populated = 0
    if part.exists():
        try:
            schema = pl.read_parquet_schema(part)
            fields = [f for f in _AUCTION_FIELDS if f in schema]
            if fields:
                df = pl.read_parquet(part, columns=fields)
                populated = df.filter(pl.col(fields[0]).is_not_null()).height
        except Exception as e:  # noqa: BLE001
            logger.debug("auction snapshot aggregate failed: %s", e)

    # 竞价字段是后期回填的，最早分区不带该字段；正序只读 schema 找真实起点。
    # 找到第一个命中即停，最坏扫描全部分区的 parquet 元数据（不读数据）。
    auction_earliest: str | None = None
    if fields:
        for d_str in dates:
            candidate = enriched_dir / f"date={d_str}" / "part.parquet"
            if not candidate.exists():
                continue
            try:
                if _AUCTION_FIELDS[1] in pl.read_parquet_schema(candidate):
                    auction_earliest = d_str
                    break
            except Exception as e:  # noqa: BLE001
                logger.debug("auction earliest probe failed: %s", e)
                continue

    return {
        "available": bool(fields),
        "fields": fields,
        "latest_date": latest,
        "earliest_date": auction_earliest,
        "partition_days": len(dates),
        "latest_populated": populated,
        "source": "eltdx_0x056a",
    }


def _count_instruments_symbols(repo) -> int:
    """从 instruments 小表取标的数（~5000行，毫秒级）。"""
    try:
        sym_row = repo.execute_one(
            "SELECT count(DISTINCT symbol) FROM instruments"
        )
        if sym_row and sym_row[0]:
            return int(sym_row[0])
    except Exception:  # noqa: BLE001
        pass
    return 0


def _safe_aggregate_instruments(repo) -> dict | None:
    """instruments 视图统计(无 date 列,用 as_of)。"""
    try:
        row = repo.execute_one(
            """SELECT count(*) AS rows,
                      count(DISTINCT symbol) AS symbols,
                      max(as_of) AS latest_as_of,
                      count_if(name IS NOT NULL AND name != '') AS named
               FROM instruments"""
        )
    except Exception as e:  # noqa: BLE001
        logger.debug("aggregate instruments failed: %s", e)
        return None
    if not row or not row[0]:
        return None
    return {
        "rows": int(row[0]),
        "symbols_covered": int(row[1] or 0),
        "latest_as_of": str(row[2]) if row[2] else None,
        "named": int(row[3] or 0),
    }


def _safe_aggregate_index_daily(repo) -> dict | None:
    """指数日K统计。指数数据量较小，直接读取 parquet 元数据统计真实行数。"""
    return _safe_aggregate(repo, "kline_index_daily")


def _safe_aggregate_index_enriched(repo) -> dict | None:
    """指数 enriched 统计。指数数据量较小，直接读取 parquet 元数据统计真实行数。"""
    fields = 0
    try:
        cols = repo.execute_all("DESCRIBE kline_index_enriched")
        fields = len(cols)
    except Exception:  # noqa: BLE001
        pass
    stats = _safe_aggregate(repo, "kline_index_enriched")
    if not stats:
        return None
    return {**stats, "fields": fields}


def _safe_aggregate_index_instruments(repo) -> dict | None:
    """指数 instruments 视图统计。"""
    try:
        row = repo.execute_one(
            """SELECT count(*) AS rows,
                      count(DISTINCT symbol) AS symbols,
                      count_if(name IS NOT NULL AND name != '') AS named
               FROM instruments_index"""
        )
    except Exception as e:  # noqa: BLE001
        logger.debug("aggregate instruments_index failed: %s", e)
        return None
    if not row or not row[0]:
        return None
    return {
        "rows": int(row[0]),
        "symbols_covered": int(row[1] or 0),
        "latest_as_of": None,
        "named": int(row[2] or 0),
    }


def _safe_aggregate_etf_instruments(repo) -> dict | None:
    """ETF instruments 统计 — 优先独立 instruments_etf，兼容旧 instruments_index。"""
    queries = [
        """SELECT count(*) AS rows,
                  count(DISTINCT symbol) AS symbols,
                  count_if(name IS NOT NULL AND name != '') AS named
           FROM instruments_etf""",
        """SELECT count(*) AS rows,
                  count(DISTINCT symbol) AS symbols,
                  count_if(name IS NOT NULL AND name != '') AS named
           FROM instruments_index
           WHERE asset_type = 'etf'""",
    ]
    for sql in queries:
        try:
            row = repo.execute_one(sql)
        except Exception as e:  # noqa: BLE001
            logger.debug("aggregate etf instruments fallback failed: %s", e)
            continue
        if row and row[0]:
            return {
                "rows": int(row[0]),
                "symbols_covered": int(row[1] or 0),
                "latest_as_of": None,
                "named": int(row[2] or 0),
            }
    return None


def _safe_aggregate_etf_enriched(repo) -> dict | None:
    """ETF enriched 统计 — 独立 kline_etf_enriched。"""
    fields = 0
    try:
        cols = repo.execute_all("DESCRIBE kline_etf_enriched")
        fields = len(cols)
    except Exception:  # noqa: BLE001
        pass
    stats = _safe_aggregate(repo, "kline_etf_enriched")
    if not stats:
        return None
    return {**stats, "fields": fields}


def _safe_aggregate_etf_daily(repo) -> dict | None:
    """ETF 日K统计 — 优先独立 kline_etf_daily，兼容旧 index 存储。"""
    queries = [
        """SELECT count(*) AS rows,
                  min(date) AS earliest,
                  max(date) AS latest,
                  count(DISTINCT symbol) AS symbols,
                  count(DISTINCT date) AS trading_days
           FROM kline_etf_daily""",
        """SELECT count(*) AS rows,
                  min(date) AS earliest,
                  max(date) AS latest,
                  count(DISTINCT symbol) AS symbols,
                  count(DISTINCT date) AS trading_days
           FROM kline_index_daily
           WHERE symbol IN (
               SELECT DISTINCT symbol FROM instruments_index WHERE asset_type = 'etf'
           )""",
    ]
    for sql in queries:
        try:
            row = repo.execute_one(sql)
        except Exception as e:  # noqa: BLE001
            logger.debug("aggregate etf daily fallback failed: %s", e)
            continue
        if row and row[0]:
            return {
                "rows": int(row[0]),
                "earliest_date": str(row[1]) if row[1] else None,
                "latest_date": str(row[2]) if row[2] else None,
                "symbols_covered": int(row[3] or 0),
                "trading_days": int(row[4] or 0),
            }
    return None


def _safe_aggregate_adj_factor(repo) -> dict | None:
    """adj_factor 视图统计,日期范围对齐日 K 覆盖区间。"""
    try:
        # 取日 K 的日期范围作为过滤条件
        dr = repo.execute_one(
            "SELECT min(date), max(date) FROM kline_daily"
        )
        if not dr or not dr[0]:
            return None
        d_min, d_max = dr[0], dr[1]
        row = repo.execute_one(
            """SELECT count(*) AS rows,
                      count(DISTINCT symbol) AS symbols,
                      count(DISTINCT trade_date) AS trading_days
               FROM adj_factor
               WHERE trade_date BETWEEN ? AND ?""",
            [str(d_min), str(d_max)],
        )
        if not row or not row[0]:
            return None
        return {
            "rows": int(row[0]),
            "symbols_covered": int(row[1]) if isinstance(row[1], (int, float)) else 0,
            "earliest_date": str(d_min),
            "latest_date": str(d_max),
            "trading_days": int(row[2] or 0),
        }
    except Exception as e:  # noqa: BLE001
        logger.debug("aggregate adj_factor failed: %s", e)
        return None


def _safe_aggregate_minute(repo) -> dict | None:
    """kline_minute 统计 — 日期范围加最新分区覆盖。

    只读取最新分区的 symbol 列，避免扫描全部分钟历史。
    """
    minute_dir = repo.store.data_dir / "kline_minute"
    if not minute_dir.exists():
        return None

    # 从 date=YYYY-MM-DD 目录名提取交易日
    dates: list[str] = []
    for d in minute_dir.iterdir():
        if d.is_dir() and d.name.startswith("date="):
            dates.append(d.name[5:])

    if not dates:
        return None

    dates.sort()
    latest_rows, symbols = _latest_partition_stats(minute_dir, dates[-1])
    return {
        "rows": 0,  # 不再查询行数
        "latest_rows": latest_rows,
        "earliest_date": dates[0],
        "latest_date": dates[-1],
        "symbols_covered": symbols,
        "trading_days": len(dates),
    }


def _safe_aggregate_financials(repo) -> dict | None:
    """财务数据统计 — 检查各表文件是否存在及行数。"""
    data_dir = repo.store.data_dir
    tables_info: dict[str, dict] = {}
    total_rows = 0

    for table in ("metrics", "income", "balance_sheet", "cash_flow", "shares"):
        path = data_dir / "financials" / table / "part.parquet"
        if path.exists():
            try:
                import polars as pl
                df = pl.read_parquet(path, glob=False, columns=["symbol"])
                rows = len(df)
                symbols = df["symbol"].n_unique() if not df.is_empty() else 0
                tables_info[table] = {"rows": rows, "symbols": symbols}
                total_rows += rows
            except Exception:
                tables_info[table] = {"rows": 0, "symbols": 0}
        else:
            tables_info[table] = {"rows": 0, "symbols": 0}

    if total_rows == 0:
        return None

    return {
        "rows": total_rows,
        "tables": tables_info,
    }


def _scan_dir_stats(dirpath: Path) -> tuple[int, float]:
    """单次遍历统计目录下文件数和总大小(MB)。比 rglob+stat 快很多。"""
    if not dirpath.exists():
        return 0, 0.0
    count = 0
    total = 0
    for entry in os.scandir(dirpath):
        if entry.is_dir(follow_symlinks=False):
            c, s = _scan_dir_recursive(entry)
            count += c
            total += s
        elif entry.is_file(follow_symlinks=False):
            try:
                total += entry.stat().st_size
            except OSError:
                pass
            count += 1
    return count, round(total / 1048576, 2)


def _scan_dir_recursive(entry: os.DirEntry) -> tuple[int, int]:
    """递归统计一个 DirEntry 下的文件数和总字节数。"""
    count = 0
    total = 0
    try:
        for sub in os.scandir(entry.path):
            if sub.is_dir(follow_symlinks=False):
                c, s = _scan_dir_recursive(sub)
                count += c
                total += s
            elif sub.is_file(follow_symlinks=False):
                try:
                    total += sub.stat().st_size
                except OSError:
                    pass
                count += 1
    except PermissionError:
        pass
    return count, total


def _compute_storage(data_dir: Path) -> dict:
    """单次遍历计算 storage 统计，避免多次 rglob。"""
    import os

    # 只统计关心的子目录
    subdirs = {
        "daily": data_dir / "kline_daily",
        "enriched": data_dir / "kline_daily_enriched",
        "index_daily": data_dir / "kline_index_daily",
        "index_enriched": data_dir / "kline_index_enriched",
        "index_instruments": data_dir / "instruments_index",
        "etf_daily": data_dir / "kline_etf_daily",
        "etf_enriched": data_dir / "kline_etf_enriched",
        "etf_instruments": data_dir / "instruments_etf",
        "etf_adj_factor": data_dir / "adj_factor_etf",
        "minute": data_dir / "kline_minute",
        "adj_factor": data_dir / "adj_factor",
        "instruments": data_dir / "instruments",
        "ext_data": data_dir / "ext_data",
    }
    stats = {}
    total_size = 0
    for key, d in subdirs.items():
        fc, sz = _scan_dir_stats(d)
        total_size += sz
        stats[f"{key}_files"] = fc
        stats[f"{key}_size_mb"] = sz

    # total: 再加上其他零散目录 (financials 有下方专属明细统计, 不在此列)
    other_dirs = ["pools", "backtest_results", "screener_results", "ai_cache"]
    for name in other_dirs:
        d = data_dir / name
        if d.exists():
            _, s = _scan_dir_stats(d)
            total_size += s

    # financials 单独统计 (明细与 total 各计入一次, 不得与其他目录循环重复累加)
    fin_dir = data_dir / "financials"
    if fin_dir.exists():
        fc, sz = _scan_dir_stats(fin_dir)
        stats["financials_files"] = fc
        stats["financials_size_mb"] = sz
        total_size += sz
    # 根目录散文件
    for entry in os.scandir(data_dir):
        if entry.is_file(follow_symlinks=False):
            try:
                total_size += entry.stat().st_size / 1048576
            except OSError:
                pass
    stats["total_size_mb"] = round(total_size, 2)
    return stats


def _next_cron_run(scheduler, job_id: str) -> str | None:
    """读 APScheduler 下次执行时间。"""
    if not scheduler:
        return None
    try:
        job = scheduler.get_job(job_id)
        if job and job.next_run_time:
            return job.next_run_time.isoformat(timespec="seconds")
    except Exception:  # noqa: BLE001
        pass
    return None


def _load_last_runs() -> dict[str, str | None]:
    """只在后台扫描任务记录, 与表统计一起发布。"""
    cache: dict[str, str | None] = {"last_instruments_run": None, "last_pipeline_run": None}
    for job in job_store.list_recent(limit=50):
        if job["status"] not in ("succeeded", "failed"):
            continue
        result = job.get("result") or {}
        if "instruments_rows" in result and cache["last_instruments_run"] is None:
            cache["last_instruments_run"] = job["finished_at"]
        if "daily_days" in result and cache["last_pipeline_run"] is None:
            cache["last_pipeline_run"] = job["finished_at"]
    return cache


def _data_pipeline_busy(request: Request) -> bool:
    """同步任务运行中或指标预热未完成 — /status 的重聚合应退化为纯缓存读。"""
    if not getattr(request.app.state, "indicators_ready", True):
        return True
    return job_store.active_status() in ("pending", "running")


def _last_finished(job_label: str) -> str | None:
    """最近一次该类型任务的完成时间 (focus 诊断用, 与 /status 的同名口径一致)。"""
    return _load_last_runs().get(f"last_{job_label}_run")


@router.get("/status")
async def status(request: Request) -> dict:
    repo = request.app.state.repo
    scheduler = getattr(request.app.state, "scheduler", None)
    data_dir = repo.store.data_dir
    latest_formal_date = latest_strategy_date(data_dir, "stock")

    aggregates = {
        "daily": _safe_aggregate_daily,
        "enriched": _safe_aggregate_enriched,
        "index_daily": _safe_aggregate_index_daily,
        "index_enriched": _safe_aggregate_index_enriched,
        "index_instruments": _safe_aggregate_index_instruments,
        "etf_daily": _safe_aggregate_etf_daily,
        "etf_enriched": _safe_aggregate_etf_enriched,
        "etf_instruments": _safe_aggregate_etf_instruments,
        "minute": _safe_aggregate_minute,
        "adj_factor": _safe_aggregate_adj_factor,
        "instruments": _safe_aggregate_instruments,
        "financials": _safe_aggregate_financials,
        "auction_snapshot": _safe_aggregate_auction_snapshot,
    }
    loaders = {name: lambda fetch=fetch: fetch(repo) for name, fetch in aggregates.items()}
    loaders["storage"] = lambda: _compute_storage(repo.store.data_dir)
    loaders["last_runs"] = _load_last_runs
    snapshot = _status_cache.snapshot(loaders, is_busy=lambda: _data_pipeline_busy(request))
    last_runs = snapshot.pop("last_runs") or {
        "last_instruments_run": None, "last_pipeline_run": None,
    }
    return {
        **snapshot,
        **last_runs,
        "next_instruments_run": _next_cron_run(scheduler, "pre_market_instruments"),
        "next_pipeline_run": _next_cron_run(scheduler, "daily_pipeline"),
        "next_minute_run":      _next_cron_run(scheduler, "minute_pipeline"),
        # enriched.latest_date 可能是盘中实时半成品；正式日线策略使用独立口径。
        "latest_strategy_date": latest_formal_date.isoformat() if latest_formal_date else None,
        "checked_at": datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "indicators_ready": getattr(request.app.state, "indicators_ready", True),
    }


@router.get("/focus-readiness")
def focus_readiness(
    request: Request,
    as_of: Optional[str] = Query(None, description="目标查询日期 YYYY-MM-DD，默认今天或最新策略日"),
) -> dict:
    """Focus 策略实时数据链路与全景健康状态诊断。"""
    repo = request.app.state.repo
    data_dir = repo.store.data_dir
    scheduler = getattr(request.app.state, "scheduler", None)
    latest_formal_date = latest_strategy_date(data_dir, "stock")
    target_date_str = as_of or (latest_formal_date.isoformat() if latest_formal_date else cn_today().isoformat())

    # 1. 基础个股维表
    inst = repo.get_instruments()
    total_universe = len(inst) if inst is not None and not inst.is_empty() else 5571

    # 2. 当日全市场日K
    daily_path = data_dir / "kline_daily" / f"date={target_date_str}" / "part.parquet"
    daily_count = 0
    if daily_path.exists():
        try:
            daily_count = len(pl.read_parquet(daily_path, columns=["symbol"]))
        except Exception:
            daily_count = 0
    daily_status = "ready" if daily_count >= 5000 else ("degraded" if daily_count > 0 else "missing")
    daily_pct = round(daily_count / total_universe * 100, 1) if total_universe > 0 else 0

    # 3. 当日全量指标 Enriched
    enriched_path = data_dir / "kline_daily_enriched" / f"date={target_date_str}" / "part.parquet"
    enriched_count = 0
    enriched_fields = 0
    if enriched_path.exists():
        try:
            df_enr = pl.read_parquet(enriched_path)
            enriched_count = len(df_enr)
            enriched_fields = len(df_enr.columns)
        except Exception:
            enriched_count = 0
    enriched_status = "ready" if enriched_count >= 5000 else ("degraded" if enriched_count > 0 else "missing")
    enriched_pct = round(enriched_count / total_universe * 100, 1) if total_universe > 0 else 0

    # 4. 当日分钟K
    min_path = data_dir / "kline_minute" / f"date={target_date_str}" / "part.parquet"
    minute_rows = 0
    minute_symbols = 0
    minute_max_time = None
    if min_path.exists():
        try:
            df_min = pl.read_parquet(min_path)
            minute_rows = len(df_min)
            if not df_min.is_empty():
                minute_symbols = df_min["symbol"].n_unique()
                minute_max_time = str(df_min["datetime"].max())
        except Exception:
            pass
    minute_status = "ready" if minute_symbols >= 5000 else ("degraded" if minute_symbols > 0 else "missing")
    minute_pct = round(minute_symbols / total_universe * 100, 1) if total_universe > 0 else 0

    # 5. 当日竞价成交分笔
    ticks_dir = data_dir / "quote_ticks" / f"date={target_date_str}" / "hour=09"
    ticks_count = 0
    ticks_status = "missing"
    if ticks_dir.exists():
        p_files = list(ticks_dir.glob("*.parquet"))
        if p_files:
            ticks_status = "ready"
            try:
                ticks_count = sum(len(pl.read_parquet(p, columns=["symbol"])) for p in p_files[:3])
            except Exception:
                pass

    # 6. Focus 三版本定版状态
    focus_sid = focus_default_strategy_id(data_dir)
    preview_info = {"exists": False, "total": 0, "created_at": None}
    final_info = {"exists": False, "final_total": 0, "preselect_total": 0, "preview_total": 0}
    if focus_sid:
        preview_file = data_dir / "user_data" / f"preview_{focus_sid}_{target_date_str}.json"
        final_file = data_dir / "user_data" / f"focus_three_versions_{focus_sid}_{target_date_str}.json"
        if preview_file.exists():
            try:
                p_data = json.loads(preview_file.read_text(encoding="utf-8"))
                preview_info = {
                    "exists": True,
                    "total": p_data.get("total", 0),
                    "created_at": p_data.get("created_at"),
                }
            except Exception:
                pass
        if final_file.exists():
            try:
                f_data = json.loads(final_file.read_text(encoding="utf-8"))
                final_info = {
                    "exists": True,
                    "final_total": f_data.get("summary", {}).get("final_total", 0),
                    "preselect_total": f_data.get("summary", {}).get("preselect_total", 0),
                    "preview_total": f_data.get("summary", {}).get("preview_total", 0),
                    "confirmed_count": f_data.get("summary", {}).get("confirmed_count", 0),
                }
            except Exception:
                pass

    # 7. 判定是否能够瞬间极速自愈 (当分钟K充足而日K/enriched残缺时)
    can_fast_reconstruct = bool(minute_symbols >= 5000 and (daily_count < 1000 or enriched_count < 1000))

    # 综合健康诊断
    if daily_status == "ready" and enriched_status == "ready":
        health = "healthy"
        health_message = f"{target_date_str} 全量日K与指标完全就绪 ({daily_count}/{total_universe} 只，{daily_pct}%)"
    elif can_fast_reconstruct:
        health = "can_reconstruct"
        health_message = f"{target_date_str} 分钟K已齐全({minute_symbols}只)，但日K/指标残缺({daily_count}只)，可点击一键极速补全"
    elif daily_count == 0 and minute_symbols == 0:
        health = "missing"
        health_message = f"{target_date_str} 尚未生成今日行情与日线数据，待收盘盘后同步"
    else:
        health = "degraded"
        health_message = f"{target_date_str} 数据部分残缺 (日K: {daily_count}只, 分钟K: {minute_symbols}只)"

    return {
        "as_of": target_date_str,
        "health": health,
        "health_message": health_message,
        "total_universe": total_universe,
        "can_fast_reconstruct": can_fast_reconstruct,
        "layers": {
            "instruments": {"count": total_universe, "status": "ready"},
            "quote_ticks": {"status": ticks_status, "count": ticks_count},
            "minute": {
                "count": minute_symbols,
                "rows": minute_rows,
                "pct": minute_pct,
                "max_time": minute_max_time,
                "status": minute_status,
            },
            "daily": {
                "count": daily_count,
                "pct": daily_pct,
                "status": daily_status,
            },
            "enriched": {
                "count": enriched_count,
                "fields": enriched_fields,
                "pct": enriched_pct,
                "status": enriched_status,
            },
        },
        "focus_stages": {
            "auction_0925": {"status": "ready" if ticks_status == "ready" else "missing", "label": "09:25 竞价确认"},
            "preview_1450": {"status": "ready" if preview_info["exists"] else "pending", "total": preview_info["total"], "label": "14:50 尾盘初选"},
            "close_1500": {"status": daily_status, "count": daily_count, "label": "15:00 收盘日K"},
            "final_1535": {"status": "ready" if final_info["exists"] else "pending", "final_total": final_info["final_total"], "preselect_total": final_info["preselect_total"], "label": "15:35 盘后定版"},
        },
        "scheduler": {
            "next_pipeline_run": _next_cron_run(scheduler, "daily_pipeline"),
            "last_pipeline_run": _last_finished("pipeline"),
        },
    }


@router.post("/fast-reconstruct-today")
def fast_reconstruct_today(
    request: Request,
    as_of: Optional[str] = Query(None, description="需要自愈聚合的交易日 YYYY-MM-DD，默认今天"),
):
    """当全量分钟K齐全时，极速(0.5秒)将本地分钟K聚合生成全量日K并重算 Enriched 和 Focus 三版本定版。"""
    repo = request.app.state.repo
    data_dir = repo.store.data_dir
    target_date_str = as_of or cn_today().isoformat()
    target_date = date.fromisoformat(target_date_str)

    min_path = data_dir / "kline_minute" / f"date={target_date_str}" / "part.parquet"
    if not min_path.exists():
        raise HTTPException(status_code=400, detail=f"本地未找到 {target_date_str} 的全量分钟K文件")

    t0 = time.perf_counter()
    df_m = pl.read_parquet(min_path)
    if df_m.is_empty():
        raise HTTPException(status_code=400, detail=f"{target_date_str} 的分钟K数据为空")

    # 1. 分钟线聚合出全量日K
    agg = (
        df_m.sort("datetime")
        .group_by("symbol")
        .agg([
            pl.first("open").alias("open"),
            pl.max("high").alias("high"),
            pl.min("low").alias("low"),
            pl.last("close").alias("close"),
            pl.sum("volume").alias("volume"),
            pl.sum("amount").alias("amount"),
        ])
        .with_columns(pl.lit(target_date).alias("date"))
    )

    # 2. 融合个股基础维表
    inst = repo.get_instruments()
    if inst is not None and not inst.is_empty():
        meta_cols = [c for c in inst.columns if c not in agg.columns]
        if meta_cols:
            agg = agg.join(inst.select(["symbol"] + meta_cols), on="symbol", how="left")

    # 3. 写入 kline_daily
    daily_dir = data_dir / "kline_daily" / f"date={target_date_str}"
    daily_dir.mkdir(parents=True, exist_ok=True)
    daily_file = daily_dir / "part.parquet"
    daily_tmp = daily_dir / "part.parquet.tmp"
    agg.write_parquet(daily_tmp)
    daily_tmp.replace(daily_file)

    # 4. 删除旧的残缺 enriched 分区，触发干净重算
    enr_dir = data_dir / "kline_daily_enriched" / f"date={target_date_str}"
    if enr_dir.exists():
        import shutil
        shutil.rmtree(enr_dir, ignore_errors=True)

    # 5. 调用 run_pipeline 快速增量生成 enriched 指标
    from app.indicators.pipeline import run_pipeline
    run_pipeline(new_dates_only=True)

    # 6. 刷新 DuckDB 与缓存
    repo.clear_cache()
    repo.refresh_cache()
    repo.rebuild_views()
    invalidate_data_cache(None)

    # 7. 触发 Focus 策略三版本重新定版
    engine = getattr(request.app.state, "strategy_engine", None)
    focus_summary = None
    if engine:
        from app.services.focus_versions import build_focus_three_versions
        focus_sid = focus_default_strategy_id(data_dir)
        if focus_sid and engine.has(focus_sid):
            res = build_focus_three_versions(
                repo,
                engine,
                strategy_id=focus_sid,
                as_of=target_date,
                force_refresh=True,
            )
            focus_summary = res.get("summary")

    elapsed = round(time.perf_counter() - t0, 2)
    logger.info("fast_reconstruct_today 完成: %d 只标的, 耗时 %.2fs", len(agg), elapsed)

    return {
        "ok": True,
        "target_date": target_date_str,
        "symbols_reconstructed": len(agg),
        "elapsed_seconds": elapsed,
        "focus_summary": focus_summary,
    }


@router.post("/clear")
def clear_data(request: Request):
    """清除所有本地 Parquet 数据（保留 capabilities.json 和目录结构）。

    互斥保护 (与其他破坏性路径 pipeline/repair/rebuild 一致):
    - 重任务执行槽: 有数据任务在运行 (或上次任务卡死未结束) 时 fail-closed
      拒绝清空 — 一边删除一边写入会让终态既非"已清空"也非"完整同步";
    - 清空期间暂停实时行情取数, 防止轮询线程覆写同一批 parquet。
    """
    from app.services.pipeline_jobs import release_run_slot, try_acquire_run_slot

    if not try_acquire_run_slot("data_clear"):
        raise HTTPException(
            status_code=409,
            detail="有数据任务在运行（或上一次任务卡死未结束），请先停止任务或稍后再试",
        )
    qs = getattr(request.app.state, "quote_service", None)
    # 全量分钟增量线程独立写 kline_minute/adj_factor 分区, 不占 run slot —
    # 清空期间必须一并暂停, 否则"清完又被写回部分今日数据"(终态不完整)。
    mrs = getattr(request.app.state, "minute_refresh", None)
    mrs_was_running = False
    try:
        if mrs is not None:
            with contextlib.suppress(Exception):
                mrs_was_running = bool(mrs.status().get("running"))
                mrs.stop()
        if qs is not None:
            with qs.paused():
                return _clear_data_impl(request)
        return _clear_data_impl(request)
    finally:
        if mrs is not None and mrs_was_running:
            with contextlib.suppress(Exception):
                mrs.start()
        release_run_slot("data_clear")


def _clear_data_impl(request: Request):
    import shutil

    repo = request.app.state.repo
    data_dir = repo.store.data_dir
    from app.services.daily_health import clear_assets
    deleted = 0
    # recover=True: 清空语义就是接管一切 — 外部进程(崩掉的脚本/中断的管道)
    # 残留的 publishing 标记(owner pid 已死)不应永久阻塞清空; 活进程的发布
    # 仍会被拦(another publication is active), 写盘竞态保护不受影响。
    publications = {
        "kline_daily_enriched": EnrichedPublication(data_dir, "stock", recover=True),
        "kline_etf_enriched": EnrichedPublication(data_dir, "etf", recover=True),
    }

    for sub in (
        "kline_daily", "kline_daily_enriched", "kline_index_daily", "kline_index_enriched",
        "kline_etf_daily", "kline_etf_enriched", "kline_etf_minute", "kline_minute",
        "adj_factor", "adj_factor_etf", "instruments", "instruments_index", "instruments_etf", "pools", "financials",
        "backtest_results", "screener_results", "ai_cache",
    ):
        d = data_dir / sub
        if not d.exists():
            continue
        publication = publications.get(sub)
        parquet_files = list(d.rglob("*.parquet"))
        if publication is not None and parquet_files:
            publication.begin()
        try:
            for f in parquet_files:
                f.unlink()
                deleted += 1
                if publication is not None:
                    publication.mark_changed()
            for child in list(d.iterdir()):
                if child.is_dir():
                    shutil.rmtree(child, ignore_errors=True)
            if publication is not None:
                publication.commit()
        except BaseException:
            if publication is not None:
                publication.abandon()
            raise

    clear_assets(data_dir, {"stock", "etf", "index"})
    (data_dir / "user_data" / "integrity_report.json").unlink(missing_ok=True)
    # 清除同步历史（内存 + 磁盘 job_store/ 文件夹）
    from app.services.pipeline_jobs import job_store
    job_store.clear()

    # 清除财务数据
    fin_dir = data_dir / "financials"
    for sub in ("metrics", "income", "balance_sheet", "cash_flow"):
        fp = fin_dir / sub / "part.parquet"
        if fp.exists():
            fp.unlink()
            deleted += 1

    # 清除监控运行数据 (user_data 下仅清运行产物, 不动 monitor_rules/preferences/secrets 等用户配置)
    # - 触发记录 alerts.jsonl
    from app.services import alert_store
    alert_store.clear(data_dir)
    # - 待推送的实时通知队列 (进程内存)
    qs = getattr(request.app.state, "quote_service", None)
    if qs is not None:
        qs.clear_pending_alerts()

    # 清除 Polars 缓存
    # 先 clear_cache 无条件清空内存 (refresh_cache 在磁盘无数据时会提前 return,
    # 导致 _enriched_cache 等旧数据残留 —— 清数据后看板仍显示旧数据的根因),
    # 再 refresh_cache 尝试重载 (磁盘有数据则重建缓存)。
    repo.clear_cache()
    repo.refresh_cache()

    # 清除 Screener 进程级 _history_cache (TTL 缓存)
    from app.services.screener import ScreenerService
    ScreenerService.clear_history_cache()

    # 清除 Overview 总览聚合结果缓存 (5s TTL)
    from app.api.overview import invalidate_overview_cache
    invalidate_overview_cache()

    # 刷新 DuckDB 视图（空 parquet 目录也需要重新挂载）——
    # 委托给 repository 的唯一权威实现, 覆盖全部视图 (此前这里内联的副本漏了几张)。
    repo.rebuild_views()

    logger.info("数据已清除: 删除 %d 个 parquet 文件", deleted)
    invalidate_data_cache(None, discard_stale=True)
    return {"deleted_files": deleted}


# 各表字段说明
_TABLE_FIELD_DESC: dict[str, dict[str, str]] = {
    "kline_daily": {
        "symbol": "股票代码",
        "date": "交易日期",
        "open": "开盘价",
        "high": "最高价",
        "low": "最低价",
        "close": "收盘价",
        "volume": "成交量",
        "amount": "成交额",
    },
    "kline_enriched": ENRICHED_COLUMNS,
    "kline_index_daily": {
        "symbol": "指数代码",
        "date": "交易日期",
        "open": "开盘点位",
        "high": "最高点位",
        "low": "最低点位",
        "close": "收盘点位",
        "volume": "成交量",
        "amount": "成交额",
    },
    "kline_index_enriched": ENRICHED_COLUMNS,
    "kline_etf_daily": {
        "symbol": "ETF代码",
        "date": "交易日期",
        "open": "开盘价",
        "high": "最高价",
        "low": "最低价",
        "close": "收盘价",
        "volume": "成交量",
        "amount": "成交额",
    },
    "kline_etf_enriched": ENRICHED_COLUMNS,
    "kline_minute": {
        "symbol": "股票代码",
        "datetime": "分钟时间戳",
        "open": "开盘价",
        "high": "最高价",
        "low": "最低价",
        "close": "收盘价",
        "volume": "成交量",
        "amount": "成交额",
    },
    "adj_factor": {
        "symbol": "股票代码",
        "trade_date": "除权除息日",
        "ex_factor": "单事件等比因子 = 除权前收盘价 / 除权参考价, 按日期连乘得累计复权因子",
        # 事件明细列: 表结构固定 8 列, 明细由提供事件的数据源(扶摇)回填, TickFlow 源为 null
        "dividend": "每股现金分红(税前, 元)。可空, 仅事件明细数据源回填",
        "bonus": "每股送转比例(10送3 = 0.3)。可空, 仅事件明细数据源回填",
        "allot": "每股配股比例。可空, 仅事件明细数据源回填",
        "allot_price": "配股价(元/股)。可空, 仅事件明细数据源回填",
        "prev_close": "除权前一日收盘价(元), 因子推导基准。可空, 仅事件明细数据源回填",
    },
    "instruments": {
        "symbol": "股票代码",
        "name": "股票名称",
        "code": "股票编码(纯数字)",
        "exchange": "交易所(SH/SZ/BJ)",
        "region": "地区",
        "type": "证券类型",
        "listing_date": "上市日期",
        "total_shares": "总股本",
        "float_shares": "流通股本",
        "tick_size": "最小价格变动单位",
        "limit_up": "涨停限制(%)",
        "limit_down": "跌停限制(%)",
        "as_of": "快照日期",
    },
    "instruments_index": {
        "symbol": "指数代码",
        "name": "指数名称",
        "code": "指数编码(纯数字)",
        "asset_type": "资产类型(index)",
    },
    "instruments_etf": {
        "symbol": "ETF代码",
        "name": "ETF名称",
        "code": "ETF编码(纯数字)",
        "asset_type": "资产类型(etf)",
        "source": "数据源",
    },
}

# view 名 → DuckDB 视图名
_SCHEMA_VIEWS: dict[str, str] = {
    "daily": "kline_daily",
    "enriched": "kline_enriched",
    "index_daily": "kline_index_daily",
    "index_enriched": "kline_index_enriched",
    "index_instruments": "instruments_index",
    "etf_daily": "kline_etf_daily",
    "etf_enriched": "kline_etf_enriched",
    "etf_instruments": "instruments_etf",
    "minute": "kline_minute",
    "adj_factor": "adj_factor",
    "instruments": "instruments",
}


@router.get("/schema/{table}")
def table_schema(request: Request, table: str) -> list[dict]:
    """返回指定表的字段名、类型和中文说明。

    优先从 DuckDB DESCRIBE 读取(有数据时含精确类型)；
    视图不存在(无数据)时回退到 _TABLE_FIELD_DESC 静态定义。
    """
    view = _SCHEMA_VIEWS.get(table)
    if not view:
        return []
    desc_map = _TABLE_FIELD_DESC.get(view, {})
    repo = request.app.state.repo
    fields: list[dict] = []
    try:
        cols = repo.execute_all(f"DESCRIBE {view}")
        for col in cols:
            name = col[0]
            dtype = col[1]
            fields.append({
                "name": name,
                "type": dtype,
                "desc": desc_map.get(name, ""),
            })
    except Exception:  # noqa: BLE001
        # 视图不存在(本地无数据)，用静态字段定义兜底
        if desc_map:
            for name, desc in desc_map.items():
                fields.append({"name": name, "type": "—", "desc": desc})
    return fields


@router.get("/version")
def get_version(request: Request) -> dict:
    """返回当前项目版本号。

    优先读 app.__version__ (与 /health 接口同源, 唯一权威版本),
    回退到项目根 VERSION 文件, 最后兜底 v0.0.0。
    """
    from app import __version__

    # 1. 优先用 app.__version__ (唯一权威版本, 运行时从 frontend/package.json 加载)
    if __version__:
        v = __version__.strip()
        return {"version": v if v.startswith("v") else f"v{v}"}

    # 2. 回退到项目根 VERSION 文件
    from app.config import settings
    project_root = Path(settings.data_dir).parent
    version_file = project_root / "VERSION"
    if version_file.exists():
        v = version_file.read_text(encoding="utf-8").strip()
        if v:
            return {"version": v}

    return {"version": "v0.0.0"}


@router.post("/refresh-cache")
def refresh_cache(request: Request) -> dict:
    """重建 Polars 内存缓存 (clear + refresh), 不清数据、不清 alerts。

    用于跨天后缓存残留、或维表更新后手动刷新场景。
    与设置页「清理并刷新」的区别: 那个清前端 react-query, 这个重建后端 enriched 缓存。
    """
    repo = request.app.state.repo
    repo.clear_cache()
    repo.refresh_cache()
    # 清除 Overview 总览聚合结果缓存 + Screener 历史 TTL 缓存
    from app.api.overview import invalidate_overview_cache
    invalidate_overview_cache()
    from app.services.screener import ScreenerService
    ScreenerService.clear_history_cache()
    logger.info("refresh-cache: Polars 缓存已重建")
    return {"ok": True}
