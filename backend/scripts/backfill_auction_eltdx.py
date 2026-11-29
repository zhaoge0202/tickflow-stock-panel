#!/usr/bin/env python3
"""用 eltdx 逐日回补历史集合竞价 (09:15-09:25 过程快照 + 09:25 正式撮合).

与 ``backfill_auction_results.py`` 的区别:

- 旧脚本走 tdx-api 的 ``/api/trade-history/full`` 逐票拉一整天分笔, 只筛出
  09:25 那一行, 单日 5500 只 ≈ 32 分钟, 且拿不到竞价过程。
- 本脚本走 eltdx 的 0x056a (竞价过程) + 0x0fc6 (09:25 撮合), 单票一次往返
  ~60ms, 单日 5500 只 ≈ 3-6 分钟, 且能补齐 10 个 ``auction_trade_*`` 过程特征。

写入路径与既有事实层完全一致, 因此不需要新的特征算法:

1. 过程点 → ``quote_ticks`` (price_type=auction_reference, market_phase=preopen_auction);
2. 09:25 撮合 → ``quote_ticks`` (price_type=trade, market_phase=opening_auction);
3. ``apply_auction_result_fields_to_enriched`` 从 quote_ticks 派生 13 个 auction_* 列。

示例 (Windows backend 目录):
    .venv\\Scripts\\python.exe scripts\\backfill_auction_eltdx.py ^
        --data-dir E:\\stock\\data --start 2025-10-01 --end 2026-11-27 --workers 12
"""
from __future__ import annotations

import argparse
import contextlib
import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl

from app.indicators.pipeline import apply_auction_result_fields_to_enriched
from app.services import quote_tick_store

logger = logging.getLogger("backfill_auction_eltdx")

DEFAULT_START = date(2025, 10, 1)
DEFAULT_END = date(2026, 12, 31)
DEFAULT_WORKERS = 12
MAX_WORKERS = 24
CHECKPOINT_VERSION = 1
OPEN_AUCTION_START_SECONDS = 9 * 3600 + 15 * 60      # 09:15:00
OPEN_AUCTION_END_SECONDS = 9 * 3600 + 25 * 60        # 09:25:00 (不含)


def _parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"日期格式错误: {value}, 应为 YYYY-MM-DD") from exc


def _date_partitions(data_dir: Path, start: date, end: date) -> list[date]:
    base = data_dir / "kline_daily_enriched"
    dates: list[date] = []
    if not base.exists():
        return dates
    for path in base.iterdir():
        if not path.is_dir() or not path.name.startswith("date="):
            continue
        try:
            target = date.fromisoformat(path.name[5:])
        except ValueError:
            continue
        if start <= target <= end and (path / "part.parquet").exists():
            dates.append(target)
    return sorted(dates)


def _to_tdx_code(symbol: str) -> str | None:
    """``000001.SZ`` → ``sz000001`` (eltdx 接受完整代码或六位代码)."""
    text = str(symbol or "").strip().upper()
    if "." not in text:
        return text.lower() or None
    code, exchange = text.split(".", 1)
    exchange = exchange.lower()
    if exchange not in {"sh", "sz", "bj"}:
        return None
    return f"{exchange}{code}"


def _pending_symbols(data_dir: Path, target: date, force: bool) -> tuple[list[str], int]:
    """返回 (需要回补的 symbol, 分区总行数)。

    只补两种标的: 缺 09:25 结果价, 或缺竞价过程特征。已经齐的日期整日跳过,
    因此重复执行天然幂等 (旧回补脚本会重复追写分笔)。
    """
    path = data_dir / "kline_daily_enriched" / f"date={target.isoformat()}" / "part.parquet"
    if not path.exists():
        return [], 0
    columns = ["symbol"]
    for col in ("auction_result_price", "auction_tick_count"):
        columns.append(col)
    try:
        frame = pl.read_parquet(path, columns=[c for c in columns if c])
    except Exception:  # noqa: BLE001 - 老分区缺新列时退化为只读 symbol
        frame = pl.read_parquet(path, columns=["symbol"])
    if frame.is_empty():
        return [], 0
    if force:
        return sorted({str(s).strip().upper() for s in frame["symbol"].to_list() if s}), frame.height
    missing = pl.lit(False)
    if "auction_result_price" in frame.columns:
        missing = missing | frame["auction_result_price"].is_null()
    if "auction_tick_count" in frame.columns:
        missing = missing | frame["auction_tick_count"].is_null()
    picked = frame.filter(missing)["symbol"].to_list()
    if frame.width and "auction_result_price" not in frame.columns:
        picked = frame["symbol"].to_list()
    return sorted({str(s).strip().upper() for s in picked if s}), frame.height


class _ClientPool:
    """线程共享一个 eltdx 客户端 (Rust 侧自带连接池, Python 侧只需并发调用)。"""

    def __init__(self) -> None:
        from eltdx import TdxClient

        self.client = TdxClient(timeout=6.0, pool_size=16)
        self._lock = threading.Lock()

    def close(self) -> None:
        with self._lock, contextlib.suppress(Exception):
            self.client.close()


def _records_from_auction(
    data: Any,
    symbol: str,
    target: date,
) -> list[dict]:
    """把 AuctionData 拆成 quote_ticks 记录 (过程点 + 09:25 撮合)。"""
    day = target.isoformat()
    records: list[dict] = []

    points = ()
    series = getattr(data, "series", None)
    if series is not None:
        points = tuple(getattr(series, "points", ()) or ())
    for point in points:
        seconds = int(getattr(point, "time_seconds", 0) or 0)
        if not (OPEN_AUCTION_START_SECONDS <= seconds < OPEN_AUCTION_END_SECONDS):
            continue   # 收盘集合竞价 (14:57-15:00) 不属于开盘竞价口径
        price = float(getattr(point, "price_milli", 0) or 0) / 1000.0
        if price <= 0:
            continue
        matched = float(getattr(point, "matched_volume", 0) or 0)
        unmatched = float(getattr(point, "unmatched_volume", 0) or 0)
        direction = int(getattr(point, "unmatched_direction_raw", 0) or 0)
        side = "buy" if direction > 0 else "sell" if direction < 0 else None
        total = matched + unmatched
        ratio = (unmatched / total) if total > 0 else None
        pressure = None
        if ratio is not None:
            pressure = ratio if side == "buy" else -ratio if side == "sell" else 0.0
        label = str(getattr(point, "time_label", "") or "")
        records.append({
            "symbol": symbol,
            "timestamp": f"{day}T{label}" if label else day + "T09:15:00",
            "last_price": price,
            "auction_price": price,
            "auction_matched_volume": matched,
            "auction_unmatched_side": side,
            "auction_unmatched_volume": unmatched,
            "auction_unmatched_ratio": ratio,
            "auction_pressure_score": pressure,
            "volume": matched,
            "price_type": "auction_reference",
            "market_phase": "preopen_auction",
        })

    snapshot = getattr(data, "snapshot_0925", None)
    if snapshot is not None:
        price = float(getattr(snapshot, "price", 0) or 0)
        volume = float(getattr(snapshot, "volume", 0) or 0)
        amount = float(getattr(snapshot, "trade_amount_yuan", 0) or 0)
        if price > 0 and volume > 0:
            records.append({
                "symbol": symbol,
                "timestamp": f"{day}T09:25:00",
                "last_price": price,
                "close": price,
                "volume": volume,
                "amount": amount,
                "price_type": "trade",
                "market_phase": "opening_auction",
            })
    return records


def _fetch_one(pool: _ClientPool, tdx_code: str, symbol: str, target: date) -> tuple[str, list[dict], str | None]:
    try:
        data = pool.client.helpers.auction_data(tdx_code, target.isoformat())
        return symbol, _records_from_auction(data, symbol, target), None
    except Exception as exc:  # noqa: BLE001
        return symbol, [], f"{type(exc).__name__}: {exc}"


def _run_day(data_dir: Path, target: date, workers: int, force: bool) -> dict[str, Any]:
    symbols, total_rows = _pending_symbols(data_dir, target, force)
    started = time.perf_counter()
    if not symbols:
        applied = apply_auction_result_fields_to_enriched(data_dir, target)
        return {
            "symbols": total_rows,
            "pending": 0,
            "points": 0,
            "written": 0,
            "errors": 0,
            "enriched": applied,
            "elapsed_seconds": round(time.perf_counter() - started, 3),
        }

    pool = _ClientPool()
    records: list[dict] = []
    errors: list[dict[str, str]] = []
    found = 0
    try:
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="eltdx-auction") as executor:
            futures = {}
            for symbol in symbols:
                tdx_code = _to_tdx_code(symbol)
                if not tdx_code:
                    continue
                futures[executor.submit(_fetch_one, pool, tdx_code, symbol, target)] = symbol
            for index, future in enumerate(as_completed(futures), start=1):
                symbol, rows, error = future.result()
                if rows:
                    records.extend(rows)
                    found += 1
                if error:
                    errors.append({"symbol": symbol, "error": error})
                if index % 500 == 0 or index == len(futures):
                    logger.info(
                        "date=%s progress=%d/%d found=%d records=%d errors=%d",
                        target, index, len(futures), found, len(records), len(errors),
                    )
    finally:
        pool.close()

    written = 0
    if records:
        summary = quote_tick_store.append_many(
            data_dir,
            records,
            source="eltdx_auction_history",
            force_flush=True,
        )
        written = int(summary.get("written") or 0)

    applied = apply_auction_result_fields_to_enriched(data_dir, target)
    if applied.get("error"):
        errors.append({"symbol": "<enriched>", "error": str(applied["error"])})
    return {
        "symbols": total_rows,
        "pending": len(symbols),
        "found": found,
        "points": len(records),
        "written": written,
        "populated": int(applied.get("populated") or 0),
        "enriched": applied,
        "errors": len(errors),
        "error_sample": errors[:5],
        "elapsed_seconds": round(time.perf_counter() - started, 3),
    }


def _checkpoint_path(data_dir: Path, name: str | None = None) -> Path:
    return data_dir / "auction_backfill" / (name or "checkpoint_eltdx.json")


def _load_checkpoint(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"version": CHECKPOINT_VERSION, "completed": {}, "updated_at": None}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"checkpoint 读取失败: {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise RuntimeError(f"checkpoint 格式错误: {path}")
    value.setdefault("completed", {})
    return value


def _save_checkpoint(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.write_text(
        json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)


def _parse_deadline(value: str) -> tuple[int, int]:
    """``HH:MM`` 本地时间截止点; 用于夜间批处理在开盘前自动收工。"""
    try:
        hour, minute = value.split(":", 1)
        h, m = int(hour), int(minute)
    except (ValueError, AttributeError) as exc:
        raise argparse.ArgumentTypeError(f"时间格式错误: {value}, 应为 HH:MM") from exc
    if not (0 <= h < 24 and 0 <= m < 60):
        raise argparse.ArgumentTypeError(f"时间越界: {value}")
    return h, m


def _deadline_reached(deadline: tuple[int, int] | None) -> bool:
    if deadline is None:
        return False
    now = datetime.now()
    return (now.hour, now.minute) >= deadline


def run(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir).resolve()
    dates = _date_partitions(data_dir, args.start, args.end)
    if getattr(args, "reverse", False):
        dates = dates[::-1]
    if args.max_days > 0:
        dates = dates[:args.max_days]
    if not dates:
        raise RuntimeError(f"没有找到 enriched 交易日分区: {data_dir}")

    checkpoint_path = _checkpoint_path(data_dir, args.checkpoint)
    checkpoint = _load_checkpoint(checkpoint_path)
    completed = checkpoint.setdefault("completed", {})
    workers = max(1, min(MAX_WORKERS, int(args.workers)))
    logger.info(
        "eltdx auction backfill start: data=%s dates=%d range=%s~%s workers=%d",
        data_dir, len(dates), dates[0], dates[-1], workers,
    )

    for index, target in enumerate(dates, start=1):
        key = target.isoformat()
        status = (completed.get(key) or {}).get("status")
        if not args.force and status == "succeeded":
            logger.info("skip completed date=%s (%d/%d)", target, index, len(dates))
            continue
        if _deadline_reached(args.deadline):
            logger.info("reached deadline %s, stop before date=%s (%d/%d)", args.deadline, target, index, len(dates))
            break
        result = _run_day(data_dir, target, workers, args.force)
        result.update({
            "status": "succeeded" if not result.get("errors") else "partial",
            "date": key,
        })
        completed[key] = result
        checkpoint["updated_at"] = date.today().isoformat()
        _save_checkpoint(checkpoint_path, checkpoint)
        logger.info("date=%s done: %s", target, {k: result[k] for k in (
            "symbols", "pending", "found", "points", "written", "populated", "errors", "elapsed_seconds",
        ) if k in result})

    logger.info("eltdx auction backfill finished: checkpoint=%s", checkpoint_path)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="用 eltdx 逐日补齐历史集合竞价(过程+09:25撮合)")
    parser.add_argument("--data-dir", required=True, help="本地数据目录")
    parser.add_argument("--start", type=_parse_date, default=DEFAULT_START)
    parser.add_argument("--end", type=_parse_date, default=DEFAULT_END)
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--max-days", type=int, default=0, help="本次最多处理多少个交易日, 0 表示全部")
    parser.add_argument(
        "--reverse",
        action="store_true",
        help="从 end 往回处理 (分段并行时让两个进程从两端向中间推进)",
    )
    parser.add_argument("--force", action="store_true", help="忽略 checkpoint 与已有竞价, 全部重拉")
    parser.add_argument(
        "--checkpoint",
        default=None,
        help="checkpoint 文件名 (默认 checkpoint_eltdx.json); 分段并行回补时各进程用不同文件",
    )
    parser.add_argument(
        "--deadline",
        type=_parse_deadline,
        default=None,
        help="当地时间 HH:MM 之后不再开始新的一天 (夜间批处理开盘前收工)",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        return run(args)
    except Exception as exc:
        logger.exception("eltdx auction backfill failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
