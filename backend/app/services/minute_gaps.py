"""分钟数据缺口体检: 扫描本地 kline_minute 分区, 找出不完整的 (symbol, 交易日)。

背景 (2026-10 用户反馈): 自选/策略列表的分时列「今天能看、昨天不能看、前天又能看」。
根因是本地分钟分区存在残缺 (全量分钟服务中断导致某段分钟未落盘), 而
/api/kline/minute 把「不完整」等同于「无数据」直接丢弃 → 白屏。
本模块只负责**发现**缺口, 不做补齐 (补齐受上游历史窗口限制, 见 api/kline.py)。

判定口径:
- 完整交易日应为 240 根 (09:30~11:30 + 13:00~15:00, 含 09:30 与 15:00)。
- 实盘落盘常见 241 根 (含 09:30 与 15:00 两个边界) 或 238~241 浮动的少量差异,
  因此与 /api/kline/minute 的 is_complete 同口径: >= expected * 0.9 视为完整。
- 当日 (北京今天) 按已开盘分钟数折算 expected, 避免把盘中正常进度误报为缺口。
- 整日成交量/额均为零且本地日线没有成交的记录单独计数, 不把停牌残留当作缺口。
  日线缺失、读失败或成交字段未知时保留原判定, 避免掩盖真实缺失。
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date as _date
from datetime import datetime
from pathlib import Path

import polars as pl

logger = logging.getLogger(__name__)

# 完整交易日标准根数 (与 api/kline.py get_minute 的 expected 基准一致)
FULL_DAY_BARS = 240
# 完整性容差: 与 get_minute 的 0.9 同口径, 避免两处结论互相矛盾
COMPLETE_RATIO = 0.9
# 单次扫描最多返回的缺口行数 (避免全市场缺口清单撑爆响应)
MAX_GAP_ROWS = 2000


@dataclass(frozen=True)
class MinuteGap:
    """一条缺口: 某 symbol 在某交易日只有 actual_bars 根 (期望 expected_bars)。"""

    symbol: str
    trade_date: str
    actual_bars: int
    expected_bars: int
    first_time: str | None
    last_time: str | None

    @property
    def missing_bars(self) -> int:
        return max(0, self.expected_bars - self.actual_bars)

    def to_dict(self) -> dict:
        return {
            "symbol": self.symbol,
            "date": self.trade_date,
            "actual_bars": self.actual_bars,
            "expected_bars": self.expected_bars,
            "missing_bars": self.missing_bars,
            "first_time": self.first_time,
            "last_time": self.last_time,
        }


def _expected_bars_for(trade_date: _date, today: _date, now_hm: tuple[int, int]) -> int:
    """某交易日应有的分钟根数。历史日恒为 240; 当日按已交易分钟折算。"""
    if trade_date != today:
        return FULL_DAY_BARS
    h, m = now_hm
    if h < 9 or (h == 9 and m < 30):
        return 0      # 尚未开盘: 不参与判定
    if h < 11 or (h == 11 and m <= 30):
        return (h - 9) * 60 + m - 30
    if h < 13:
        return 120    # 午休
    if h < 15:
        return 120 + (h - 13) * 60 + m
    return FULL_DAY_BARS


def _daily_active_symbols(daily_dir: Path, date_str: str) -> set[str] | None:
    """用同日股票日线核对成交; None 表示无法核对, 不能排除零成交分钟记录。"""
    part = daily_dir / f"date={date_str}" / "part.parquet"
    if not part.exists():
        return None
    try:
        if not {"symbol", "volume", "amount"}.issubset(pl.scan_parquet(part, glob=False).collect_schema()):
            return None
        daily = pl.read_parquet(part, glob=False, columns=["symbol", "volume", "amount"])
        if daily.is_empty():
            return None
        daily = daily.with_columns(pl.col(c).cast(pl.Float64, strict=False) for c in ("volume", "amount"))
        # 非零或未知字段都不能作为「无成交」依据。零成交分钟在正常交易日也会出现,
        # 因而只在标的整日零成交、且日线没有相反证据时排除该标的日。
        return set(daily.filter(
            (pl.col("volume") != 0).fill_null(True) | (pl.col("amount") != 0).fill_null(True)
        )["symbol"].to_list())
    except Exception as e:  # noqa: BLE001
        logger.warning("分钟体检日线核对失败 %s: %s", part, e)
        return None


def _read_minute_activity(part: Path, symbols: list[str] | None) -> pl.DataFrame:
    frame = pl.scan_parquet(part, glob=False, hive_partitioning=False)
    columns = frame.collect_schema().names()
    if symbols is not None:
        frame = frame.filter(pl.col("symbol").is_in(symbols))
    return frame.select("symbol", "datetime", *[c for c in ("volume", "amount") if c in columns]).collect()


def incomplete_minute_groups(
    df: pl.DataFrame, daily_dir: Path, date_str: str, expected: int,
    *, min_ratio: float = COMPLETE_RATIO,
) -> tuple[pl.DataFrame, int]:
    """用同一口径判定体检、定日修补复查与详情页中的残缺交易日。

    min_ratio 为完整性门槛系数: 体检默认按 COMPLETE_RATIO 容差, 盘后定日修补
    传 1.0 只挑残根, 避免把盘中正常少几根的标的也列入重拉。
    """
    inactive_count = 0
    aggregations = [
        pl.col("datetime").drop_nulls().n_unique().alias("n"),
        pl.col("datetime").min().alias("first"),
        pl.col("datetime").max().alias("last"),
    ]
    if {"volume", "amount"}.issubset(df.columns):
        aggregations.append(
            pl.all_horizontal(
                (pl.col(c).cast(pl.Float64, strict=False) == 0).fill_null(False)
                for c in ("volume", "amount")
            ).all().alias("zero_activity")
        )
    agg = df.group_by("symbol").agg(aggregations)
    if "zero_activity" in agg.columns and agg["zero_activity"].any():
        daily_active = _daily_active_symbols(daily_dir, date_str)
        if daily_active is not None:
            inactive = agg.filter(
                pl.col("zero_activity") & ~pl.col("symbol").is_in(list(daily_active))
            )["symbol"].to_list()
            inactive_count = len(inactive)
            agg = agg.filter(~pl.col("symbol").is_in(inactive))
    return agg.filter(pl.col("n") < expected * min_ratio), inactive_count


def count_remaining_gaps(minute_dir: Path, trade_date: _date, symbols: list[str], now: datetime) -> int:
    """复查刚补拉的分区。源返回空或分区里缺少指定标的时仍算未补齐。"""
    part = minute_dir / f"date={trade_date}" / "part.parquet"
    if not part.exists():
        return len(symbols)
    df = _read_minute_activity(part, symbols)
    expected = _expected_bars_for(trade_date, now.date(), (now.hour, now.minute))
    bad, _ = incomplete_minute_groups(df, minute_dir.parent / "kline_daily", trade_date.isoformat(), expected)
    return len(symbols) - df["symbol"].n_unique() + bad.height


def estimate_missing_bars(frame: pl.DataFrame, trade_date: _date, symbols: list[str], now: datetime) -> int:
    """逐标的、逐交易时段估算缺根，兼容分钟源对开盘边界的不同标记。"""
    if trade_date.weekday() >= 5:
        return 0
    expected = _expected_bars_for(trade_date, now.date(), (now.hour, now.minute))
    if frame.is_empty():
        return expected * len(symbols)
    timestamp = pl.col("datetime")
    time = timestamp.dt.time()
    minute = timestamp.dt.truncate("1m")
    selected = frame.filter(
        pl.col("symbol").is_in(symbols) & (timestamp.dt.date() == trade_date)
        & (timestamp <= now.replace(tzinfo=None))
    )
    counts = selected.group_by("symbol").agg(
        minute.filter(time.is_between(pl.time(9, 30), pl.time(11, 30))).n_unique().alias("morning"),
        minute.filter(time.is_between(pl.time(13), pl.time(15))).n_unique().alias("afternoon"),
    )
    morning = min(expected, FULL_DAY_BARS // 2)
    afternoon = expected - morning
    covered = counts.select(
        (pl.col("morning").clip(upper_bound=morning) + pl.col("afternoon").clip(upper_bound=afternoon)).sum()
    ).item()
    return expected * len(symbols) - int(covered or 0)


def scan_minute_gaps(
    minute_dir: Path,
    *,
    today: _date,
    now_hm: tuple[int, int],
    symbols: list[str] | None = None,
    dates: list[str] | None = None,
    limit: int = MAX_GAP_ROWS,
    min_ratio: float = COMPLETE_RATIO,
) -> dict:
    """扫描分钟分区, 返回缺口清单与按日/按股票的汇总。

    symbols / dates 为可选过滤 (前端点某只股票或某一天时收窄); 都不传 = 全量扫描。
    min_ratio 为完整性门槛系数 (期望根数 × 系数): 体检用默认 0.9 容差, 盘后自动
    回补传 1.0 —— 实测全市场多数残根停在 237~239 根, 在 0.9 口径下永远进不了
    清单, 也就永远补不到 (分时图上是"每只票都缺一小段")。
    """
    if not minute_dir.exists():
        return {
            "status": "ok", "scanned_dates": 0, "scanned_symbols": 0,
            "complete_dates": [], "gaps": [], "summary_by_date": [], "truncated": False,
            "inactive_symbol_days": 0,
        }

    date_set = set(dates) if dates else None

    gaps: list[MinuteGap] = []
    scanned_dates = 0
    scanned_symbols: set[str] = set()
    complete_dates: list[str] = []
    inactive_symbol_days = 0
    truncated = False

    for part in sorted(minute_dir.glob("date=*/part.parquet")):
        date_str = part.parent.name.removeprefix("date=")
        if date_set and date_str not in date_set:
            continue
        try:
            trade_date = _date.fromisoformat(date_str)
        except ValueError:
            continue
        expected = _expected_bars_for(trade_date, today, now_hm)
        if expected <= 0:
            continue   # 未开盘的当日分区不判定
        try:
            df = _read_minute_activity(part, symbols or None)
        except Exception as e:  # noqa: BLE001
            logger.warning("分钟分区读取失败 %s: %s", part, e)
            continue
        scanned_dates += 1
        if df.is_empty():
            if not symbols:
                complete_dates.append(date_str)
            continue
        scanned_symbols.update(df["symbol"].unique().to_list())

        # 与定日修补复查/详情页共用同一判定口径 (incomplete_minute_groups):
        # 按唯一 datetime 计数, 并按同日日线排除整日零成交的标的日。
        bad, inactive = incomplete_minute_groups(
            df, minute_dir.parent / "kline_daily", date_str, expected, min_ratio=min_ratio
        )
        inactive_symbol_days += inactive
        if inactive == df["symbol"].n_unique():
            continue
        if bad.is_empty():
            complete_dates.append(date_str)
            continue
        for row in bad.sort("n").iter_rows(named=True):
            gaps.append(MinuteGap(
                symbol=row["symbol"],
                trade_date=date_str,
                actual_bars=int(row["n"]),
                expected_bars=expected,
                first_time=row["first"].strftime("%H:%M") if row["first"] else None,
                last_time=row["last"].strftime("%H:%M") if row["last"] else None,
            ))
            if len(gaps) >= limit:
                truncated = True
                break
        if truncated:
            break

    # 按日期汇总: 哪天有几只股票残、合计缺多少根
    by_date: dict[str, dict] = {}
    for gap in gaps:
        cell = by_date.setdefault(gap.trade_date, {
            "date": gap.trade_date, "gap_symbols": 0, "missing_bars": 0, "expected_bars": gap.expected_bars,
        })
        cell["gap_symbols"] += 1
        cell["missing_bars"] += gap.missing_bars

    return {
        "status": "ok",
        "scanned_dates": scanned_dates,
        "scanned_symbols": len(scanned_symbols),
        "inactive_symbol_days": inactive_symbol_days,
        "complete_dates": sorted(complete_dates),
        "gaps": [g.to_dict() for g in gaps],
        "summary_by_date": sorted(by_date.values(), key=lambda c: c["date"]),
        "truncated": truncated,
        "limit": limit,
    }


def fill_minute_gaps(
    repo,
    capset,
    trade_date: _date,
    *,
    symbols: list[str] | None = None,
    limit: int = 300,
    concurrency: int = 8,
    min_ratio: float = COMPLETE_RATIO,
) -> dict:
    """按缺口清单逐票回补单个交易日的分钟 K。

    补的是「上游有完整数据、本地漏写」这一类缺口 (增量轮次错过某分钟、
    写盘被并发覆盖等)。低流动性标的 (北交所为主) 的无成交分钟上游同样不返回,
    这类补不动, 计入 no_data 而不是 failed。

    逐票 fetch + 幂等 upsert: 完全不改已有分钟, 只补缺失时间点。写盘持仓库
    写锁, 与实时落盘同纪律; 单票失败只记日志, 不阻断整批。
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    from app.services import kline_sync, minute_adjust

    data_dir = repo.store.data_dir
    minute_dir = data_dir / "kline_minute"
    raw_basis = minute_adjust.minute_basis_is_raw(data_dir)

    if symbols:
        targets = [s for s in dict.fromkeys(symbols) if s][:limit]
    else:
        scanned = scan_minute_gaps(
            minute_dir,
            today=trade_date,
            now_hm=(23, 59),          # 回补是盘后行为, 按全天口径判定
            dates=[trade_date.isoformat()],
            limit=limit,
            min_ratio=min_ratio,
        )
        targets = [g["symbol"] for g in scanned.get("gaps") or []]

    filled: list[str] = []
    no_data: list[str] = []
    failed: list[str] = []

    def _one(symbol: str) -> tuple[str, int]:
        frame = kline_sync.fetch_minute_single(
            symbol, trade_date, "stock", capset=capset, raw_basis=raw_basis,
        )
        if frame is None or frame.is_empty():
            return symbol, 0
        with repo._write_lock:
            return symbol, kline_sync._write_minute_partition(frame, minute_dir)

    if targets:
        with ThreadPoolExecutor(
            max_workers=max(1, concurrency), thread_name_prefix="minute-gap-fill",
        ) as pool:
            futures = {pool.submit(_one, symbol): symbol for symbol in targets}
            for future in as_completed(futures):
                symbol = futures[future]
                try:
                    _, written = future.result()
                except Exception as exc:  # noqa: BLE001 -- 单票失败不阻断整批
                    logger.warning("分钟缺口回补失败 %s: %s", symbol, exc)
                    failed.append(symbol)
                    continue
                (filled if written else no_data).append(symbol)

    logger.info(
        "分钟缺口回补 %s: 目标 %d, 补齐 %d, 上游无数据 %d, 失败 %d",
        trade_date, len(targets), len(filled), len(no_data), len(failed),
    )
    return {
        "date": trade_date.isoformat(),
        "requested": len(targets),
        "filled": len(filled),
        "no_data": len(no_data),
        "failed": len(failed),
        "filled_symbols": filled[:50],
        "no_data_symbols": no_data[:20],
        "failed_symbols": failed[:20],
    }


def refresh_day_minutes(
    repo,
    capset,
    trade_date: _date,
    *,
    symbols: list[str] | None = None,
    concurrency: int = 8,
) -> dict:
    """全市场当天分钟严格覆盖 (盘后用)。

    与 fill_minute_gaps 的分工: 那个只补跌破 90% 容差的缺口 (scan_minute_gaps
    的判定口径), 而实测全市场 83% 的标的停在 237~239 根 —— 够不到容差门槛,
    永远进不了清单也永远补不到 (用户反馈"康冠怎么还有缺的"就是这个)。
    本函数对所有标的逐票拉全天 240 根, 一次性幂等覆盖。

    两个必要的实现约束 (都来自实测):
    - 必须并发: tdxapi 的 get_intraday_batch 内部是逐票请求, 300 只串行 28.2s,
      串行覆盖全市场要 8.75 分钟; 并发 4 约 2 分钟。
    - 必须「拉完一次性写盘」: _write_minute_partition 是读整分区 + concat +
      unique + 原子写, 逐票调用会反复读 130 万行, 慢到不可用。
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    from app.services import kline_sync, minute_adjust, preferences

    data_dir = repo.store.data_dir
    minute_dir = data_dir / "kline_minute"
    raw_basis = minute_adjust.minute_basis_is_raw(data_dir)
    # 长批量拉取(数百至上万次请求)期间不能沿用 fetch_minute_single 的逐次
    # stamp 复检 —— 期间任何一次 preferences 写入(行情轮落 last_fetch_ms、
    # 设置页保存等)都会让在飞请求全部抛 WorkBusyError (实测整轮 15 分钟作废)。
    # 改为整轮只取一次, 结束时比对并告警: 混源风险可知, 但不打断主流程。
    source_stamp = preferences.data_source_stamp()

    if symbols:
        targets = list(dict.fromkeys(symbols))
    else:
        part = minute_dir / f"date={trade_date.isoformat()}" / "part.parquet"
        targets = (
            pl.read_parquet(part, columns=["symbol"])["symbol"].unique().to_list()
            if part.exists()
            else []
        )

    frames: list[pl.DataFrame] = []
    empty: list[str] = []
    failed: list[str] = []

    def _one(symbol: str) -> pl.DataFrame | None:
        return kline_sync._fetch_minute_single(
            symbol, trade_date, "stock", capset=capset, raw_basis=raw_basis,
        )

    if targets:
        with ThreadPoolExecutor(
            max_workers=max(1, concurrency), thread_name_prefix="minute-day-refresh",
        ) as pool:
            futures = {pool.submit(_one, symbol): symbol for symbol in targets}
            for future in as_completed(futures):
                symbol = futures[future]
                try:
                    frame = future.result()
                except Exception as exc:  # noqa: BLE001 -- 单票失败不阻断整批
                    logger.warning("全市场分钟覆盖失败 %s: %s", symbol, exc)
                    failed.append(symbol)
                    continue
                if frame is None or frame.is_empty():
                    empty.append(symbol)
                else:
                    frames.append(frame)

    written = 0
    write_elapsed = 0.0
    if frames:
        merged = pl.concat(frames, how="diagonal_relaxed")
        import time as _time

        _tw = _time.perf_counter()
        try:
            with repo._write_lock:
                written = kline_sync._write_minute_partition(merged, minute_dir)
        except Exception as exc:  # noqa: BLE001 -- 写盘失败如实上报, 不静默
            logger.warning("全市场分钟覆盖写盘失败: %s", exc)
            return {
                "date": trade_date.isoformat(), "requested": len(targets),
                "written_rows": 0, "fetched_symbols": len(frames),
                "empty": len(empty), "failed": len(failed), "error": str(exc),
            }
        write_elapsed = _time.perf_counter() - _tw

    logger.info(
        "全市场分钟覆盖 %s: 目标 %d, 取到 %d, 写入 %d 行 (写盘 %.1fs), 上游空 %d, 失败 %d",
        trade_date, len(targets), len(frames), written, write_elapsed,
        len(empty), len(failed),
    )
    source_changed = preferences.data_source_stamp() != source_stamp
    if source_changed:
        logger.warning(
            "全市场分钟覆盖 %s 期间数据源配置发生变化, 本轮结果可能混源, 建议重新执行一次",
            trade_date,
        )
    return {
        "date": trade_date.isoformat(),
        "requested": len(targets),
        "written_rows": written,
        "write_seconds": round(write_elapsed, 1),
        "fetched_symbols": len(frames),
        "empty": len(empty),
        "failed": len(failed),
        "source_changed": source_changed,
        "failed_symbols": failed[:20],
    }


def fill_day_gaps(
    repo,
    capset,
    trade_date: _date,
    *,
    concurrency: int = 8,
    max_rounds: int = 3,
    limit: int = 20000,
) -> dict:
    """盘后按缺口回补当日分钟 K: 只拉残根标的, 拉完一次性写盘。

    与 refresh_day_minutes 的分工:
    - refresh_day_minutes 无条件逐票拉全市场 240 根 (实测 5579 次上游请求、约
      8 分钟), 用于手动重建或首次建当日分区;
    - 本函数先用 min_ratio=1.0 体检当日残根, 只对残根标的拉取。盘中快照正常
      的日子缺口为 0 —— 一次上游请求都不发, 盘后任务不再固定多花 8 分钟。

    写盘沿用「拉完一次性写盘」的纪律: fill_minute_gaps 是逐票持锁原子写, 缺口
    上百只时会反复读 130 万行分区 (实测不可用); 这里每轮只写一次。

    上游本身没有的分钟 (低流动性标的无成交分钟) 补不动, 计入 no_data; 补完仍
    残的标的数由 remaining 如实报出, 由调用方决定是否告警。
    """
    data_dir = repo.store.data_dir
    minute_dir = data_dir / "kline_minute"
    part = minute_dir / f"date={trade_date.isoformat()}" / "part.parquet"
    date_str = trade_date.isoformat()

    if not part.exists():
        # 当日分区缺失说明增量阶段没落盘 (不是"少几根"的问题), 单靠缺口回补
        # 无从比较 —— 如实报告, 交给增量阶段/人工介入。
        logger.warning("分钟缺口回补 %s: 当日分区不存在, 跳过", date_str)
        return {
            "date": date_str, "mode": "missing_partition", "rounds": 0,
            "requested": 0, "repaired": 0, "no_data": 0, "failed": 0,
            "written_rows": 0, "remaining": None,
        }

    rounds = 0
    requested = 0
    repaired = 0
    no_data = 0
    failed = 0
    written_rows = 0
    remaining: int | None = None
    prev_remaining: int | None = None

    for rnd in range(1, max_rounds + 1):
        scanned = scan_minute_gaps(
            minute_dir,
            today=trade_date,
            now_hm=(23, 59),          # 盘后行为, 按全天口径判定
            dates=[date_str],
            limit=limit,
            min_ratio=1.0,
        )
        gaps = scanned.get("gaps") or []
        remaining = len(gaps)
        if not gaps:
            break
        if prev_remaining is not None and remaining >= prev_remaining:
            # 上一轮补过但残余没减少: 上游对这些标的同样只给残缺数据, 再拉只会
            # 重复消耗上游配额 (2026-11-11 实测: 两轮回执完全一致, 1722 只不动)。
            logger.info(
                "分钟缺口回补 %s: 上轮结束后残根仍有 %d 只, 无进展, 提前结束",
                date_str, remaining,
            )
            break
        prev_remaining = remaining
        rounds = rnd
        targets = [g["symbol"] for g in gaps][:limit]
        # 每轮的 requested 取该轮清单长度: 多轮收敛时累加会重复计数同一标的
        requested = len(targets)
        res = refresh_day_minutes(
            repo, capset, trade_date, symbols=targets, concurrency=concurrency,
        )
        written_rows = int(res.get("written_rows") or 0)
        fetched = int(res.get("fetched_symbols") or 0)
        repaired += fetched
        no_data = int(res.get("empty") or 0)
        failed = int(res.get("failed") or 0)
        logger.info(
            "分钟缺口回补 %s 第 %d/%d 轮: 残根 %d, 取到 %d, 失败 %d",
            date_str, rnd, max_rounds, len(targets), fetched, failed,
        )
        if fetched == 0:
            # 上游对这些标的同样没有数据, 再扫一遍只会拿到同一份清单
            break

    logger.info(
        "分钟缺口回补 %s: 轮次 %d, 累计修复 %d, 上游无数据 %d, 失败 %d, 仍残 %s",
        date_str, rounds, repaired, no_data, failed,
        "未知" if remaining is None else remaining,
    )
    return {
        "date": date_str,
        "mode": "gap_fill",
        "rounds": rounds,
        "requested": requested,
        "repaired": repaired,
        "no_data": no_data,
        "failed": failed,
        "written_rows": written_rows,
        "remaining": remaining,
    }
