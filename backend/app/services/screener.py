"""Screener 服务(§6.3)。

性能优化:
  - enriched parquet 仅存 14 列基础数据, 指标和信号即时计算
  - preset 策略: 从内存缓存或即时计算获取完整指标, ~10-50ms
  - custom SQL: DuckDB (用户传 SQL WHERE 字符串), ~10-50ms
"""
from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import Future, TimeoutError
from dataclasses import dataclass, field
from datetime import date, timedelta
from functools import wraps
from pathlib import Path

import polars as pl

from app.parquet import parquet_glob, scan_enriched_parquet
from app.services.shared_work import WorkBusyError
from app.tickflow.repository import KlineRepository

logger = logging.getLogger(__name__)

# 常用指标 (MA5/10/20、BOLL(20)、量比等) 的近似最小暖机窗口。
# 用于没有精确回看需求的场景 (自定义 SQL 筛选、盘后管道) 的数据充足性提示 (#303);
# 策略运行用 engine.required_history_bars 的精确值。
MIN_INDICATOR_WARMUP_DAYS = 30


def enriched_history_days(data_dir, asset_type: str = "stock", as_of: date | None = None) -> int:
    """本地 enriched 在 as_of 及之前覆盖的交易日数 (#303)。

    按 date=* 分区目录名计数 (目录列举 O(天数)), 不读 parquet 内容 —
    只做数据充足性提示, 不进入指标计算路径。
    """
    from app.tickflow.repository import enriched_dirname

    root = Path(data_dir) / enriched_dirname(asset_type)
    if not root.exists():
        return 0
    days = [d.name[5:] for d in root.glob("date=*") if d.is_dir() and len(d.name) > 5]
    if as_of is not None:
        as_of_s = as_of.isoformat()
        days = [d for d in days if d <= as_of_s]
    return len(days)


# ── 进程级有界历史数据缓存 (避免 run_all/preselect 短时间内重复计算) ──
# 同一数据根/资产/日期/版本只保留最大窗口; 小窗口在锁外裁剪复用。
_history_cache: dict[tuple, tuple[float, int, pl.DataFrame]] = {}
# enriched 历史窗口是「T-1 及更早」的日级数据, 盘中本身不变; 5 分钟 TTL 会让
# 行情轮询/监控每 5 分钟触发一次 ~51s 的同步重算, 直接拖死行情线程(实测一天
# 69 次 × 51s ≈ 58 分钟)。改为 1 小时: 一天交易时段最多重算 4 次, 且重算与
# 当日快照新鲜度无关(当日行由 enriched 增量单独维护)。
_HISTORY_CACHE_TTL = 3600.0  # 秒 (1小时)
# 每个日期只留一份最大窗口。策略池一次要看 6 个交易日, 只留 2 份会互相挤掉,
# 导致同一日期每几分钟就重算一次指标 (单次 4~14s, 页面就卡在那里)。留 6 份后
# 一轮选股内不再抖动; 每份约 200~300MB, 由 _HISTORY_CACHE_TTL 与容量共同回收。
_HISTORY_CACHE_MAX_ENTRIES = 6
_HISTORY_CACHE_MAX_BYTES = 512 * 1024 * 1024
# 计算窗口下限: 策略池常见的最大回看 (矩阵 warmup 40 + 评分 warmup 40)。
# 扫描范围本来就被 180 自然日封顶, 抬到这一档不增加扫描量, 却能让同一天
# 的 41/81 两个请求共用同一份缓存。
#
# 注: 收盘后批量跑多策略时会请求 81 / 90 / 91 三种窗口, 缓存键含窗口长度,
# 三者各自重算。真正的解法是 SWR(过期先返回旧帧 + 后台重算), 见待办;
# 单纯抬高 floor 会改变既有缓存复用语义并影响单测, 不在此处做。
_HISTORY_LOOKBACK_FLOOR = 81
_HISTORY_SYMBOL_BATCH_SIZE = 256
_history_compute_lock = threading.Lock()
_history_state_lock = threading.Lock()
_history_pending: dict[tuple, Future] = {}
_history_epoch = 0
_history_asset_epochs: dict[str, int] = {}
_HISTORY_MAX_PENDING = 32
_HISTORY_WAIT_SECONDS = 120.0


def _history_clear_epoch(asset_type: str) -> tuple[int, int]:
    return _history_epoch, _history_asset_epochs.get(asset_type, 0)


def _trim_history_cache() -> None:
    """调用方持状态锁; 失效和内存淘汰都不做磁盘 IO 或指标计算。"""
    now = time.monotonic()
    for key, (started, _lookback, _frame) in list(_history_cache.items()):
        if now - started >= _HISTORY_CACHE_TTL:
            del _history_cache[key]
    while _history_cache and (
        len(_history_cache) > _HISTORY_CACHE_MAX_ENTRIES
        or sum(frame.estimated_size() for _, _, frame in _history_cache.values()) > _HISTORY_CACHE_MAX_BYTES
    ):
        oldest = min(_history_cache, key=lambda key: _history_cache[key][0])
        del _history_cache[oldest]


def _singleflight_history_load(fn):
    """缓存命中只用短锁; miss 按输入合并, 真实计算仍全局单飞以控制内存。"""
    @wraps(fn)
    def wrapped(self, target_date: date, lookback_days: int):
        self._assert_integrity(target_date, enriched_only=True)
        cache_key = self._history_cache_identity(target_date)
        # repository 的预计算缓存按原请求窗口读取, 不让 fallback 的 floor 抬高
        # 覆盖要求, 也不把已经裁剪的小窗口错误标记成较大窗口缓存。
        with _history_state_lock:
            repo_epoch = _history_clear_epoch(self.asset_type)
        repository_frame = self._repository_history(target_date, lookback_days)
        if repository_frame is not None:
            if self._history_cache_identity(target_date) != cache_key:
                raise WorkBusyError("历史数据版本已变化，请重新计算")
            with _history_state_lock:
                if _history_clear_epoch(self.asset_type) != repo_epoch:
                    raise WorkBusyError("历史数据已刷新，请重新计算")
            return repository_frame
        while True:
            with _history_state_lock:
                _trim_history_cache()
                epoch = _history_clear_epoch(self.asset_type)
                cached = _history_cache.get(cache_key)
                if cached is not None and cached[1] >= lookback_days:
                    frame = cached[2]
                    future = None
                    owner = False
                else:
                    pending_key = (cache_key, epoch)
                    future = _history_pending.get(pending_key)
                    owner = future is None
                    if owner:
                        if len(_history_pending) >= _HISTORY_MAX_PENDING:
                            raise WorkBusyError("历史计算等待过多，请稍后重试")
                        future = Future()
                        _history_pending[pending_key] = future
                    frame = None
            if frame is not None:
                cropped = self._crop_history_cache(frame, lookback_days)
                if cropped is not None:
                    self._assert_history_input_current(target_date, cache_key, epoch)
                    return cropped
                with _history_state_lock:
                    if _history_cache.get(cache_key) is cached:
                        del _history_cache[cache_key]
                continue
            if owner:
                compute_lookback = max(lookback_days, _HISTORY_LOOKBACK_FLOOR)
                try:
                    # 状态锁不参与等待: 日期 A 正在重算时, 日期 B 的有效缓存立即可读。
                    with _history_compute_lock:
                        with _history_state_lock:
                            if _history_clear_epoch(self.asset_type) != epoch:
                                raise WorkBusyError("历史数据已刷新，请重新计算")
                        if self._history_cache_identity(target_date) != cache_key:
                            raise WorkBusyError("历史数据版本已变化，请重新计算")
                        frame = fn(self, target_date, compute_lookback)
                        if self._history_cache_identity(target_date) != cache_key:
                            raise WorkBusyError("历史数据版本已变化，请重新计算")
                        with _history_state_lock:
                            if _history_clear_epoch(self.asset_type) != epoch:
                                raise WorkBusyError("历史数据已刷新，请重新计算")
                            # 同窗口旧版本不再可复用, 及时释放它占用的内存。
                            for key in list(_history_cache):
                                if key[:3] == cache_key[:3] and key != cache_key:
                                    del _history_cache[key]
                            if frame.estimated_size() <= _HISTORY_CACHE_MAX_BYTES and not frame.is_empty():
                                _history_cache[cache_key] = (time.monotonic(), compute_lookback, frame)
                                _trim_history_cache()
                    future.set_result((compute_lookback, frame))
                except BaseException as exc:
                    future.set_exception(exc)
                    raise
                finally:
                    with _history_state_lock:
                        if _history_pending.get(pending_key) is future:
                            del _history_pending[pending_key]
            else:
                try:
                    compute_lookback, frame = future.result(timeout=_HISTORY_WAIT_SECONDS)
                except TimeoutError as exc:
                    raise WorkBusyError("历史数据仍在计算，请稍后重试") from exc
                self._assert_integrity(target_date, enriched_only=True)
                if self._history_cache_identity(target_date) != cache_key:
                    raise WorkBusyError("历史数据版本已变化，请重新计算")
                with _history_state_lock:
                    if _history_clear_epoch(self.asset_type) != epoch:
                        raise WorkBusyError("历史数据已刷新，请重新计算")
                if compute_lookback < lookback_days:
                    continue  # 同一日期的大窗口接续扩展, 不并发计算第二份。
            cropped = self._crop_history_cache(frame, lookback_days)
            self._assert_history_input_current(target_date, cache_key, epoch)
            return cropped if cropped is not None else frame
    return wrapped

# load_prior_consecutive 最多回看多少个已存在的日分区 (缺列时继续往前找的上限)
_PRIOR_PARTITION_SCAN = 10


def _join_instruments(df: pl.DataFrame, instruments: pl.DataFrame) -> pl.DataFrame:
    if instruments.is_empty():
        return df
    if "name" not in df.columns:
        columns = [c for c in ["symbol", "name", "total_shares", "float_shares"] if c in instruments.columns]
        return df.join(instruments.select(columns), on="symbol", how="left")
    if "name" not in instruments.columns:
        return df
    missing = pl.col("name").is_null() | (pl.col("name").cast(pl.Utf8).str.strip_chars() == "")
    if not df.select(missing.any()).item():
        return df
    # 实时/历史缓存可能已有 name 列却只有部分名称，按行补齐且保持缓存本身不变。
    return (
        df.join(
            instruments.select("symbol", pl.col("name").alias("_instrument_name")),
            on="symbol", how="left", maintain_order="left",
        )
        .with_columns(
            pl.when(missing).then(
                pl.col("_instrument_name").cast(pl.Utf8).str.strip_chars().replace("", None)
            ).otherwise(pl.col("name")).alias("name")
        )
        .drop("_instrument_name")
    )


@dataclass
class ScreenerResult:
    as_of: date
    strategy: str | None
    rows: list[dict] = field(default_factory=list)
    total: int = 0
    elapsed_ms: float = 0.0


class ScreenerService:
    def __init__(self, repo: KlineRepository, asset_type: str = "stock") -> None:
        self.repo = repo
        self.asset_type = asset_type
        from app.tickflow.repository import enriched_dirname
        self._enriched_dirname = enriched_dirname(asset_type)

    @staticmethod
    def clear_history_cache(asset_type: str | None = None) -> None:
        """清空进程级 _history_cache (TTL 缓存)。

        清除数据后调用, 避免内存里的旧历史窗口残留导致策略/看板仍命中旧数据。
        """
        global _history_epoch
        # 失效不等待计算; 代际变化会拒绝正在运行的旧结果回填或返回。
        with _history_state_lock:
            if asset_type is None:
                _history_epoch += 1
                _history_cache.clear()
            else:
                _history_asset_epochs[asset_type] = _history_asset_epochs.get(asset_type, 0) + 1
                for key in list(_history_cache):
                    if key[1] == asset_type:
                        del _history_cache[key]

    def _history_cache_identity(self, target_date: date) -> tuple:
        """将数据根、完整性修正与截至目标日的指标代次纳入缓存身份。"""
        from app.services.daily_health import revision

        root = Path(self.repo.store.data_dir).resolve()
        getter = getattr(self.repo, "get_enriched_generation_snapshot", None)
        generation = getter(self.asset_type).through(target_date) if callable(getter) else None
        return str(root), self.asset_type, target_date, revision(root, self.asset_type), generation

    def _assert_history_input_current(self, target_date: date, cache_key: tuple, epoch: tuple) -> None:
        """裁剪和快照拼接期间也可能发生修正, 返回前复核同一历史输入。"""
        self._assert_integrity(target_date, enriched_only=True)
        if self._history_cache_identity(target_date) != cache_key:
            raise WorkBusyError("历史数据版本已变化，请重新计算")
        with _history_state_lock:
            if _history_clear_epoch(self.asset_type) != epoch:
                raise WorkBusyError("历史数据已刷新，请重新计算")

    @staticmethod
    def _crop_history_cache(
        frame: pl.DataFrame,
        lookback_days: int,
    ) -> pl.DataFrame | None:
        """从更大的历史窗口裁剪出调用方需要的交易日范围。"""
        if frame.is_empty() or "date" not in frame.columns:
            return None
        dates = frame.get_column("date").drop_nulls().unique().sort()
        if dates.is_empty():
            return None
        keep_count = min(len(dates), max(1, lookback_days) + 1)
        start_date = dates[-keep_count]
        return frame.filter(pl.col("date") >= start_date)

    def _assert_integrity(self, end: date, *, enriched_only=False) -> None:
        from app.services.daily_health import assert_usable

        root = getattr(getattr(self.repo, "store", None), "data_dir", None)
        if root is not None:
            assert_usable(root, self.asset_type, end=end, enriched_only=enriched_only)

    def _load_enriched_for_date(self, target_date: date) -> pl.DataFrame:
        """从 enriched parquet 读取指定日期的基础数据并即时计算完整指标+信号。

        enriched parquet 仅存 14 列。读取后需要即时计算 ma/ema/macd/kdj/rsi/boll/momentum/signal 等列。
        对于最新日, 优先使用内存缓存 (已包含完整指标)。
        """
        self._assert_integrity(target_date, enriched_only=True)
        # 优先使用 repo 最新日缓存
        cache, cache_date = self.repo.get_enriched_latest_asset(self.asset_type)
        if cache is not None and not cache.is_empty() and cache_date == target_date:
            return _join_instruments(cache, self.repo.get_instruments_asset(self.asset_type))

        # 尝试从 repo 级预计算历史缓存中提取目标日期 (仅 stock: 该缓存为股票专用)
        if self.asset_type == "stock":
            cached_hist = self.repo.get_enriched_history(target_date, 1)
            if cached_hist is not None and not cached_hist.is_empty() and "date" in cached_hist.columns:
                df = cached_hist.filter(pl.col("date") == target_date)
                if not df.is_empty():
                    logger.debug("_load_enriched_for_date: repo history cache for %s", target_date)
                    return _join_instruments(df, self.repo.get_instruments_asset(self.asset_type))

        # 历史日期: 从 parquet 读取 14 列, 即时计算指标 (慢路径)
        enriched_dir = self.repo.store.data_dir / self._enriched_dirname
        ds = target_date.isoformat()
        target_parquet = enriched_dir / f"date={ds}" / "part.parquet"

        if not target_parquet.exists():
            return pl.DataFrame()

        try:
            # glob=False: 目标分区是具体文件, 不让 Polars 把路径当 glob 展开,
            # 否则路径里的 "[" 等字符会改变匹配范围。
            df = pl.read_parquet(target_parquet, glob=False)
            if "date" not in df.columns:
                df = df.with_columns(pl.lit(target_date).cast(pl.Date).alias("date"))
        except Exception as e:  # noqa: BLE001
            logger.warning("load_enriched_for_date failed: %s", e)
            return pl.DataFrame()

        if df.is_empty():
            return df

        # 即时计算指标: 需要加载历史窗口作 warmup
        df_full = self._compute_enriched_full(df, target_date)
        return df_full

    def load_prior_consecutive(self, as_of: date, consec_col: str) -> pl.DataFrame:
        """窄读: 仅取前一交易日的 [symbol, consec_col] 两列 (谓词下推到单日 parquet)。

        consecutive_limit_ups / consecutive_limit_downs 是 enriched 的存储列,
        可直接从 parquet 读取, 无需 _load_enriched_for_date 的全量指标重算
        (历史日期该慢路径最坏会触发 9 次全市场 compute_enriched_full)。

        由近到远取 as_of 之前已存在的日分区 (即前一交易日), 读取其
        symbol + consec_col。存储列的值与重算值逐位一致 (连板计数为 run-length,
        150 天 warmup 完全覆盖 A 股最长连板, 二者相等)。

        返回列: symbol, prev_consec。找不到前一交易日时返回空 DataFrame。
        """
        enriched_dir = self.repo.store.data_dir / self._enriched_dirname
        for candidate in self._prior_partition_dates(as_of, _PRIOR_PARTITION_SCAN):
            target_parquet = enriched_dir / f"date={candidate.isoformat()}" / "part.parquet"
            if not target_parquet.exists():
                continue
            try:
                lf = pl.scan_parquet(target_parquet, glob=False)
                cols = lf.collect_schema().names()
            except Exception as e:  # noqa: BLE001
                logger.warning("load_prior_consecutive scan failed for %s: %s", candidate, e)
                return pl.DataFrame()
            # 存储列理论上必含 consec_col; 若该分区缺列则继续向前找 (与旧循环一致)
            if "symbol" not in cols or consec_col not in cols:
                continue
            try:
                return lf.select(
                    "symbol",
                    pl.col(consec_col).alias("prev_consec"),
                ).collect()
            except Exception as e:  # noqa: BLE001
                logger.warning("load_prior_consecutive read failed for %s: %s", candidate, e)
                return pl.DataFrame()
        return pl.DataFrame()

    def _prior_partition_dates(self, as_of: date, limit: int) -> list[date]:
        """enriched 目录里早于 as_of 的分区日期, 由近到远最多 limit 个。

        枚举分区目录而不是按自然日回看固定天数: 春节长假连着调休周末,
        相邻两个交易日能隔 10~11 个自然日 (如 2024-02-08 → 2024-02-19),
        固定窗口会整段落空。与 auction_benchmark._prev_trading_day
        「本地日K分区日期 = 已知交易日集合」同口径。
        """
        enriched_dir = self.repo.store.data_dir / self._enriched_dirname
        days: list[date] = []
        try:
            entries = list(enriched_dir.iterdir())
        except OSError:
            return []
        for part in entries:
            if not part.name.startswith("date="):
                continue
            try:
                day = date.fromisoformat(part.name[5:])
            except ValueError:
                continue
            if day < as_of:
                days.append(day)
        days.sort(reverse=True)
        return days[:limit]

    def _compute_enriched_full(self, df_target: pl.DataFrame, target_date: date) -> pl.DataFrame:
        """从 14 列基础数据即时计算完整 enriched (含全部指标和信号)。

        读取历史数据作为指标计算的 warmup, 计算完成后只返回目标日期的行。
        """
        # 加载 warmup 历史 (目标日期前 ~120 天)
        enriched_dir = self.repo.store.data_dir / self._enriched_dirname
        start = target_date - timedelta(days=150)
        # turnover_rate 是 enriched 存储列, 必须随行透传: 否则即时计算后该列
        # 丢失, 自定义 SQL 用它做条件会 Binder Error 被吞成空结果 (#187)
        read_cols = ["symbol", "date", "open", "high", "low", "close", "volume",
                     "amount", "auction_result_price", "auction_result_volume",
                     "auction_result_amount", "raw_close", "raw_high", "raw_low",
                     "auction_tick_count", "auction_tick_seconds",
                     "auction_trade_price_change", "auction_trade_price_range",
                     "auction_trade_volume_delta", "auction_trade_volume_per_second",
                     "auction_trade_unmatched_ratio", "auction_trade_pressure_score",
                     "auction_trade_depth_imbalance", "auction_trade_spread_pct",
                     "turnover_rate"]

        try:
            lf = (
                scan_enriched_parquet(parquet_glob(enriched_dir))
                .filter(
                    (pl.col("date") >= start)
                    & (pl.col("date") <= target_date)
                )
            )
            available = [c for c in read_cols if c in lf.collect_schema().names()]
            history_lf = lf.select(available)
        except Exception as e:  # noqa: BLE001
            logger.warning("warmup history load failed: %s", e)
            history_lf = df_target.lazy()

        symbols = df_target["symbol"].unique().sort().to_list()
        return self._compute_enriched_batches(
            history_lf,
            symbols,
            result_start=target_date,
            result_end=target_date,
        )

    def _compute_enriched_batches(
        self,
        history_lf: pl.LazyFrame,
        symbols: list[str],
        *,
        result_start: date,
        result_end: date,
    ) -> pl.DataFrame:
        """按 symbol 分批计算指标，只保留调用方需要的日期范围。"""
        from app.indicators.pipeline import compute_indicators, compute_signals, compute_limit_signals

        if not symbols:
            return pl.DataFrame()
        instruments = self.repo.get_instruments_asset(self.asset_type)
        parts: list[pl.DataFrame] = []
        # 整帧只物化一次, 后续按 symbol 切片。
        #
        # 原实现在批循环里对同一个 history_lf 反复 scan+filter+collect: 22 个批次
        # = 把同一批日期分区扫 22 遍, 单次重算实测 40~49s(2026-11-04 收盘后日志),
        # 且整段持有 _history_compute_lock, 期间所有需要历史的请求排队超时。
        # 整帧约 50 万行 × 十几列(几十 MB), 一次物化的代价远小于重复扫描。
        full_hist = (
            history_lf
            .collect(engine="streaming")
            .unique(subset=["symbol", "date"], keep="last")
            .sort(["symbol", "date"])
        )
        if full_hist.is_empty():
            return pl.DataFrame()
        for offset in range(0, len(symbols), _HISTORY_SYMBOL_BATCH_SIZE):
            batch = symbols[offset:offset + _HISTORY_SYMBOL_BATCH_SIZE]
            df_hist = full_hist.filter(pl.col("symbol").is_in(batch))
            if df_hist.is_empty():
                continue
            df_full = compute_signals(compute_indicators(df_hist))
            if self.asset_type == "stock" and instruments is not None and not instruments.is_empty():
                df_full = compute_limit_signals(
                    df_full,
                    instruments,
                    historical_shares=self.repo.get_historical_shares(),
                )
            df_result = df_full.filter(
                (pl.col("date") >= result_start) & (pl.col("date") <= result_end)
            )
            if not df_result.is_empty():
                parts.append(df_result)

        if not parts:
            return pl.DataFrame()
        result = pl.concat(parts, how="diagonal_relaxed").sort(["symbol", "date"])
        if instruments is not None and not instruments.is_empty() and "name" not in result.columns:
            inst_cols = [
                c for c in ["symbol", "name", "total_shares", "float_shares"]
                if c in instruments.columns
            ]
            result = result.join(
                instruments.select(inst_cols).unique(subset=["symbol"]),
                on="symbol",
                how="left",
            )
        return result.sort(["symbol", "date"])

    def _repository_history(self, target_date: date, lookback_days: int) -> pl.DataFrame | None:
        """优先复用 repository 的已预计算窗口, 不触发额外指标重算。"""
        t0 = time.perf_counter()
        if self.asset_type == "stock":
            cached = self.repo.get_enriched_history(target_date, lookback_days)
            if cached is not None and not cached.is_empty():
                # JOIN instruments (repo 缓存不含 name 等列)
                instruments = self.repo.get_instruments_asset(self.asset_type)
                if instruments is not None and not instruments.is_empty() and "name" not in cached.columns:
                    inst_cols = [c for c in ["symbol", "name", "total_shares", "float_shares"]
                                 if c in instruments.columns]
                    cached = cached.join(instruments.select(inst_cols), on="symbol", how="left")
                elapsed = (time.perf_counter() - t0) * 1000
                logger.info("_load_enriched_history(%s, %d): repo cache hit, %.1fms, %d rows",
                            target_date, lookback_days, elapsed, len(cached))
                return cached

        return None

    @_singleflight_history_load
    def _load_enriched_history(self, target_date: date, lookback_days: int) -> pl.DataFrame:
        """读取目标日期之前的基础行情数据, 供历史窗口策略使用。

        repository 不常驻完整历史；这里按需 scan_parquet + compute_indicators，
        并仅保留最近一次结果的短 TTL 缓存。
        """
        self._assert_integrity(target_date, enriched_only=True)
        t0 = time.perf_counter()
        # 优先级 3: scan_parquet + compute_indicators (慢路径, ~5s)
        # 计算窗口抬到 floor: 扫描范围本来就被 180 自然日封顶, 抬到这一档不增加
        # 扫描量, 却能让同一天的 41/81 两个请求共用同一份缓存。
        compute_lookback = max(lookback_days, _HISTORY_LOOKBACK_FLOOR)
        logger.warning("_load_enriched_history cache miss, computing indicators (%s, %d)...",
                       target_date, compute_lookback)
        warmup = 60
        start = target_date - timedelta(days=min((compute_lookback + warmup) * 2, 180))

        enriched_dir = self.repo.store.data_dir / self._enriched_dirname
        # 同 _compute_enriched_full: turnover_rate 存储列随行透传 (#187)
        read_cols = ["symbol", "date", "open", "high", "low", "close", "volume",
                     "amount", "auction_result_price", "auction_result_volume",
                     "auction_result_amount", "raw_close", "raw_high", "raw_low",
                     "auction_tick_count", "auction_tick_seconds",
                     "auction_trade_price_change", "auction_trade_price_range",
                     "auction_trade_volume_delta", "auction_trade_volume_per_second",
                     "auction_trade_unmatched_ratio", "auction_trade_pressure_score",
                     "auction_trade_depth_imbalance", "auction_trade_spread_pct",
                     "turnover_rate"]

        try:
            # 只扫 start..target_date 之间实际存在的日期分区, 避免 glob 全量历史
            # 分区(数据可回溯多年, 全量 glob 会把几千个 date= 分区元数据都读一遍)。
            paths: list[str] = []
            cursor = start
            while cursor <= target_date:
                part = enriched_dir / f"date={cursor.isoformat()}" / "part.parquet"
                if part.exists():
                    paths.append(str(part))
                cursor += timedelta(days=1)
            if not paths:
                # 按 date= 目录逐个探测是性能优化 (避免几千个分区元数据全量枚举)。
                # 探测为空 (目录尚未落地/命名变体/测试替身) 时回退 glob, 保持既有行为;
                # parquet_glob 负责 Windows 上大小写/Unicode 目录名的转义。
                paths = [parquet_glob(enriched_dir)]
            lf = scan_enriched_parquet(paths)
            available = [c for c in read_cols if c in lf.collect_schema().names()]
            history_lf = lf.select(available)
            trading_dates = (
                history_lf.select("date")
                .unique()
                .sort("date")
                .collect(engine="streaming")["date"]
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("load_enriched_history failed: %s", e)
            return pl.DataFrame()

        if trading_dates.is_empty():
            return pl.DataFrame()
        instruments = self.repo.get_instruments_asset(self.asset_type)
        if instruments is not None and not instruments.is_empty() and "symbol" in instruments.columns:
            symbols = instruments["symbol"].unique().sort().to_list()
        else:
            symbols = (
                history_lf.select("symbol")
                .unique()
                .collect(engine="streaming")["symbol"]
                .sort()
                .to_list()
            )
        lookback_start = (
            trading_dates[-(compute_lookback + 1)]
            if len(trading_dates) > compute_lookback
            else trading_dates[0]
        )
        df_full = self._compute_enriched_batches(
            history_lf,
            symbols,
            result_start=lookback_start,
            result_end=target_date,
        )

        elapsed = (time.perf_counter() - t0) * 1000
        logger.info("_load_enriched_history(%s, %d): computed in %.1fms, %d rows",
                    target_date, compute_lookback, elapsed, len(df_full))

        return df_full

    def load_monitor_history(self, target_date: date, lookback_days: int) -> pl.DataFrame:
        """监控只加载当日前历史, 当日数据由监控引擎拼入当前行情。

        减一天是截止上界, 不是用自然日替代 N 个交易日; 窗口仍由加载器按
        实际交易日期裁剪。这样今日实时写盘不会失效稳定的历史暖机输入。
        """
        return self._load_enriched_history(target_date - timedelta(days=1), lookback_days)

    def run(
        self,
        as_of: date,
        conditions: list[str],
        order_by: str | None = None,
        limit: int = 30,
        pool: list[str] | None = None,
    ) -> ScreenerResult:
        """自定义 SQL 条件筛选。

        先通过 Polars 即时计算完整指标, 再用 DuckDB 做 SQL WHERE 过滤。
        kline_enriched DuckDB 视图只有 14 列, 不能直接用于指标过滤。
        """
        self._assert_integrity(as_of)
        t0 = time.perf_counter()

        if not conditions:
            return ScreenerResult(as_of=as_of, strategy=None)

        # 从即时计算获取完整 enriched 数据
        df = self._load_enriched_for_date(as_of)
        if df.is_empty():
            return ScreenerResult(as_of=as_of, strategy=None)

        # Pool 过滤
        if pool:
            df = df.filter(pl.col("symbol").is_in(pool))

        # 用 DuckDB 做 SQL 过滤 (注册临时视图)
        # 用独立的 :memory: 连接 (而非复用 repo 共享连接的 cursor): conditions 是用户
        # 传入的 SQL 片段, 隔离连接下注入至多能碰 read_csv/read_parquet 文件; 若复用共享
        # 连接则会把 app 已注册的真实业务表也暴露给注入, 扩大攻击面。隔离连接创建开销极低。
        # 再关闭 external_access, 让注入的文件读写函数 (read_parquet/COPY 等) 直接报错,
        # 视图数据仍通过 con.register 注入, 不受该开关影响 (#224)。
        con = None
        try:
            import duckdb
            con = duckdb.connect(
                database=":memory:", config={"enable_external_access": False}
            )
            con.register("enriched", df.to_arrow())
            where = " AND ".join(f"({c})" for c in conditions)
            sql = f"SELECT * FROM enriched WHERE {where}"
            if order_by:
                sql += f" ORDER BY {order_by}"
            if limit:
                sql += f" LIMIT {limit}"
            df_result = con.execute(sql).pl()
        except Exception as e:  # noqa: BLE001
            logger.warning("screener SQL query failed: %s", e)
            df_result = pl.DataFrame()
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass

        rows = df_result.to_dicts() if not df_result.is_empty() else []
        elapsed = (time.perf_counter() - t0) * 1000

        return ScreenerResult(
            as_of=as_of,
            strategy=None,
            rows=rows,
            total=len(rows),
            elapsed_ms=elapsed,
        )

    def build_strategy_context(
        self,
        engine,
        as_of: date,
        strategy_ids: list[str],
        *,
        timeframe: str = "1d",
        params_map: dict[str, dict] | None = None,
        overrides_map: dict[str, dict] | None = None,
        current: pl.DataFrame | None = None,
        market=None,
        cache_key: str | None = None,
        live_snapshot: bool = False,
    ):
        """按调用方要求装配标准策略数据上下文，不解释策略公式。

        live_snapshot 仅用于日线实时预览: 历史截止到昨日, 当日只用本次捕获的
        current, 禁止按日级代次复用整份实时矩阵。默认仍严格读取 as_of 窗口。
        """
        from app.strategy.engine import StrategyDataContext

        self._assert_integrity(as_of)
        use_live_snapshot = live_snapshot and timeframe == "1d"
        live_history_key = None
        if use_live_snapshot:
            history_end = as_of - timedelta(days=1)
            live_history_key = self._history_cache_identity(history_end)
            with _history_state_lock:
                live_history_epoch = _history_clear_epoch(self.asset_type)
        if current is None:
            current = self._load_enriched_for_date(as_of)
        if timeframe == "1m":
            # 分钟策略数据源是本地当日分钟K分区 (单分区文件直读), 与日线
            # enriched 历史窗口无关, 不走 required_history_bars 日线路径。
            history = self._load_minute_history(as_of, current)
            # 策略声明 META["daily_history_bars"] 时额外装配日线 enriched 窗口,
            # 供分钟策略叠加日线维度条件 (如 N 日内涨停过)。
            daily_history = None
            if engine is not None:
                daily_bars = engine.minute_daily_history_bars(strategy_ids)
                if daily_bars > 0:
                    daily_history = self._load_enriched_history(as_of, daily_bars)
            return StrategyDataContext(
                asset_type=self.asset_type,
                timeframe=timeframe,
                as_of=as_of,
                current=current,
                history=history,
                daily_history=daily_history,
                market=None,
                cache_key=cache_key,
            )
        history_bars = engine.required_history_bars(
            strategy_ids,
            params_map=params_map,
            overrides_map=overrides_map,
        )
        history = None
        if history_bars > 1:
            if use_live_snapshot:
                # 只共享稳定历史输入, 本次捕获的 current 是本次实时计算的唯一当日行。
                # 无论历史加载期间行情软更新多少次, 都不能将两个当日时点混进一份矩阵。
                prior = self.load_monitor_history(as_of, history_bars)
                if current is None or current.is_empty() or "date" not in current.columns:
                    raise ValueError("实时策略缺少目标日期的行情快照")
                current_day = current.filter(pl.col("date") == as_of)
                if current_day.is_empty():
                    raise ValueError("实时策略缺少目标日期的行情快照")
                parts = [current_day]
                if prior is not None and not prior.is_empty():
                    parts.insert(0, prior.filter(pl.col("date") < as_of))
                history = pl.concat(parts, how="diagonal_relaxed").sort(["symbol", "date"])
                cropped = self._crop_history_cache(history, history_bars)
                history = cropped if cropped is not None else history
            else:
                history = self._load_enriched_history(as_of, history_bars)
        # enriched 换代号: 供 engine.build_shared_matrix 的矩阵缓存做失效指纹
        # (取不到时 None → 缓存 fail-closed 不启用)
        if use_live_snapshot:
            # 不能用同一个历史代次缓存不同 current 快照构建出的共享矩阵。
            self._assert_history_input_current(history_end, live_history_key, live_history_epoch)
            data_generation = None
        else:
            try:
                data_generation = self.repo.get_matrix_data_generation(self.asset_type)
            except Exception:  # noqa: BLE001
                data_generation = None
        return StrategyDataContext(
            asset_type=self.asset_type,
            timeframe=timeframe,
            as_of=as_of,
            current=current,
            history=history,
            market=market,
            cache_key=cache_key,
            data_generation=data_generation,
        )

    def _load_minute_history(self, as_of: date, current: pl.DataFrame | None) -> pl.DataFrame:
        """分钟策略数据源: 优先 as_of 当日分钟分区, 缺失时回退全市场最近分区。

        只按日期直读单个分区文件 (get_minute_by_dates), 与全量 glob 扫描解耦,
        内存只随当日分区大小 (~67万行) 走。标的池限定为 enriched 快照 universe;
        分区与快照的日期差是允许的 (分钟分区可能比 enriched 更新, 行自带时间戳)。
        """
        if self.asset_type != "stock":
            raise ValueError("分钟策略当前仅支持 A 股")
        symbols: list[str] = []
        if current is not None and not current.is_empty():
            symbols = current["symbol"].cast(pl.Utf8).unique().to_list()
        if not symbols:
            return pl.DataFrame()
        df = self.repo.get_minute_by_dates(symbols, [as_of])
        # tdxapi 全市场实时行情同时落入 quote_ticks。分钟策略优先消费已落盘
        # minute parquet；当日分区尚未由分钟同步任务生成时，从 quote_ticks
        # 按累计量额差值聚合出可重启复用的 1m K，不依赖另一个全量分钟权限。
        try:
            from app.market_time import cn_today
            from app.services import quote_tick_store

            if df.is_empty() or as_of == cn_today():
                quote_bars = quote_tick_store.minute_bars_from_ticks(
                    self.repo.store.data_dir,
                    target_date=as_of,
                    symbols=symbols,
                    # 已有本地分区时只读最近文件补齐尾部; 冷启动才扫描全天。
                    full=df.is_empty(),
                )
                if not quote_bars.is_empty():
                    if df.is_empty():
                        df = quote_bars
                    else:
                        df = (
                            pl.concat([df, quote_bars], how="vertical_relaxed")
                            .unique(subset=["symbol", "datetime"], keep="last")
                            .sort(["symbol", "datetime"])
                        )
        except Exception as exc:  # noqa: BLE001
            logger.debug("quote_ticks minute fallback skipped(%s): %s", as_of, exc)
        if df.is_empty():
            fallback = self.repo.latest_minute_date_global()
            if fallback is None:
                raise ValueError(
                    "无分钟K数据 — 请先在 数据→分钟K 完成同步, 或开启盘中增量刷新"
                )
            if fallback != as_of:
                df = self.repo.get_minute_by_dates(symbols, [fallback])
        return df

    def latest_date(self) -> date | None:
        if self.asset_type != "stock":
            _, d = self.repo.get_enriched_latest_asset(self.asset_type)
            return d
        d = self.repo.enriched_latest_date()
        if d:
            return d
        # 回退 DuckDB
        try:
            res = self.repo.execute_one(
                "SELECT max(date) FROM kline_enriched",
            )
            if res and res[0]:
                d = res[0]
                return d if isinstance(d, date) else date.fromisoformat(str(d))
        except Exception:  # noqa: BLE001
            return None
        return None

    def latest_strategy_date(self) -> date | None:
        """返回当前可用于正式日线策略的最新日期。

        enriched 最新分区可能是盘中实时快照，不能直接作为正式选股日期。
        统一交给 strategy_date 模块按 15:30 截止时间过滤。
        """
        from app.services.strategy_date import latest_strategy_date

        return latest_strategy_date(
            self.repo.store.data_dir,
            self.asset_type,
        )

    def coverage_warnings(self, as_of: date, *, required_bars: int | None = None) -> list[str]:
        """数据充足性提示 (#303): enriched 覆盖不足时返回用户可读警告, 充足返回 []。

        空库首跑只拉到 1 个交易日时, 均线/动量/量比等指标暖机不足, 策略会静默
        全 0 — 这里把"数据不够"显式说出来。required_bars 缺省用通用暖机窗口
        (自定义 SQL 筛选); 策略运行传 engine.required_history_bars 的精确值。
        available 为 0 时 enriched 为空, 上层 latest_date 已 400, 不重复提示。
        """
        available = enriched_history_days(self.repo.store.data_dir, self.asset_type, as_of)
        if available == 0:
            return []
        need = required_bars if required_bars and required_bars > 0 else MIN_INDICATOR_WARMUP_DAYS
        if available >= need:
            return []
        return [
            f"本地数据仅覆盖 {available} 个交易日, 低于本次计算所需约 {need} 天暖机窗口 — "
            "指标可能失真或全部落空 (策略命中 0)。建议先全量回填日K并重算指标 "
            "(数据页「日K批量同步」, 符号需带交易所后缀)"
        ]
