"""全局实时行情服务。

集中管理全市场行情拉取 + enriched 缓存, 供盘中选股、自选股等所有模块复用。

架构:
  - 后台线程轮询 TickFlow get_by_universes(["CN_Equity_A", "CN_ETF"]) + 核心指数按码拉取
    (自定义源走 provider.get_realtime() + 可选 get_realtime_indices() 指数补充)
  - 拉取行情 → 写 kline_daily (不复权) + 增量计算 enriched → 写盘 + 更新缓存
  - _enriched_cache 是唯一的盘中数据源 (OHLCV + 全套技术指标)
  - _live_agg_cache 是递推状态 (只加载一次, 盘中不变)

数据流 (每轮 ~15s):
  1. API 拉取 → raw_records (临时变量)
  2. raw_records → 写 kline_daily (不复权原始价格)
  3. raw_records → 更新 _enriched_cache 的 OHLCV
  4. 增量计算 enriched 指标 (~50ms)
  5. 写 kline_daily_enriched + 替换 _enriched_cache
  6. 通知 SSE

生命周期:
  - 服务启动时读取 preferences, 若 enabled 则自动启动线程
  - 运行中可通过 API 切换开关
  - 关闭时停止线程
"""
from __future__ import annotations

import asyncio
import inspect
import logging
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from datetime import date, datetime, timedelta
from datetime import time as dt_time
from pathlib import Path
from typing import ClassVar

import polars as pl

from app.market_time import CN_TZ, cn_now, cn_today, is_trading_weekday
from app.parquet import parquet_glob, scan_daily_parquet
from app.polars_guard import guarded_collect
from app.services.index_const import CORE_INDEX_SYMBOLS
from app.services.index_const import CORE_INDEX_SYMBOLS as DEFAULT_CORE_INDEX_SYMBOLS
from app.strategy.intraday_signals import IntradaySignalEvaluator
from app.strategy.monitor import format_alert_quote

# 告警来源 → 中文标签 (webhook 标题 / 系统通知标题共用)
SOURCE_LABELS = {
    "strategy": "策略", "signal": "信号", "price": "价格",
    "market": "异动", "ladder": "连板梯队", "sector": "板块",
    "volume_delta": "放量", "abnormal": "异动", "date": "日期提醒",
    "paper": "模拟盘", "guardian": "持仓守护",
}

# final 定版确认容差: 快照时间戳允许早于边界 5s 内 (供应商时间戳精度不一)
_FINAL_CONFIRM_SLACK_MS = 5_000

def _has_enriched_history(repo, asset_type: str) -> bool:
    """本地是否已有该资产的 enriched 历史分区 (冷启动判定, 只列目录不读文件)。

    热路径能否同步全量, 取决于本地有没有可用的历史: 冷启动时同步全量要扫盘,
    会阻塞行情轮, 只能转后台预热; 已有历史则能立刻算出当日行, 必须同轮写完 ——
    读侧(个股详情、看板)在本轮返回后立即要读到刚推的行情。
    """
    data_dir = getattr(getattr(repo, "store", None), "data_dir", None)
    if data_dir is None:
        return False
    from app.repository import enriched_dirname

    try:
        return next(iter((data_dir / enriched_dirname(asset_type)).glob("date=*")), None) is not None
    except OSError:
        return False

# final 定版边界与重试窗口终点 (北京时间)。收盘窗口终点 15:30, 恰与盘后管道
# 启动同时: 管道运行期间轮询本就被暂停, 此后未确认的定版不再写盘, 当日分区
# 由管道按官方日线值级校正 —— 避免定版重试与权威重建互相覆盖。
_FINAL_BOUNDARY = {"morning_final": dt_time(11, 30), "close_final": dt_time(15, 0)}
_FINAL_DEADLINE = {"morning_final": dt_time(12, 10), "close_final": dt_time(15, 30)}


def _body_with_quote(body: str, ev: dict) -> str:
    """推送正文尾部补上触发时的现价/涨跌幅 (日期提醒无行情, 自然为空)。

    默认告警的 message 已由引擎拼过引语 (monitor._default_message), 这里仅在正文
    尚未带引语时追加, 避免「现价」出现两遍 (自定义 message 的规则则补上这一句)。
    """
    quote_tail = format_alert_quote(ev.get("price"), ev.get("change_pct"))
    if not quote_tail or body.endswith(quote_tail):
        return body
    return f"{body} · {quote_tail}"

logger = logging.getLogger(__name__)

REALTIME_TEXT_FIELDS = {
    "symbol", "name", "session", "price_type", "market_phase",
    "auction_unmatched_side",
}
REALTIME_NUMERIC_FIELDS = {
    "last_price", "prev_close", "open", "high", "low", "volume", "amount",
    "change_pct", "change_amount", "amplitude", "turnover_rate",
    "auction_price", "auction_matched_volume", "auction_unmatched_volume",
    "auction_change_pct", "auction_unmatched_ratio", "auction_pressure_score",
}
REALTIME_RECORD_SCHEMA_OVERRIDES = {
    **{field: pl.Utf8 for field in REALTIME_TEXT_FIELDS},
    **{field: pl.Float64 for field in REALTIME_NUMERIC_FIELDS},
}

# Webhook(飞书等)投递专用线程池 —— 与行情轮询线程隔离。
# send_feishu 内置重试(最坏 ~3x5s 超时 + 退避), 若在 _poll_loop 上同步投递,
# webhook 慢/宕机会逐条累加, 拖垮整条实时行情+告警轮询。这里 fire-and-forget,
# 失败由 webhook_adapter 记 WARNING(可见), 但绝不阻塞热路径。
_WEBHOOK_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="feishu-webhook")

# 系统通知投递专用单线程池 —— 同因隔离。notify_adapter 底层是 subprocess
# (osascript/notify-send, 每条最长 5s 超时), 在 _poll_loop 上同步逐条执行的话,
# 告警风暴会让一轮监控评估阻塞数十秒, 拖慢行情拉取与 SSE 推送。
# 单 worker 保序且限制并发, fire-and-forget。
_SYSNOTIFY_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sys-notify")


def shutdown_delivery_executors() -> None:
    """应用关闭时放弃仍在排队的投递并关闭投递线程池 (lifespan shutdown 调用)。

    不调用则 daemon 工作线程随进程退出, 排队中的 webhook/系统通知静默丢失。
    """
    _WEBHOOK_EXECUTOR.shutdown(wait=False, cancel_futures=True)
    _SYSNOTIFY_EXECUTOR.shutdown(wait=False, cancel_futures=True)


def _deliver_system_notify(title: str, body: str) -> None:
    """在线程池里投递一条系统通知; 异常静默 (与同步路径的容错口径一致)。"""
    from app.services import notify_adapter

    try:
        notify_adapter.notify(title, body)
    except Exception:  # noqa: BLE001
        logger.debug("系统通知发送异常 (不影响告警主流程)")

def _is_trade_price_record(record: dict) -> bool:
    """是否可写入日 K/enriched 的真实成交快照。

    TDX 集合竞价阶段会返回 K.Close=0, 同时把虚拟参考价放在五档里。
    这类数据对开盘判断有价值,但不是成交价,不能写入日 K。
    """
    if record.get("price_type") == "auction_reference":
        return False
    try:
        return float(record.get("last_price") or record.get("close") or 0) > 0
    except (TypeError, ValueError):
        return False


def _has_usable_quote_price(record: dict) -> bool:
    """同轮快照是否含可用价格；竞价参考价仍可用于展示。"""
    try:
        price = float(record.get("last_price") or record.get("close") or 0)
    except (TypeError, ValueError):
        return False
    return math.isfinite(price) and price > 0


def _realtime_records_frame(records: list[dict]) -> pl.DataFrame:
    """用固定 schema 构造实时行情 DataFrame, 避免全市场批次类型推断漂移。"""
    return pl.DataFrame(
        records,
        schema_overrides=REALTIME_RECORD_SCHEMA_OVERRIDES,
        infer_schema_length=None,
    )


class QuoteSubscriber:
    """一个 SSE 连接对应一个订阅者: 独立事件 + 独立队列。

    此前四个通道共用服务级 Event + pending 列表, pop 是「取走」语义:
    多客户端 (多标签页/多设备) 时告警只会被先醒来的连接消费, 其余永远
    收不到; 共享 Event 的 clear/wait 也存在互相吞信号的竞态。
    改为每连接独立订阅者后, 事件对所有客户端广播。
    """

    def __init__(self, max_alerts: int = 1000, max_reviews: int = 200) -> None:
        self._event = threading.Event()
        self._async_loop = None
        self._async_event = None
        self._lock = threading.Lock()
        self._max_alerts = max_alerts
        self._max_reviews = max_reviews
        self._quote_updated = False
        self._strategy_results_updated = False
        self._depth_updated = False
        self._daily_integrity_updated: bool | None = None
        self._data_updated: set[str] = set()
        self._alerts: list[dict] = []
        self._reviews: list[str] = []

    # ── 消费侧 (SSE generator 线程) ──────────────────────
    def wait(self, timeout: float = 5.0) -> bool:
        """阻塞等待任一通道有新信号。"""
        return self._event.wait(timeout=timeout)

    def _notify(self) -> None:
        self._event.set()
        if self._async_loop is not None and not self._async_loop.is_closed():
            with suppress(RuntimeError):  # The event loop may close during shutdown.
                self._async_loop.call_soon_threadsafe(self._async_event.set)

    async def wait_async(self, timeout: float = 5.0) -> bool:
        # One asyncio event per connection avoids occupying a thread for every
        # idle SSE client. The threading event preserves existing sync consumers.
        loop = asyncio.get_running_loop()
        with self._lock:
            if self._async_loop is not loop:
                self._async_loop, self._async_event = loop, asyncio.Event()
            self._async_event.clear()
            if self._event.is_set():
                return True
            event = self._async_event
        try:
            await asyncio.wait_for(event.wait(), timeout)
            return True
        except TimeoutError:
            return False

    def pop(self) -> dict:
        """原子取走全部待推送内容并复位事件。"""
        with self._lock:
            out = {
                "quote_updated": self._quote_updated,
                "strategy_results_updated": self._strategy_results_updated,
                "depth_updated": self._depth_updated,
                "alerts": self._alerts,
                "reviews": self._reviews,
            }
            if self._daily_integrity_updated is not None:
                out["daily_integrity_updated"] = self._daily_integrity_updated
            if self._data_updated:
                out["data_updated"] = sorted(self._data_updated)
            self._data_updated.clear()
            self._daily_integrity_updated = None
            self._quote_updated = False
            self._strategy_results_updated = False
            self._depth_updated = False
            self._alerts = []
            self._reviews = []
            self._event.clear()
            return out

    # ── 生产侧 (行情轮询 / depth / 复盘线程) ─────────────
    def push_alerts(self, alerts: list[dict]) -> None:
        with self._lock:
            self._alerts.extend(alerts)
            if len(self._alerts) > self._max_alerts:  # 背压: 丢弃最旧
                self._alerts = self._alerts[-self._max_alerts:]
            self._notify()

    def push_review(self, event_json: str) -> None:
        with self._lock:
            self._reviews.append(event_json)
            if len(self._reviews) > self._max_reviews:
                self._reviews = self._reviews[-self._max_reviews:]
            self._notify()

    def clear_alerts(self) -> None:
        with self._lock:
            self._alerts = []
            if (
                not self._quote_updated
                and not self._strategy_results_updated
                and not self._depth_updated
                and self._daily_integrity_updated is None
                and not self._data_updated
                and not self._reviews
            ):
                self._event.clear()

    def notify_quote(self) -> None:
        with self._lock:
            self._quote_updated = True
            self._notify()

    def notify_daily_integrity(self, data_changed: bool) -> None:
        with self._lock:
            self._daily_integrity_updated = bool(self._daily_integrity_updated or data_changed)
            self._notify()

    def notify_data(self, kind: str) -> None:
        with self._lock:
            self._data_updated.add(kind)
            self._notify()

    def notify_strategy_results(self) -> None:
        with self._lock:
            self._strategy_results_updated = True
            self._notify()

    def notify_depth(self) -> None:
        with self._lock:
            self._depth_updated = True
            self._notify()


# 落盘节流间隔: last_fetch_ms 仅在进程重启后用于显示"最后获取时间"(运行中读内存值),
# 每 30s 持久化一次足够, 避免 expert 档每秒一轮的全量 preferences 重写磁盘。
_LAST_FETCH_WRITE_INTERVAL_MS = 30_000.0
_last_fetch_written_at_ms: float = 0.0


def _persist_last_fetch(fetched_at_ms: float) -> None:
    """把"最后获取"时间戳持久化到 preferences, 使进程重启后仍可显示。

    放在锁外调用 (IO); 失败不影响主流程 (内存值已更新, 下次 fetch 再写)。
    距上次成功落盘不足 30s 时跳过 (节流只影响落盘频率, 内存值不受影响)。
    """
    global _last_fetch_written_at_ms
    if (fetched_at_ms - _last_fetch_written_at_ms) < _LAST_FETCH_WRITE_INTERVAL_MS:
        return
    try:
        from app.services import preferences
        preferences.save({"last_fetch_ms": round(fetched_at_ms, 0)})
        _last_fetch_written_at_ms = fetched_at_ms
    except Exception as e:  # noqa: BLE001
        logger.debug("last_fetch_ms 持久化失败 (不影响行情): %s", e)


def _monitor_name_map(repo) -> dict[str, str]:
    """监控回填用的 symbol → name 映射 (股票 + ETF + 指数, 股票优先)。

    走 repo.get_name_map() 的进程内 memo (三份 instruments 维表刷新时失效),
    避免每轮监控对 ~7000 行维表 iter_rows 重建。过滤空名称与旧行为一致。
    """
    return {s: n for s, n in repo.get_name_map().items() if n}


class QuoteService:
    """全局实时行情服务 — 单例。"""

    CORE_INDEX_SYMBOLS = DEFAULT_CORE_INDEX_SYMBOLS

    # 档位 → 最小轮询间隔 (秒)
    TIER_MIN_INTERVAL: ClassVar[dict[str, float]] = {
        "expert": 1.0,
        "pro": 3.0,
        "starter": 6.0,
        "free": 6.0,
    }
    PROVIDER_MIN_INTERVAL: ClassVar[dict[str, float]] = {
        "tdxapi": 3.0,
    }
    # 插件/自定义源: 不受 TickFlow 档位保护约束, 通用下限 1s (默认间隔仍为 DEFAULT_INTERVAL)
    CUSTOM_PROVIDER_MIN_INTERVAL = 1.0
    DEFAULT_INTERVAL = 6.0
    MAX_INTERVAL = 60.0
    # 全量 enriched 是冷路径兜底, 同一天最多启动一次, 避免 live_agg
    # 暂不可用时每轮行情都重复扫描 90 日 × 全市场 parquet。
    FULL_ENRICHED_REBUILD_COOLDOWN_S = 60.0
    # 行情快照"数据龄"告警阈值(秒)。监控推送用的是 enriched 里的 quote_ts 对应价,
    # 若快照已过去这么久, 推出去的价格就不再是"当时的价格" —— 必须让日志/告警
    # 带着这个数字, 否则"实时推送"无法被验证。
    MONITOR_STALE_WARN_S = 15.0

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # 生命周期锁: 串行化 start/stop/enable 的 check-then-act。两个并发开关
        # (双标签页 PUT /preferences + boot_check) 无锁交错会各起一条轮询线程
        # (双倍拉取配额 + 重复 SSE 广播)。锁内不做 IO (join/偏好读写都在锁外)。
        self._lifecycle_lock = threading.Lock()
        # 串行化行情拉取: 手动 POST /refresh 与后台轮询线程可能并发调用
        # _fetch_quotes, 两者同时写同一批 parquet/缓存会互相覆盖
        self._fetch_lock = threading.Lock()
        # 监控评估专用锁: 评估已移出 _fetch_lock (评估链含告警落盘/模拟盘逐账户
        # IO/webhook 判定, 留在取数锁内会阻塞下一轮拉取与手动刷新), 此锁保证
        # 两轮评估不并发 (原先由取数锁隐式串行)。
        self._evaluate_lock = threading.Lock()
        # 监控评估异步化: 行情线程只投递"该评估了"的信号, 评估跑在独立线程。
        # 单槽 latest-wins —— 评估比取数慢时丢弃积压, 只算最新状态。
        self._monitor_wake = threading.Event()
        self._monitor_stop = threading.Event()
        self._monitor_thread: threading.Thread | None = None
        self._strategy_workers = None
        # 全量 enriched 采用 single-flight: 行情轮询只负责提交一次后台任务,
        # 后续轮次合并掉, 不阻塞下一轮行情采集和 HTTP 请求。
        self._enriched_rebuild_lock = threading.Lock()
        self._enriched_rebuild_running = False
        self._enriched_rebuild_last_started = 0.0
        self._running = False
        self._enabled = False      # 全局开关 (持久化到 preferences)
        # 暂停态: 盘后管道/数据修正运行期间临时暂停取数, 防止与管道写同一批 parquet 竞态。
        # 与 _enabled 不同 — pause 不改 preferences、不 stop 线程, 仅让轮询循环跳过取数;
        # 进程重启后 _paused 归零, 从 preferences 恢复真实开关态, 无"假关闭"副作用。
        self._paused = False
        self._interval = self.DEFAULT_INTERVAL
        self._thread: threading.Thread | None = None
        self._repo = None          # 延迟注入, 避免循环导入
        # SSE 订阅者集合: 每个 /stream 连接一个 QuoteSubscriber, 事件广播到所有订阅者
        self._subscribers: set[QuoteSubscriber] = set()
        # A process identity prevents revision collisions after a server restart.
        self._stream_id = str(time.time_ns())
        self._quote_revision = 0
        self._strategy_revision = 0
        self._data_revisions = {"daily": 0, "minute": 0}
        self._strategy_monitor = None            # 延迟注入
        self._app_state = None                   # 延迟注入 (FastAPI app.state)
        # 异动边缘规则上次评估时间戳 (秒)。异动快照历史部分有 60s 缓存,
        # 但每次构建仍有全市场循环, 轮询线程里限频到 30s 一次。
        self._abnormal_last_eval = 0.0
        # 上一轮行情轮的结束时刻 (perf_counter)。只用于打印轮次周期, 用来判断
        # "行情轮实际多久一次" —— 串行链路下周期 = 取数 + 监控评估, 排查是否
        # 被监控评估拖长时, 需要这两个数字分开看。
        self._last_round_perf = 0.0

        # 拉取元信息 (给 SSE / status 用)
        self._fetch_time: float = 0.0       # perf_counter (用于计算 quote_age_ms)
        self._fetch_ms: float = 0.0         # 拉取耗时 (毫秒)
        # _fetched_at 持久化到 preferences: 进程重启后仍能显示"最后获取"时间,
        # 不因关闭开关/重启而归零 (数据页卡片常驻显示, 方便判断上次拉取时刻)。
        try:
            from app.services import preferences as _prefs
            self._fetched_at: float = float(_prefs.load().get("last_fetch_ms", 0.0))
        except Exception:  # noqa: BLE001
            self._fetched_at = 0.0      # 拉取完成的 Unix 时间戳 (毫秒)
        self._symbol_count: int = 0
        self._index_symbol_count: int = 0
        self._etf_symbol_count: int = 0
        self._index_quotes_cache: pl.DataFrame | None = None
        self._intraday_signal_evaluator = IntradaySignalEvaluator()
        self._intraday_signal_bucket: dict[str, str] = {}
        # 午休/收盘最终同步状态: 到边界后必须成功拉取一版行情, 再进入休盘态。
        self._final_sync_done: set[tuple[date, str]] = set()
        self._final_sync_failed: dict[tuple[date, str], str] = {}
        # 最近一次 final 定版拉取是否取得边界后快照 (None=非 final 拉取)
        self._last_final_confirmed: bool | None = None
        self._holiday_active = False  # 交易日探针当前是否判休市 (日志去重)
        # 轮询放量 (volume_delta 规则): 上一轮全市场股票快照的 (累计成交量[手], 累计成交额[元])。
        # 每轮全量快照后更新 (含非连续竞价时段, 保证 13:00 恢复时 prev 是 12:59
        # 而非 11:30); 跨交易日清空; cur < prev (数据源重置) 时丢弃该轮差值。
        self._prev_stock_volume: dict[str, tuple[float, float]] | None = None
        self._prev_volume_fetched_at: float | None = None   # epoch 毫秒
        self._prev_volume_date: date | None = None
        # 最近一轮的有效差值 (vol_delta[手], amt_delta[元]) - 仅连续竞价时段内、
        # prev 不早于本时段开盘时计算
        self._volume_delta: dict[str, tuple[float, float]] = {}
        self._volume_delta_span_s: float = 0.0
        self._live_history_cache: dict[str, tuple[tuple, pl.DataFrame]] = {}
        from app.services.quote_demand import QuoteDemand
        self._quote_demand = QuoteDemand()

    # ================================================================
    # 生命周期
    # ================================================================

    def start(self, interval: float = 0.0) -> None:
        """启动后台行情轮询线程。"""
        if interval <= 0:
            from app.services import preferences
            interval = preferences.get_realtime_quote_interval()
        clamped = self._clamp_interval(interval)
        # 预热在持锁前完成: 内部抓一轮全市场行情(数秒~数十秒),
        # 放在锁内会让并发的 stop()/enable() 长时间等待。
        self._prime_quotes_once()
        with self._lifecycle_lock:
            if self._running:
                return
            self._interval = clamped
            self._running = True
            self._enabled = True
            self._thread = threading.Thread(target=self._poll_loop, daemon=True)
            self._thread.start()
            # 监控评估线程与行情线程同生命周期 (上游 _lifecycle_lock 保护启停)
            self._start_monitor_worker()
        self._save_enabled(True)
        logger.info("行情服务已启动, 轮询间隔 %.1fs", self._interval)

    def stop(self, *, persist_enabled: bool = True) -> None:
        """停止后台行情轮询线程。

        persist_enabled=False 用于进程退出/热重载清理线程, 不代表用户关闭实时行情。
        """
        with self._lifecycle_lock:
            self._running = False
            self._enabled = False
            self._stop_monitor_worker()
            thread = self._thread
            self._thread = None
        if thread:
            thread.join(timeout=10)
        self._live_history_cache.clear()
        # 此处不持久化关闭: lifespan shutdown (容器停止/重启) 也调用 stop,
        # 持久化 False 会让每次重启后实时行情都变关闭、需手动再开。
        # 持久化语义归 disable() (用户主动关闭)。
        logger.info("行情服务已停止")

    def enable(self) -> bool:
        """开启自动行情 (不立即启动线程, 等下一个交易时段)。

        none 档无实时行情权限,拒绝开启并返回 False;
        free 档开启自选实时,starter+ 开启全市场实时。返回值表示是否真正开启。
        """
        if not self.is_realtime_allowed():
            logger.warning("实时行情开启被拒:当前档位(none)无实时行情权限")
            return False
        self._enabled = True
        self._save_enabled(True)
        from app.services import preferences
        interval = self._clamp_interval(preferences.get_realtime_quote_interval())
        if not self._running:
            # 预热在持锁前完成: 内部会抓一轮全市场行情, 持锁期间 stop() 会被阻塞。
            self._prime_quotes_once()
        with self._lifecycle_lock:
            if not self._running:
                self._interval = interval
                self._running = True
                self._thread = threading.Thread(target=self._poll_loop, daemon=True)
                self._thread.start()
                self._start_monitor_worker()
        logger.info("行情服务已启用, 轮询间隔 %.1fs", self._interval)
        return True

    def disable(self) -> None:
        """关闭自动行情。"""
        self.stop()
        self._save_enabled(False)
        logger.info("行情服务已关闭")

    # ================================================================
    # 临时暂停 (盘后管道/数据修正期间, 防止写盘竞态)
    # ================================================================

    def pause(self) -> None:
        """临时暂停行情轮询取数 (不关闭线程、不改 preferences)。

        用于盘后管道/数据修正运行期间, 防止实时行情覆写管道正在写的 parquet。
        与 stop() 的区别: 线程继续存活但跳过 _fetch_quotes; preferences 开关态不变,
        管道结束调用 resume() 即恢复。线程级检查, 即时生效, 无 join 等待。
        """
        self._paused = True
        logger.info("行情轮询已临时暂停 (管道/修正运行中)")

    def resume(self) -> None:
        """恢复暂停的行情轮询取数 (对应 pause)。"""
        self._paused = False
        logger.info("行情轮询已恢复")

    def is_paused(self) -> bool:
        """是否处于临时暂停态 (管道运行期间)。"""
        return self._paused

    @contextmanager
    def paused(self):
        """上下文管理器: 进入时暂停轮询取数, 退出时(含异常)自动恢复。

        供盘后管道/数据修正复用:
            with quote_service.paused():
                run_pipeline(...)
        无论正常结束还是异常/crash, finally 都会 resume (除非进程直接被 kill)。
        """
        self.pause()
        try:
            yield
        finally:
            self.resume()

    def boot_check(self) -> None:
        """启动时检查 preferences, 若 enabled 则自动启动。

        none 档无实时行情权限:即使 preferences 标记为 enabled,
        也不启动。这里只停本次运行并留醒目日志, **不写偏好文件** ——
        偏好只由用户在设置里主动开关 (enable/disable), boot_check 的自动
        降级一旦落盘就会复现「次日读到 False 静默不启动」的 09-16 事故。
        """
        from app.services import preferences
        if not self.is_realtime_allowed():
            # 带生效源: 便于判断「该切哪个源」, 而不是只看到 TickFlow 档位
            from app.data_providers.capabilities import capability_gate
            _, label = capability_gate("realtime")
            logger.warning(
                "实时行情本次未启动: 当前档位(%s)无实时行情权限; 偏好未被修改, 升级档位或切换数据源后会自动恢复",
                label,
            )
            return
        if preferences.get_realtime_quotes_enabled():
            self.start()
        else:
            logger.info("实时行情未启动: 偏好开关为关闭")

    def set_repo(self, repo) -> None:
        """注入 KlineRepository, 用于实时落盘。"""
        self._repo = repo
        self._live_history_cache = {}

    def set_app_state(self, app_state) -> None:
        """注入 FastAPI app.state, 用于获取 strategy_monitor 等单例。"""
        self._app_state = app_state

    def set_interval(self, interval: float) -> float:
        """运行时更新轮询间隔(立即生效)。"""
        clamped = self._clamp_interval(interval)
        self._interval = clamped
        from app.services import preferences
        preferences.set_realtime_quote_interval(clamped)
        logger.info("轮询间隔已更新为 %.1fs", clamped)
        return clamped

    def get_min_interval(self) -> float:
        """返回当前档位允许的最小间隔。"""
        return self._tier_min_interval()

    # ================================================================
    # SSE 订阅管理 — 每个 /stream 连接一个订阅者, 事件广播
    # ================================================================

    def subscribe(self) -> QuoteSubscriber:
        """注册一个 SSE 订阅者 (连接建立时调用)。"""
        sub = QuoteSubscriber()
        with self._lock:
            self._subscribers.add(sub)
        return sub

    def unsubscribe(self, sub: QuoteSubscriber) -> None:
        """注销订阅者 (连接断开时调用)。"""
        with self._lock:
            self._subscribers.discard(sub)

    def _snapshot_subscribers(self) -> list[QuoteSubscriber]:
        with self._lock:
            return list(self._subscribers)

    def stream_versions(self) -> dict:
        with self._lock:
            return {"quote": f"{self._stream_id}:{self._quote_revision}",
                    "strategy": f"{self._stream_id}:{self._strategy_revision}",
                    "subscribers": len(self._subscribers)}

    def _broadcast_quote_updated(self) -> None:
        # 实时行情刷新后清空总览聚合缓存, 使看板 (overview-market) 在 SSE 触发的
        # 重取中拿到最新指数/聚合值。与 _broadcast 同时进行, 与侧栏 /intraday/indices
        # (无缓存, 直读实时缓存) 行为对齐, 避免看板落后于侧栏。
        self._invalidate_overview_cache()
        with self._lock:
            self._quote_revision += 1
        for sub in self._snapshot_subscribers():
            sub.notify_quote()

    def notify_strategy_results_updated(self) -> None:
        """策略监控完成实时结果更新后调用，仅刷新策略页结果缓存。"""
        with self._lock:
            self._strategy_revision += 1
        for sub in self._snapshot_subscribers():
            sub.notify_strategy_results()

    def data_versions(self) -> dict[str, str]:
        with self._lock:
            return {kind: f"{self._stream_id}:{version}" for kind, version in self._data_revisions.items()}

    def notify_data_updated(self, kind: str) -> None:
        if kind not in {"daily", "minute"}:
            raise ValueError("unknown data kind")
        with self._lock:
            self._data_revisions[kind] += 1
        for sub in self._snapshot_subscribers():
            sub.notify_data(kind)

    def notify_daily_integrity_updated(self, assets: list[str], *, data_changed: bool) -> None:
        if data_changed:
            engine = getattr(self._app_state, "monitor_engine", None) if self._app_state else None
            affected = set(assets)
            if "index" in affected:
                affected.update({"stock", "etf"})
            if engine is not None:
                for asset in affected:
                    engine.invalidate_daily_asset(asset)
            from app.api.overview import invalidate_overview_cache
            from app.api.regime import invalidate_regime_cache

            invalidate_overview_cache()
            invalidate_regime_cache()
        for sub in self._snapshot_subscribers():
            sub.notify_daily_integrity(data_changed)

    def notify_depth_updated(self) -> None:
        """五档盘口修正完成后调用: 通知 SSE 推送 depth_updated, 触发连板梯队刷新。

        与行情/告警通道独立 — 只刷新连板梯队, 不连带刷新 watchlist 等。
        """
        for sub in self._snapshot_subscribers():
            sub.notify_depth()

    def _broadcast_alerts(self, alerts: list[dict]) -> None:
        for sub in self._snapshot_subscribers():
            sub.push_alerts(alerts)

    def push_alerts(self, alerts: list[dict]) -> None:
        self._broadcast_alerts(alerts)

    def clear_pending_alerts(self) -> None:
        for sub in self._snapshot_subscribers():
            sub.clear_alerts()

    def push_review_event(self, event_json: str) -> None:
        """广播一条复盘进度事件(JSON 字符串), 唤醒所有 SSE generator。

        事件格式与 recap_market_stream 的产出一致(meta/delta/error/done),
        前端 reviewStore 直接消费。背压在订阅者队列内做 (丢弃最旧)。
        """
        for sub in self._snapshot_subscribers():
            sub.push_review(event_json)

    # ================================================================
    # 档位感知间隔限制
    # ================================================================

    @staticmethod
    def _current_tier() -> str:
        """获取当前档位名(小写)。"""
        from app.tickflow.policy import tier_label
        return tier_label().split()[0].split("+")[0].strip().lower()

    @classmethod
    def realtime_mode(cls) -> str:
        """当前实时行情模式: none / full_market。

        TickFlow 免费档不再提供"自选前 5 只"降级实时(自定义源 fuyao 的全市场
        快照已全面覆盖且免费); TickFlow 免费档 = 无实时, 接入自定义实时源
        (如 fuyao)或升级 TickFlow 后恢复全市场模式。
        """
        from app.services import preferences
        if preferences.get_realtime_data_provider() != "tickflow":
            return "full_market"
        tier = cls._current_tier()
        if tier in ("none", "free"):
            return "none"
        return "full_market"

    @classmethod
    def is_realtime_allowed(cls) -> bool:
        """当前档位是否允许使用实时行情。"""
        return cls.realtime_mode() != "none"

    @classmethod
    def _tier_min_interval(cls) -> float:
        from app.services import preferences
        provider = preferences.get_realtime_data_provider()
        if provider in cls.PROVIDER_MIN_INTERVAL:
            return cls.PROVIDER_MIN_INTERVAL[provider]
        # 实时源路由到插件/自定义源时, TickFlow 档位限速不适用 (中立能力原则):
        # 下限放宽到通用 1s, 默认/已保存间隔不变
        from app.services import preferences
        if preferences.get_realtime_data_provider() != "tickflow":
            return cls.CUSTOM_PROVIDER_MIN_INTERVAL
        tier = cls._current_tier()
        return cls.TIER_MIN_INTERVAL.get(tier, cls.DEFAULT_INTERVAL)

    def _clamp_interval(self, interval: float) -> float:
        return max(self._tier_min_interval(), min(self.MAX_INTERVAL, interval))

    # ================================================================
    # 行情数据访问
    # ================================================================

    def get_enriched_today(self) -> tuple[pl.DataFrame, date | None]:
        """返回今天 enriched 数据 + 日期 (线程安全)。

        所有页面统一通过此方法获取实时行情 + 技术指标。
        """
        if not self._repo:
            return pl.DataFrame(), None
        return self._repo.get_enriched_latest()

    def get_quotes_compat(self) -> pl.DataFrame:
        """兼容接口: 返回行情 DataFrame (用于盘中策略等需要 last_price/prev_close 的场景)。

        从 _enriched_cache 取 today 的数据, 只选行情基础列, 补上 last_price 别名。
        不返回指标列, 避免 JOIN live_agg 时列名冲突。
        """
        df, _ = self.get_enriched_today()
        if df.is_empty():
            return df

        # 只取盘中策略需要的行情基础列
        keep = [c for c in [
            "symbol", "close", "open", "high", "low", "volume", "amount",
            "prev_close", "change_pct", "change_amount", "amplitude", "turnover_rate",
        ] if c in df.columns]
        df = df.select(keep)

        # enriched 的 close 等价于 last_price
        if "close" in df.columns and "last_price" not in df.columns:
            df = df.with_columns(pl.col("close").alias("last_price"))
        return df

    def get_index_quotes(self, symbols: list[str] | None = None) -> pl.DataFrame:
        """返回实时指数行情缓存。不会触发 TickFlow 请求。"""
        with self._lock:
            df = self._index_quotes_cache.clone() if self._index_quotes_cache is not None else pl.DataFrame()
        if df.is_empty():
            return df
        if symbols:
            return df.filter(pl.col("symbol").is_in(symbols))
        return df

    def subscribe_quotes(self, client_id: str, symbols: list[str]) -> None:
        """Register demand only; HTTP readers never start their own market fetch."""
        self._quote_demand.subscribe(client_id, symbols)

    def unsubscribe_quotes(self, client_id: str) -> None:
        self._quote_demand.unsubscribe(client_id)

    def _wanted_quotes(self) -> dict[str, set[str]]:
        result: dict[str, set[str]] = {"stock": set(), "etf": set(), "index": set()}
        if not self._repo or not getattr(self._repo, "store", None):
            return result
        wanted = self._quote_demand.symbols(self._repo.store.data_dir)
        indices = self._repo.get_index_symbol_set()
        etf = self._repo.get_etf_instruments()
        etfs = set(etf["symbol"].to_list()) if not etf.is_empty() and "symbol" in etf.columns else set()
        for symbol in wanted:
            asset = "etf" if symbol in etfs else "index" if symbol in indices else "stock"
            result[asset].add(symbol)
        return result

    def status(self) -> dict:
        """返回行情服务状态。"""
        age = (time.perf_counter() - self._fetch_time) * 1000 if self._fetch_time else -1
        mode = self.realtime_mode()
        phase = self._market_phase()
        final_key = self._final_sync_key(phase)
        final_done = bool(final_key and final_key in self._final_sync_done)
        final_failed = self._final_sync_failed.get(final_key) if final_key else None
        return {
            "enabled": self._enabled,
            "running": self._running,
            "paused": self._paused,
            "mode": mode,
            "realtime_allowed": mode != "none",
            "interval_s": self._interval,
            "symbol_count": self._symbol_count,
            "index_symbol_count": self._index_symbol_count,
            "etf_symbol_count": self._etf_symbol_count,
            "quote_age_ms": round(age, 0) if age >= 0 else None,
            # 交易时段 = 连续竞价; polling_window 另行返回,避免午休/收盘缓冲误显示为交易中。
            "is_trading_hours": self._is_continuous_trading(),
            "is_polling_window": self._should_poll_for_phase(phase),
            "market_phase": phase,
            "final_sync_done": final_done,
            "final_sync_failed": final_failed,
            "last_fetch_ms": round(self._fetched_at, 0) if self._fetched_at else None,
            "round_timing": dict(getattr(self, "_last_round_timing", {})),
            "fetch_stages_ms": dict(getattr(self, "_last_fetch_stages_ms", {})),
            "strategy_workers": (
                self._strategy_workers.status()
                if getattr(self, "_strategy_workers", None) is not None else []
            ),
        }

    def refresh(self) -> dict:
        """手动触发一次行情拉取。

        午休/收盘定版阶段同样走边界确认: 避免盘后手动刷新把竞价前的陈旧收盘价
        重新写回当日分区, 覆盖盘后管道按官方日线重建的结果。
        """
        phase = self._market_phase()
        is_final = phase in {"morning_final", "close_final"}
        self._fetch_quotes(
            final=is_final,
            final_boundary_ms=self._final_boundary_ms(phase) if is_final else None,
        )
        return self.status()

    def refresh_auction_confirmation(
        self,
        *,
        strategy_ids: list[str] | None = None,
        force: bool = False,
    ) -> dict:
        """按当前策略缓存计算竞价/开盘确认结果。"""
        if not self._repo or not getattr(self._repo, "store", None):
            return {"status": "skipped", "reason": "repo_unavailable"}

        data_dir = getattr(self._repo.store, "data_dir", None)
        if data_dir is None:
            return {"status": "skipped", "reason": "data_dir_unavailable"}

        try:
            from app.services import auction_confirmation, strategy_cache

            cached = strategy_cache.read_cache(data_dir)
            if not cached:
                return {"status": "skipped", "reason": "empty_strategy_cache"}

            confirmed = auction_confirmation.confirm_cached_strategy_results(
                data_dir,
                cached,
                as_of=None,
                trade_date=None,
                strategy_ids=strategy_ids,
            )
            return confirmed
        except Exception as e:  # noqa: BLE001
            logger.warning("竞价确认刷新失败: %s", e)
            return {"status": "error", "reason": str(e)}

    def _prime_quotes_once(self) -> None:
        """启动/启用时主动抓取一次最新行情, 避免盘后启动只回退到昨日缓存。"""
        if self._repo is not None and getattr(self._repo, "enriched_warming", False):
            logger.info("enriched 后台预热中, 延后启动行情抓取")
            return
        try:
            self._fetch_quotes()
        except Exception as e:
            logger.warning("启动预热行情失败: %s", e)

    @staticmethod
    def _invalidate_overview_cache() -> None:
        """行情刷新后清空看板聚合缓存, 避免继续返回旧指数。"""
        try:
            from app.api.overview import invalidate_overview_cache
            invalidate_overview_cache()
        except Exception as e:
            logger.debug("invalidate overview cache skipped: %s", e)

    # ================================================================
    # 后台轮询
    # ================================================================

    def _poll_loop(self) -> None:
        # 线程身份检查: stop() 清标志 → 释放锁 → join 前, 另一线程 start() 可能把
        # _running 置回 True, 老线程只看共享标志会永不退出 (join 超时 + 双轮询)。
        # _thread 指向新线程/None 时, 老循环在下一轮检查点自行退出。
        while self._running and self._enabled and self._thread is threading.current_thread():
            try:
                # 管道/数据修正运行期间临时暂停取数, 防止与管道写同一批 parquet 竞态。
                if self._paused:
                    time.sleep(0.5)
                    continue

                if self._repo is not None and getattr(self._repo, "enriched_warming", False):
                    time.sleep(0.5)
                    continue

                phase = self._market_phase()
                if self._should_fetch_for_phase(phase):
                    fetch_started = time.perf_counter()
                    is_final = phase in {"morning_final", "close_final"}
                    ok = self._fetch_quotes(
                        final=is_final,
                        final_boundary_ms=self._final_boundary_ms(phase),
                    )
                    fetch_elapsed = time.perf_counter() - fetch_started
                    sleep_s = self._next_sleep_s(fetch_elapsed)
                    if fetch_elapsed > self._interval:
                        logger.info(
                            "本轮 %.1fs 超过目标间隔 %.1fs, 立即进入下一轮",
                            fetch_elapsed,
                            self._interval,
                        )
                    if is_final:
                        key = self._final_sync_key(phase)
                        label = "午休" if phase == "morning_final" else "收盘"
                        if key and ok and self._last_final_confirmed:
                            self._final_sync_done.add(key)
                            self._final_sync_failed.pop(key, None)
                            logger.info("%s 最终行情同步完成 (快照时间戳已达边界), 进入休盘态", label)
                        elif key and self._past_final_deadline(phase):
                            self._final_sync_done.add(key)
                            self._final_sync_failed[key] = (
                                "fetch_failed" if not ok else "unconfirmed_snapshot"
                            )
                            logger.warning(
                                "%s 定版窗口结束仍未取得边界后快照 (%s), 停止轮询; "
                                "当日分区由盘后管道按官方日线值级校正",
                                label, "拉取失败" if not ok else "快照未确认",
                            )
                        elif key:
                            self._final_sync_failed[key] = (
                                "fetch_failed" if not ok else "unconfirmed_snapshot"
                            )
                            if not ok:
                                logger.warning("%s 最终行情同步失败, 将继续重试", label)
                else:
                    # 休盘/已定版: 降频空转, 避免整夜每 6s 醒一次空转线程。
                    sleep_s = max(self._interval, 30.0)
                    logger.debug("非轮询阶段(%s), 跳过行情轮询", phase)
            except Exception as e:  # noqa: BLE001
                logger.warning("行情轮询异常: %s", e)

            waited = 0.0
            while self._running and self._enabled and not self._paused and waited < sleep_s:
                time.sleep(0.5)
                waited += 0.5

    def _next_sleep_s(self, work_s: float) -> float:
        """本轮结束到下一轮开始前应等待的秒数。

        间隔是「周期」而不是「空闲时长」: 本轮工作耗时从间隔里扣除, 否则实际
        周期会变成 工作 + 间隔。工作已超过间隔时立即开下一轮 —— 慢数据源本身
        就是节流器, 再乘一个系数只会把 3s 的周期放大到一分钟, 与用户设置无关。
        """
        return max(0.0, self._interval - work_s)

    def _cleanup_day_scoped_state(self) -> None:
        """按日清理 final 同步状态 (键为 (date, phase), 严格无界累积)。

        旧日期键不再被 _final_sync_key 命中, 新交易日首次拉取时清掉;
        放在 _fetch_quotes 入口而非 _update_volume_delta, 避免依赖最小实例
        (测试用 __new__ 构造) 不具备的属性。
        """
        today = cn_today()
        if self._final_sync_done and any(k[0] != today for k in self._final_sync_done):
            self._final_sync_done = {k for k in self._final_sync_done if k[0] == today}
        if self._final_sync_failed and any(k[0] != today for k in self._final_sync_failed):
            self._final_sync_failed = {k: v for k, v in self._final_sync_failed.items() if k[0] == today}

    def _fetch_quotes(self, *, final: bool = False, final_boundary_ms: int | None = None) -> bool:
        """拉取行情。加锁串行化 (后台轮询 vs 手动 refresh)。返回本轮是否成功更新。

        final_boundary_ms: final 定版的边界时间戳 (ms)。传入时快照时间戳未达边界
        的本轮不落盘 (见 _process_full_market_records)。
        """
        self._cleanup_day_scoped_state()
        fetch_started = time.perf_counter()
        with self._fetch_lock:
            if self._paused:
                return False
            from app.services import preferences

            demand = tuple((a, tuple(sorted(s))) for a, s in self._wanted_quotes().items())
            key = (final, final_boundary_ms, preferences.data_source_stamp(), demand)
            completed = getattr(self, "_last_quote_completed", 0.)
            if (getattr(self, "_last_quote_key", None) == key
                    and time.perf_counter() - completed < min(2., self._interval)):
                return self._last_quote_outcome
            before = self._fetched_at
            if final:
                logger.info("最终行情同步开始")
            snapshot = None
            watchlist_eval = 0.0
            if self.realtime_mode() == "watchlist":
                # 自选模式同样向异步监控调度器投递, 不让策略占用取数锁。
                watchlist_eval = self._fetch_watchlist_quotes()
            else:
                snapshot = self._fetch_full_market_quotes(final_boundary_ms=final_boundary_ms)
            updated = self._fetched_at > before
            self._last_quote_key = key
            self._last_quote_outcome = updated
            self._last_quote_completed = time.perf_counter()
        fetch_elapsed = time.perf_counter() - fetch_started
        # 监控评估移出取数锁执行: 评估输入是本轮快照 (daily_df/quote_extra),
        # 离锁执行结果不变; 时序不变式 (enriched 替换后才评估) 仍由调用顺序保证。
        if snapshot is not None:
            eval_elapsed, eval_async = self._dispatch_monitors(*snapshot)
        else:
            # 自选模式在取数锁内就完成评估了, 这段耗时已计入 fetch_elapsed,
            # 这里摘出来单独呈现, 否则会被误读成"取数很慢"。
            eval_elapsed = watchlist_eval
            fetch_elapsed -= watchlist_eval
            eval_async = self._monitor_worker_alive()
        self._log_round_timing(fetch_elapsed, eval_elapsed, eval_async=eval_async)
        return updated

    # ── 监控评估异步化 ────────────────────────────────────────────
    #
    # 串行链路下"行情轮周期 = 取数 + 评估": 盘中实测取数 12~24s、评估 11~40s,
    # 推送时价格已是 10~40 秒前。改成两个线程后周期 = max(取数, 评估), 且
    # 评估永远对着最新快照, 推送延迟收敛到"取数周期"。

    def _monitor_worker_alive(self) -> bool:
        thread = getattr(self, "_monitor_thread", None)
        return thread is not None and thread.is_alive()

    def _dispatch_monitors(
        self, daily_df: pl.DataFrame, quote_extra: pl.DataFrame | None,
    ) -> tuple[float, bool]:
        """投递一次监控评估。返回 (本轮评估耗时, 是否异步)。

        worker 未启动时退回同步调用 —— 未调用 start()/enable() 的场景(单测、
        轻量替身)保持原有的同步语义。
        """
        # boot_check 早于 app.state.monitor_engine 装配, 普通监控线程可能已启动。
        # 引擎稍后就绪时补建策略调度器, 不依赖普通监控线程重新启动。
        if getattr(self, "_running", False):
            # 自动补建与 start/stop 使用同一生命周期锁, 防止手动刷新并发双建。
            with self._lifecycle_lock:
                engine = getattr(self._app_state, "monitor_engine", None) if self._app_state else None
                needs_strategy_workers = getattr(self, "_strategy_workers", None) is None and engine is not None
                if self._running and (not self._monitor_worker_alive() or needs_strategy_workers):
                    self._start_monitor_worker()
        self._submit_strategy_monitors()
        if not self._monitor_worker_alive():
            started = time.perf_counter()
            with self._evaluate_lock:
                self._evaluate_monitors(daily_df, quote_extra)
            return time.perf_counter() - started, False
        # 单槽合并: 已有待评估信号时再 set 无副作用, 不会积压多轮。
        self._monitor_wake.set()
        return 0.0, True

    def _monitor_loop(self, stop: threading.Event, wake: threading.Event) -> None:
        # 捕获本次生命周期的事件, 超时退出的旧线程不能使用下一次启动的事件。
        while not stop.is_set():
            if not wake.wait(timeout=0.5):
                continue
            wake.clear()
            if stop.is_set():
                return
            started = time.perf_counter()
            try:
                with self._evaluate_lock:
                    self._evaluate_monitors(pl.DataFrame(), None)
            except Exception:  # noqa: BLE001 — 评估异常不得终止线程
                logger.exception("监控评估线程异常")
            else:
                logger.info("监控线程评估 %.1fs", time.perf_counter() - started)

    def _start_monitor_worker(self) -> None:
        from app.services.strategy_monitor_workers import StrategyMonitorWorkers

        engine = getattr(self._app_state, "monitor_engine", None) if self._app_state else None
        if getattr(self, "_strategy_workers", None) is None and engine is not None:
            self._strategy_workers = StrategyMonitorWorkers(engine, self._on_strategy_monitor_events)
        if getattr(self, "_strategy_workers", None) is not None:
            self._strategy_workers.start()
        if self._monitor_worker_alive():
            self._monitor_stop.clear()
            return
        self._monitor_stop = threading.Event()
        self._monitor_wake = threading.Event()
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop, args=(self._monitor_stop, self._monitor_wake),
            name="monitor-eval", daemon=True,
        )
        self._monitor_thread.start()
        logger.info("监控评估线程已启动 (异步, 单槽 latest-wins)")

    def _stop_monitor_worker(self) -> None:
        workers = getattr(self, "_strategy_workers", None)
        if workers is not None:
            workers.stop()
        thread = getattr(self, "_monitor_thread", None)
        if thread is None:
            return
        self._monitor_stop.set()
        self._monitor_wake.set()
        thread.join(timeout=5)
        # 慢轮仍在退出时保留引用, 防止再次启用产生第二个普通监控线程。
        if not thread.is_alive():
            self._monitor_thread = None

    def _submit_strategy_monitors(self) -> None:
        """从已发布的当日快照唤醒各策略, 不等普通监控中的慢 IO。"""
        workers = getattr(self, "_strategy_workers", None)
        if workers is None or not (self._is_continuous_trading() or self._is_auction_strategy_window()):
            return
        engine = getattr(self._app_state, "monitor_engine", None)
        if engine is None:
            return
        try:
            name_map = _monitor_name_map(self._repo)
            if name_map:
                engine.set_name_map(name_map)
            frame, day = self.get_enriched_today()
            if day == cn_today() and not frame.is_empty():
                workers.submit(frame, asset_type="stock")
            if engine.has_asset_rules("etf") and self._repo is not None:
                frame, day = self._repo.get_enriched_latest_asset("etf", refresh=False)
                if day == cn_today() and not frame.is_empty():
                    workers.submit(frame, asset_type="etf")
        except Exception:
            logger.exception("独立策略监控提交失败")

    @staticmethod
    def _enriched_data_age_s(df: pl.DataFrame) -> float | None:
        """行情快照相对当前时间的数据龄(秒)。

        口径: enriched 里 quote_ts(行情时间戳 ms)的最大值 → 现在。这是"推送用的
        价格距现在多久"的唯一可验证指标; quote_ts 缺失/为空时返回 None。
        """
        if df is None or df.is_empty() or "quote_ts" not in df.columns:
            return None
        try:
            newest = df.select(pl.col("quote_ts").max().cast(pl.Float64)).item()
        except Exception:  # noqa: BLE001
            return None
        if newest is None:
            return None
        now_ms = float(int(time.time() * 1000))
        return max(0.0, (now_ms - float(newest)) / 1000.0)

    def _log_round_timing(
        self, fetch_elapsed: float, eval_elapsed: float, *, eval_async: bool = False,
    ) -> None:
        """打印本轮分段耗时。

        后台运行时监控独立推进, 取数耗时不包含策略执行时间。
        """
        now = time.perf_counter()
        last = getattr(self, "_last_round_perf", 0.0)
        period = f", 距上轮 {now - last:.1f}s" if last else ""
        self._last_round_perf = now
        total = fetch_elapsed + eval_elapsed
        self._last_round_timing = {
            "fetch_ms": round(fetch_elapsed * 1000, 1),
            "monitor_ms": round(eval_elapsed * 1000, 1),
            "monitor_async": eval_async,
        }
        if eval_async:
            logger.info("行情轮 %.1fs (取数 %.1fs / 监控 异步)%s", total, fetch_elapsed, period)
            return
        if eval_elapsed < 0.001:
            logger.info("行情轮 %.1fs (取数 %.1fs / 监控 跳过)%s", total, fetch_elapsed, period)
            return
        logger.info(
            "行情轮 %.1fs (取数 %.1fs / 监控 %.1fs)%s",
            total, fetch_elapsed, eval_elapsed, period,
        )

    def _fetch_full_market_quotes(
        self, final_boundary_ms: int | None = None
    ) -> tuple[pl.DataFrame, pl.DataFrame | None] | None:
        """拉取全市场行情 → 写 daily + 计算 enriched + 更新缓存。

        返回 (daily_df, quote_extra) 快照供调用方在锁外评估监控; 空/失败轮返回 None。
        """
        from app.services import preferences

        source_stamp = preferences.data_source_stamp()
        provider_name = preferences.get_realtime_data_provider()
        configured = str(preferences.load().get("realtime_data_provider") or "").strip().lower()
        if configured and configured != "tickflow" and provider_name == "tickflow":
            provider_name = configured
        demand = self._wanted_quotes()
        if provider_name != "tickflow":
            from app.data_providers import custom as custom_sources
            if custom_sources.provider_has_dataset(provider_name, "realtime"):
                try:
                    t0 = time.perf_counter()
                    now_ts = time.perf_counter()
                    provider = custom_sources.get_provider(provider_name)
                    records = list(provider.get_realtime() or [])
                    partial_assets = set()
                    fetch_symbols = getattr(provider, "get_realtime_symbols", None)
                    if callable(fetch_symbols):
                        received = {r.get("symbol") for r in records}
                        for asset in ("stock", "etf"):
                            missing = sorted(demand[asset] - received)
                            if missing:
                                try:
                                    supplement = fetch_symbols(missing, asset_type=asset)
                                    if supplement:
                                        records = records + supplement
                                        partial_assets.add(asset)
                                except Exception as exc:  # noqa: BLE001 -- no cross-source fallback
                                    logger.warning("自定义源订阅行情补拉失败，保留已有数据: %s", exc)
                    else:
                        # 只提供 get_realtime(symbols=...) 的源: 仍按订阅标的定向补拉。
                        supplement_symbols = self._custom_realtime_supplement_symbols()
                        if supplement_symbols and self._provider_accepts_realtime_symbols(provider):
                            records = records + list(provider.get_realtime(symbols=supplement_symbols) or [])
                    # 指数补充: A 股快照通常不含指数。插件可选实现
                    # get_realtime_indices(symbols) 用独立端点补拉 (如 fuyao 指数快照);
                    # 未实现的源指数缓存为空, 由日K兜底接管。
                    replace_index_cache = True
                    fetch_indices = getattr(provider, "get_realtime_indices", None)
                    if callable(fetch_indices):
                        # 偏离值基准指数 (科创50/创业板综指等) 一并拉取, 供盘中
                        # attach_deviation_columns_today 实时外推; 展示层仍按核心
                        # 四只过滤, 多拉的指数不进侧栏。
                        from app.indicators.pipeline import BENCHMARK_INDEX_SYMBOLS
                        wanted = sorted(
                            set(CORE_INDEX_SYMBOLS)
                            | BENCHMARK_INDEX_SYMBOLS
                            | self._collect_monitor_index_symbols()
                            | demand["index"]
                        )
                        try:
                            fetched_indices = fetch_indices(wanted)
                            if fetched_indices is None:
                                replace_index_cache = False
                            else:
                                records = records + fetched_indices
                        except Exception as e:  # noqa: BLE001
                            logger.warning("自定义源指数行情拉取失败: %s", e)
                            replace_index_cache = False
                    records = self._dedupe_quote_records(records)
                except Exception as e:  # noqa: BLE001
                    logger.warning("自定义实时行情拉取失败: %s", e)
                    return
                if preferences.data_source_stamp() != source_stamp:
                    logger.info("行情数据源配置已变化，跳过旧轮次发布")
                    return None
                return self._process_full_market_records(
                    records,
                    t0=t0,
                    now_ts=now_ts,
                    replace_index_cache=replace_index_cache,
                    final_boundary_ms=final_boundary_ms,
                    **({"partial_assets": partial_assets} if partial_assets else {}),
                )
            logger.warning("所选实时数据源不可用或未声明 realtime，保留已有行情")
            return None

        from app.tickflow.client import get_paid_realtime_client

        tf = get_paid_realtime_client()
        if tf is None:
            logger.warning("实时行情拉取失败:未配置付费服务器 API Key")
            return
        t0 = time.perf_counter()
        now_ts = time.perf_counter()
        replace_index_cache = True

        try:
            from app.services import preferences
            all_index_symbols = set(self._repo.get_index_symbol_set()) if self._repo else set()
            core_index_symbols = set(DEFAULT_CORE_INDEX_SYMBOLS)
            all_index_symbols.update(core_index_symbols)
            # 指数监控规则标的并入显式拉取 (quotes.get 按码覆盖)
            monitor_index_symbols = self._collect_monitor_index_symbols()
            all_index_symbols.update(monitor_index_symbols)
            all_etf_symbols = set()
            if self._repo:
                etf_inst = self._repo.get_etf_instruments()
                if not etf_inst.is_empty() and "symbol" in etf_inst.columns:
                    all_etf_symbols = set(etf_inst["symbol"].cast(pl.Utf8).to_list())

            universes: list[str] = []
            if preferences.get_realtime_pull_stock():
                universes.append("CN_Equity_A")
            if preferences.get_realtime_pull_etf() and all_etf_symbols:
                universes.append("CN_ETF")

            resp = []
            if universes:
                _u0 = time.perf_counter()
                logger.info("拉取全市场行情 (universes=%s, SDK超时=30s×重试3)", universes)
                try:
                    resp.extend(tf.quotes.get_by_universes(universes=universes) or [])
                except Exception as exc:  # noqa: BLE001 -- preserve targeted demand on universe failure
                    logger.warning("全市场行情获取失败，本轮尝试已订阅标的: %s", exc)
                logger.info("全市场行情拉取完成: %d 条 (%.2fs)", len(resp), time.perf_counter() - _u0)
            # Demand supplements the existing universes; a watchlist/detail must not
            # require enabling a full-market ETF pull, nor issue duplicate stock pulls.
            from app.indicators.pipeline import BENCHMARK_INDEX_SYMBOLS
            base_indices = core_index_symbols | BENCHMARK_INDEX_SYMBOLS | monitor_index_symbols
            _core_syms = sorted(base_indices | demand["index"])
            partial_assets = set()
            received = {q.get("symbol") for q in resp}
            for asset in ("stock", "etf"):
                missing = demand[asset] - received
                _core_syms.extend(sorted(missing))
                if missing:
                    partial_assets.add(asset)
            _core_syms = sorted(set(_core_syms))
            if _core_syms:
                from app.data_providers.capability_set import Cap, CapabilitySet
                from app.data_providers.rate_limits import (
                    chunked,
                    resolve_limit,
                    sleep_between_batches,
                )

                capset = getattr(self._app_state, "capabilities", None) if self._app_state else None
                limit = resolve_limit(capset or CapabilitySet(), Cap.QUOTE_BATCH, default_batch=200)
                _i0 = time.perf_counter()
                failed = False
                batches = chunked(_core_syms, limit.batch)
                for i, batch in enumerate(batches):
                    sleep_between_batches(i, limit.rpm)
                    try:
                        resp.extend(tf.quotes.get(symbols=batch) or [])
                    except Exception as exc:  # noqa: BLE001 -- isolate supplementary failures
                        logger.warning("订阅行情批次拉取失败，保留已有数据: %s", exc)
                        failed = True
                if failed:
                    received = {q.get("symbol") for q in resp}
                    missing_core = sorted(base_indices - received)
                    replace_index_cache = bool(base_indices & received)
                    for i, batch in enumerate(chunked(missing_core, limit.batch), len(batches)):
                        sleep_between_batches(i, limit.rpm)
                        try:
                            resp.extend(tf.quotes.get(symbols=batch) or [])
                            replace_index_cache = True
                        except Exception as core_exc:  # noqa: BLE001
                            logger.warning("核心指数行情拉取失败，保留上一轮数据: %s", core_exc)
                logger.info("指数及订阅行情拉取完成: %d 只 (%.2fs)", len(_core_syms), time.perf_counter() - _i0)
        except Exception as e:  # noqa: BLE001
            logger.warning("行情拉取失败 (%.2fs): %s", time.perf_counter() - t0, e)
            return

        if not resp:
            logger.warning("行情数据为空")
            return

        # ---- 解析 API 响应 (临时变量, 用完丢弃) ----
        records = []
        for q in resp:
            ext = q.get("ext") or {}
            last_price = q.get("last_price")
            prev_close = q.get("prev_close")
            change_amount = ext.get("change_amount")
            change_pct = ext.get("change_pct")
            if change_amount is None and last_price is not None and prev_close is not None:
                change_amount = float(last_price) - float(prev_close)
            if change_pct is None and change_amount is not None and prev_close not in (None, 0):
                # 与 API ext.change_pct 同为小数制 (0.0366 = 3.66%),
                # enriched 全项目约定小数 (见 pipeline.py), 此处不可乘 100
                change_pct = float(change_amount) / float(prev_close)
            records.append({
                "symbol": q.get("symbol"),
                "name": q.get("name") or ext.get("name"),
                "last_price": last_price,
                "prev_close": prev_close,
                "open": q.get("open"),
                "high": q.get("high"),
                "low": q.get("low"),
                "volume": q.get("volume"),
                "amount": q.get("amount"),
                "change_pct": change_pct,
                "change_amount": change_amount,
                "amplitude": ext.get("amplitude"),
                "turnover_rate": ext.get("turnover_rate"),
                "timestamp": q.get("timestamp"),
                "session": q.get("session"),
                # 保留 TDX 竞价参考行的类型和字段。若这里丢失
                # price_type，quote_tick_store 会把参考价误记成 trade，
                # 既污染竞价结果，也会被分钟累计量差分误纳入。
                "price_type": q.get("price_type"),
                "market_phase": q.get("market_phase"),
                "auction_price": q.get("auction_price"),
                "auction_matched_volume": q.get("auction_matched_volume"),
                "auction_unmatched_side": q.get("auction_unmatched_side"),
                "auction_unmatched_volume": q.get("auction_unmatched_volume"),
                "auction_change_pct": q.get("auction_change_pct"),
                "auction_unmatched_ratio": q.get("auction_unmatched_ratio"),
                "auction_pressure_score": q.get("auction_pressure_score"),
            })

        if preferences.data_source_stamp() != source_stamp:
            logger.info("行情数据源配置已变化，跳过旧轮次发布")
            return None
        return self._process_full_market_records(
            records, t0=t0, now_ts=now_ts, final_boundary_ms=final_boundary_ms,
            **({"partial_assets": partial_assets} if partial_assets else {}),
            **({"replace_index_cache": False} if not replace_index_cache else {}),
        )

    def _process_full_market_records(
        self,
        records: list[dict],
        *,
        t0: float,
        now_ts: float,
        replace_index_cache: bool = True,
        final_boundary_ms: int | None = None,
        partial_assets: set[str] | None = None,
    ) -> tuple[pl.DataFrame, pl.DataFrame | None] | None:
        """把全市场 records 写盘并增量计算 enriched。

        final_boundary_ms (final 定版边界) 传入时, 快照最大时间戳未达边界的本轮
        只更新展示缓存, 不写 daily/enriched、不评估监控 —— 防止收盘后数据源仍
        返回竞价前旧价时把陈旧收盘价固化到当日分区。
        """
        all_index_symbols = set(self._repo.get_index_symbol_set()) if self._repo else set()
        core_index_symbols = set(DEFAULT_CORE_INDEX_SYMBOLS)
        all_index_symbols.update(core_index_symbols)
        from app.indicators.pipeline import BENCHMARK_INDEX_SYMBOLS

        all_index_symbols.update(BENCHMARK_INDEX_SYMBOLS)
        all_index_symbols.update(self._collect_monitor_index_symbols())
        all_etf_symbols = set()
        if self._repo:
            etf_inst = self._repo.get_etf_instruments()
            if not etf_inst.is_empty() and "symbol" in etf_inst.columns:
                all_etf_symbols = set(etf_inst["symbol"].cast(pl.Utf8).to_list())

        if not records:
            logger.warning("行情数据为空")
            return

        # ---- final 定版确认: 快照最大时间戳达到边界 (含容差) 才允许落盘 ----
        confirmed_final: bool | None = None
        if final_boundary_ms is not None:
            ts_vals = [t for t in (r.get("timestamp") for r in records) if t]
            max_ts = max(ts_vals) if ts_vals else None
            confirmed_final = bool(
                max_ts is not None and max_ts >= final_boundary_ms - _FINAL_CONFIRM_SLACK_MS
            )
            self._last_final_confirmed = confirmed_final

        index_records = [r for r in records if r.get("symbol") in all_index_symbols]
        etf_records = [r for r in records if r.get("symbol") in all_etf_symbols]
        stock_records = [
            r for r in records
            if r.get("symbol") not in all_index_symbols and r.get("symbol") not in all_etf_symbols
        ]

        fetch_ms = (time.perf_counter() - t0) * 1000
        stages = {"network_ms": round(fetch_ms, 1)}
        stage_started = time.perf_counter()
        fetched_at = time.time() * 1000

        # ---- 更新元信息 ----
        with self._lock:
            self._fetch_time = now_ts
            self._fetch_ms = fetch_ms
            self._fetched_at = fetched_at
            self._symbol_count = len(stock_records)
            self._etf_symbol_count = len(etf_records)
            if replace_index_cache:
                self._index_symbol_count = len(index_records)
                self._index_quotes_cache = self._build_index_quotes(index_records)
            else:
                logger.info("指数本轮获取失败,沿用上轮缓存: %d 只", self._index_symbol_count)

        _persist_last_fetch(fetched_at)
        logger.info("行情刷新: %d 只股票, %d 只ETF, %d 只指数, 耗时 %.0fms", len(stock_records), len(etf_records), len(index_records), fetch_ms)

        # MySQL 最新快照 + 关注标的 quote_ticks 先写; 之后不再需要完整 records 列表。
        self._append_quote_ticks_if_tdxapi(records)
        stages["snapshot_ms"] = round((time.perf_counter() - stage_started) * 1000, 1)
        stage_started = time.perf_counter()

        if confirmed_final is False:
            # 边界前的陈旧快照: 展示缓存已更新, 落盘与监控评估留待边界后快照。
            # 轮询线程会在定版窗口内持续重试, 窗口结束由 _poll_loop 放弃并告警。
            logger.info(
                "final 快照未达定版边界 (max quote_ts=%s, 边界=%s), 本轮跳过落盘",
                max_ts, final_boundary_ms,
            )
            self._broadcast_quote_updated()
            return
        # 轮询放量状态更新 (volume_delta 规则的差值来源)
        self._update_volume_delta(stock_records, fetched_at)
        del records

        # ---- 写 kline_daily (不复权原始价格, 只有 OHLCV) ----
        # 周末快照是上一交易日的复制品, 落盘会产生日期错误的假日K, 先拦掉。
        flush_daily_today = is_trading_weekday()
        daily_df = self._build_daily(stock_records)
        if not daily_df.is_empty() and self._repo and flush_daily_today:
            try:
                if partial_assets and "stock" in partial_assets:
                    self._repo.merge_live_daily_asset("stock", daily_df)
                else:
                    self._repo.flush_live_daily(daily_df)
            except Exception as e:  # noqa: BLE001
                logger.warning("日K写盘失败: %s", e)

        etf_daily_df = self._build_daily(etf_records)
        if not etf_daily_df.is_empty() and self._repo and flush_daily_today:
            try:
                if partial_assets and "etf" in partial_assets:
                    self._repo.merge_live_daily_asset("etf", etf_daily_df)
                else:
                    self._repo.flush_live_daily_asset("etf", etf_daily_df)
            except Exception as e:  # noqa: BLE001
                logger.warning("ETF 日K写盘失败: %s", e)

        # ---- 写 kline_index_daily (指数当日点位) ----
        # 指数点位此前只更新内存缓存, 从不落盘; 服务重启后休盘态不再拉取,
        # 看板回退到 kline_index_daily 最新分区 → 显示昨日点位 (如上证 3864 变 3796)。
        # 这里补落当日指数日K, 让盘中/盘后重启都能读到今日点位。
        index_daily_df = self._build_daily(index_records)

        # ---- 构建 API 直接值的补充表 (不写 daily, 只用于 enriched 计算) ----
        quote_extra = self._build_quote_extra(stock_records)
        etf_quote_extra = self._build_quote_extra(etf_records)
        stages["daily_ms"] = round((time.perf_counter() - stage_started) * 1000, 1)
        stage_started = time.perf_counter()
        # dict 列表已转成 Polars, 尽早释放, 降低与 enriched 计算重叠的峰值。
        # ---- 增量计算 enriched + 写盘 + 更新缓存 ----
        if not daily_df.is_empty() and self._repo and flush_daily_today:
            self._flush_live_enriched(daily_df, quote_extra, asset_type="stock",
                                      merge=bool(partial_assets and "stock" in partial_assets))
        stages["stock_enriched_ms"] = round((time.perf_counter() - stage_started) * 1000, 1)
        stage_started = time.perf_counter()
        if not etf_daily_df.is_empty() and self._repo and flush_daily_today:
            self._flush_live_enriched(etf_daily_df, etf_quote_extra, asset_type="etf",
                                      merge=bool(partial_assets and "etf" in partial_assets))
        stages["etf_enriched_ms"] = round((time.perf_counter() - stage_started) * 1000, 1)
        stage_started = time.perf_counter()
        # ---- 指数: 核心四只每轮已显式拉取, 与股票/ETF 同口径 merge 写盘 ----
        # 不能再门控 has_asset_rules("index"): 默认配置无指数监控规则, 否则
        # 盘中 kline_index_enriched 停在上一交易日, 读侧守卫直接跳过不注入。
        # 指数为按码显式拉取 (部分标的) → merge 不截断分区。
        if self._repo and flush_daily_today and not index_daily_df.is_empty():
            try:
                self._repo.merge_live_daily_asset("index", index_daily_df)
            except Exception as e:  # noqa: BLE001
                logger.warning("指数日K写盘失败: %s", e)
            self._flush_live_enriched(index_daily_df, self._build_quote_extra(index_records), asset_type="index", merge=True)
        stages["index_enriched_ms"] = round((time.perf_counter() - stage_started) * 1000, 1)
        self._last_fetch_stages_ms = stages
        logger.info("行情取数分段(ms): %s", " ".join(f"{name}={ms:.0f}" for name, ms in stages.items()))

        # ---- 通知 SSE ----
        self._broadcast_quote_updated()

        # ---- 策略监控 + 告警评估 ----
        # 由调用方 (_fetch_quotes) 持 _evaluate_lock 在取数锁外执行;
        # 返回本轮快照 (daily_df, quote_extra) 作为评估输入
        return daily_df, quote_extra

    def _fetch_watchlist_quotes(self) -> float:
        """Free 档自选股实时: 按 capability batch 上限分批拉取。

        返回监控评估耗时(秒), 供调用方把「取数」和「评估」分开计时。
        """
        from app.data_providers.capability_set import Cap
        from app.data_providers.rate_limits import chunked, resolve_limit, sleep_between_batches
        from app.services import preferences
        from app.tickflow.client import get_paid_realtime_client
        from app.tickflow.policy import detect_capabilities

        symbols = preferences.get_realtime_watchlist_symbols()
        # 指数监控规则标的并入轮询 (与股票共享 batch 额度)
        engine = getattr(self._app_state, "monitor_engine", None) if self._app_state else None
        if engine:
            for _r in list(engine.rules.values()):
                if _r.get("enabled", True) and _r.get("asset_type") == "index" and _r.get("scope") == "symbols":
                    for _s in _r.get("symbols", []):
                        if _s and _s not in symbols:
                            symbols.append(_s)
        if not symbols:
            logger.info("自选实时未配置标的, 跳过行情拉取")
            return

        tf = get_paid_realtime_client()
        if tf is None:
            logger.warning("自选实时拉取失败:未配置付费服务器 API Key")
            return

        # 按 capability batch 上限分批: 股票+指数共享额度, 超过上限会导致整轮失败
        capset = detect_capabilities()
        lim = resolve_limit(capset, Cap.QUOTE_BY_SYMBOL, default_batch=5)
        batches = chunked(symbols, lim.batch)

        t0 = time.perf_counter()
        now_ts = time.perf_counter()
        resp = []
        for i, batch in enumerate(batches):
            sleep_between_batches(i, lim.rpm)
            try:
                resp.extend(tf.quotes.get(symbols=batch) or [])
            except Exception as e:  # noqa: BLE001
                logger.warning("自选实时批次 %d/%d 拉取失败: %s", i + 1, len(batches), e)

        if not resp:
            logger.warning("自选实时行情数据为空")
            return

        records = []
        for q in resp:
            ext = q.get("ext") or {}
            last_price = q.get("last_price")
            prev_close = q.get("prev_close")
            change_amount = ext.get("change_amount")
            change_pct = ext.get("change_pct")
            if change_amount is None and last_price is not None and prev_close is not None:
                change_amount = float(last_price) - float(prev_close)
            if change_pct is None and change_amount is not None and prev_close not in (None, 0):
                # 小数制, 与 ext.change_pct / enriched 口径一致 (不乘 100)
                change_pct = float(change_amount) / float(prev_close)
            records.append({
                "symbol": q.get("symbol"),
                "name": q.get("name") or ext.get("name"),
                "last_price": last_price,
                "prev_close": prev_close,
                "open": q.get("open"),
                "high": q.get("high"),
                "low": q.get("low"),
                "volume": q.get("volume"),
                "amount": q.get("amount"),
                "change_pct": change_pct,
                "change_amount": change_amount,
                "amplitude": ext.get("amplitude"),
                "turnover_rate": ext.get("turnover_rate"),
                "timestamp": q.get("timestamp"),
                "session": q.get("session"),
                "price_type": q.get("price_type"),
                "market_phase": q.get("market_phase"),
                "auction_price": q.get("auction_price"),
                "auction_matched_volume": q.get("auction_matched_volume"),
                "auction_unmatched_side": q.get("auction_unmatched_side"),
                "auction_unmatched_volume": q.get("auction_unmatched_volume"),
                "auction_change_pct": q.get("auction_change_pct"),
                "auction_unmatched_ratio": q.get("auction_unmatched_ratio"),
                "auction_pressure_score": q.get("auction_pressure_score"),
            })

        index_set = self._repo.get_index_symbol_set() if self._repo else set()
        etf_set = self._repo.get_etf_symbol_set() if self._repo else set()
        index_records, etf_records, stock_records = self._split_records_by_asset(records, index_set, etf_set)

        fetch_ms = (time.perf_counter() - t0) * 1000
        fetched_at = time.time() * 1000
        with self._lock:
            self._fetch_time = now_ts
            self._fetch_ms = fetch_ms
            self._fetched_at = fetched_at
            self._symbol_count = len(stock_records)
            self._index_symbol_count = len(index_records)
            self._etf_symbol_count = len(etf_records)
            self._index_quotes_cache = self._build_index_quotes(index_records) if index_records else None

        _persist_last_fetch(fetched_at)
        logger.info("自选实时刷新: %d 只股票, %d 只ETF, %d 只指数, 耗时 %.0fms",
                    len(stock_records), len(etf_records), len(index_records), fetch_ms)

        # 周末快照是上一交易日的复制品, 落盘会产生日期错误的假日K, 先拦掉
        # (与 _process_full_market_records 的守卫一致)。
        flush_daily_today = is_trading_weekday()
        daily_df = self._build_daily(stock_records)
        quote_extra = self._build_quote_extra(stock_records)
        if not daily_df.is_empty() and self._repo and flush_daily_today:
            try:
                self._repo.merge_live_daily_asset("stock", daily_df)
            except Exception as e:
                logger.warning("自选实时日K写盘失败: %s", e)
            self._flush_live_enriched(daily_df, quote_extra, asset_type="stock", merge=True)

        # ETF/指数进自选前5时按各自资产落盘, 不污染股票表
        etf_daily_df = self._build_daily(etf_records)
        if not etf_daily_df.is_empty() and self._repo and flush_daily_today:
            try:
                self._repo.merge_live_daily_asset("etf", etf_daily_df)
            except Exception as e:  # noqa: BLE001
                logger.warning("自选实时 ETF 日K写盘失败: %s", e)
            self._flush_live_enriched(etf_daily_df, self._build_quote_extra(etf_records), asset_type="etf", merge=True)
        index_daily_df = self._build_daily(index_records)
        if not index_daily_df.is_empty() and self._repo and flush_daily_today:
            try:
                self._repo.merge_live_daily_asset("index", index_daily_df)
            except Exception as e:  # noqa: BLE001
                logger.warning("自选实时指数日K写盘失败: %s", e)
            self._flush_live_enriched(index_daily_df, self._build_quote_extra(index_records), asset_type="index", merge=True)

        self._broadcast_quote_updated()
        elapsed, _ = self._dispatch_monitors(daily_df, quote_extra)
        return elapsed

    # ================================================================
    # 工具
    # ================================================================

    def _append_quote_ticks_if_tdxapi(self, records: list[dict]) -> None:
        """tdxapi 实时行情追加到秒级事实层。

        quote_ticks 是决策台事实来源。为了避免混入 TickFlow 快照, 这里只在
        实时数据源明确为 tdxapi 时写入。

        全市场最新价走 MySQL quote_latest (每 symbol 一行热缓存);
        本地 quote_ticks 也落全市场事实层, 支撑动能气泡盘中/盘后回放。
        为避免 Python 内存堆满, 只有关注标的进入 _series 短序列。
        """
        if not self._repo or not records:
            return
        try:
            from app.services import preferences, quote_tick_store

            provider_name = preferences.get_realtime_data_provider()
            if provider_name != "tdxapi":
                return
            # TDX 在周末/休市可能继续返回上一交易日快照; 秒级事实层也必须
            # 服从工作日守卫, 否则后续回放/分钟派生会把旧快照当成新交易日。
            if not is_trading_weekday():
                logger.info("非工作日跳过 quote_ticks 与 quote_latest 写入")
                return

            # MySQL: 全市场最新快照 (有界后台线程, 失败不阻塞行情轮询)
            from app.services.quote_snapshot_ingest import quote_snapshot_ingestor
            quote_snapshot_ingestor.submit(records)

            # 本地 quote_ticks: 全市场落盘; 关注标的才保留内存短序列。
            focus_symbols = self._quote_tick_focus_symbols()
            quote_tick_store.append_many(
                self._repo.store.data_dir,
                records,
                source="tdxapi",
                series_symbols=focus_symbols,
            )
        except Exception as e:
            logger.warning("quote_ticks 追加失败: %s", e)

    def _quote_tick_focus_symbols(self) -> set[str]:
        """本地秒级事实层内存短序列关注的 symbol 集合。

        全市场回放事实落在 parquet; 这里只给决策台/详情页留有界短序列。
        """
        symbols: set[str] = set()
        # 核心指数始终保留 (看板/决策台常用)
        symbols.update(self.CORE_INDEX_SYMBOLS)

        try:
            from app.services import watchlist

            for row in watchlist.list_symbols() or []:
                symbol = str((row or {}).get("symbol") or "").strip().upper()
                if symbol:
                    symbols.add(symbol)
        except Exception as e:  # noqa: BLE001
            logger.debug("quote_ticks 自选列表读取失败: %s", e)

        try:
            symbols.update(self._custom_realtime_manual_position_symbols())
        except Exception as e:  # noqa: BLE001
            logger.debug("quote_ticks 持仓列表读取失败: %s", e)

        # 监控规则 scope=symbols 的标的; scope=all 不扩展到全市场 (那会打回原点)
        if self._repo and getattr(self._repo, "store", None):
            try:
                from app.strategy import monitor_rules

                for rule in monitor_rules.load_all(self._repo.store.data_dir) or []:
                    if not isinstance(rule, dict) or not rule.get("enabled", True):
                        continue
                    if rule.get("scope", "symbols") != "symbols":
                        continue
                    for symbol in rule.get("symbols") or []:
                        text = str(symbol or "").strip().upper()
                        if text:
                            symbols.add(text)
            except Exception as e:  # noqa: BLE001
                logger.debug("quote_ticks 监控规则读取失败: %s", e)

        return symbols

    def _custom_realtime_index_symbols(self) -> list[str]:
        """自定义实时源显式补拉指数, 避免核心指数被全市场快照遗漏。"""
        from app.services import preferences

        get_pull_index = getattr(preferences, "get_realtime_pull_index", lambda: True)
        if not get_pull_index():
            return []

        get_index_symbols = getattr(
            preferences, "get_realtime_index_symbols", lambda: self.CORE_INDEX_SYMBOLS,
        )
        symbols = set(get_index_symbols() or self.CORE_INDEX_SYMBOLS)
        get_index_mode = getattr(preferences, "get_realtime_index_mode", lambda: "core")
        if get_index_mode() == "all" and self._repo:
            symbols.update(self._repo.get_index_symbol_set())
        return sorted(symbols)

    def _custom_realtime_manual_position_symbols(self) -> list[str]:
        """自定义实时源显式补拉手动持仓, 确保决策台持仓有秒级价格。"""
        if not self._repo or not getattr(self._repo, "store", None):
            return []
        try:
            from app.services import manual_positions

            rows = manual_positions.load_all(self._repo.store.data_dir, self._repo)
        except Exception as e:
            logger.warning("手动持仓实时补拉列表读取失败: %s", e)
            return []
        symbols: list[str] = []
        for row in rows:
            symbol = str((row or {}).get("symbol") or "").strip().upper()
            if not symbol:
                continue
            try:
                shares = float((row or {}).get("shares") or 0)
            except (TypeError, ValueError):
                shares = 0.0
            if shares <= 0 or symbol in symbols:
                continue
            symbols.append(symbol)
        return symbols

    def _custom_realtime_supplement_symbols(self) -> list[str]:
        """自定义实时源需要精确补拉的 symbol 集合。"""
        symbols = {
            *self._custom_realtime_index_symbols(),
            *self._custom_realtime_etf_symbols(),
            *self._custom_realtime_manual_position_symbols(),
        }
        return sorted(symbols)

    def _custom_realtime_etf_symbols(self) -> list[str]:
        """自定义实时源按开关补拉全量 ETF。"""
        from app.services import preferences

        if not preferences.get_realtime_pull_etf() or not self._repo:
            return []
        try:
            symbols = self._repo.get_etf_symbol_set()
            if not symbols:
                from app.services.index_sync import sync_etf_instruments

                sync_etf_instruments(self._repo)
                symbols = self._repo.get_etf_symbol_set()
            return sorted(symbols)
        except Exception as e:
            logger.warning("ETF 实时补拉列表读取失败: %s", e)
            return []

    @staticmethod
    def _provider_accepts_realtime_symbols(provider) -> bool:
        try:
            params = inspect.signature(provider.get_realtime).parameters
        except (TypeError, ValueError):
            return False
        return "symbols" in params or any(param.kind == inspect.Parameter.VAR_KEYWORD for param in params.values())

    @staticmethod
    def _dedupe_quote_records(records: list[dict]) -> list[dict]:
        keyed: dict[str, dict] = {}
        unkeyed: list[dict] = []
        for record in records:
            if not isinstance(record, dict):
                continue
            symbol = str(record.get("symbol") or "").strip()
            if not symbol:
                unkeyed.append(record)
                continue
            previous = keyed.get(symbol)
            # 同批次可能夹带复用股票代码的空占位，不能覆盖已取得的有效行情。
            if (
                previous is not None
                and _has_usable_quote_price(previous)
                and not _has_usable_quote_price(record)
            ):
                continue
            keyed[symbol] = record
        return [*unkeyed, *keyed.values()]

    @staticmethod
    def _split_records_by_asset(
        records: list[dict], index_set: set[str], etf_set: set[str],
    ) -> tuple[list[dict], list[dict], list[dict]]:
        """把行情 records 按资产拆成 (index, etf, stock)。判定顺序与 resolve_asset_type 一致: 先 ETF 后指数。"""
        index_records: list[dict] = []
        etf_records: list[dict] = []
        stock_records: list[dict] = []
        for r in records:
            sym = r.get("symbol")
            if sym in etf_set:
                etf_records.append(r)
            elif sym in index_set:
                index_records.append(r)
            else:
                stock_records.append(r)
        return index_records, etf_records, stock_records
    def _collect_monitor_index_symbols(self) -> set[str]:
        """启用中的指数监控规则标的 (asset_type=index & scope=symbols)。"""
        engine = getattr(self._app_state, "monitor_engine", None) if self._app_state else None
        if not engine:
            return set()
        out: set[str] = set()
        for _r in list(getattr(engine, "rules", {}).values()):
            if _r.get("enabled", True) and _r.get("asset_type") == "index" and _r.get("scope") == "symbols":
                out.update(s for s in _r.get("symbols", []) if s)
        return out

    @staticmethod
    def _build_daily(records: list[dict]) -> pl.DataFrame:
        """将 API records 转为日K格式 DataFrame (OHLCV + quote_ts, 写 kline_daily 用)。"""
        records = [r for r in records if _is_trade_price_record(r)]
        if not records:
            return pl.DataFrame()
        df = _realtime_records_frame(records)
        cols_map = {
            "symbol": "symbol",
            "last_price": "close",
            "open": "open",
            "high": "high",
            "low": "low",
            "volume": "volume",
            "amount": "amount",
            "timestamp": "quote_ts",
        }
        select_exprs = []
        for src, dst in cols_map.items():
            if src in df.columns:
                select_exprs.append(pl.col(src).cast(pl.Int64, strict=False).alias(dst)
                                     if dst == "quote_ts" else pl.col(src).alias(dst))
        if not select_exprs:
            return pl.DataFrame()
        result = df.select(select_exprs).with_columns(
            pl.lit(cn_today()).cast(pl.Date).alias("date"),
        )
        # 停牌股回归: 实时源对停牌标的返回停牌前最后一份快照 — OHLCV 全为旧日
        # 真实值, 仅 timestamp 停在旧日。这类记录不属于当日, 不过滤会把旧日 K 线
        # 原样复制成当日假蜡烛 (如 301266.SZ 2026-09-04)。按 quote_ts 的北京
        # 日期归属过滤; 时间戳缺失/为空的源无法判断, 维持原行为保留。
        if "quote_ts" in result.columns:
            day_start_ms = int(
                datetime.combine(cn_today(), dt_time(0, 0), tzinfo=CN_TZ).timestamp() * 1000
            )
            result = result.filter(
                pl.col("quote_ts").is_null()
                | pl.col("quote_ts").is_between(day_start_ms, day_start_ms + 86_400_000, closed="left")
            )
        # 停牌/尚无集合竞价的记录 open/high 均为 0。必须在下方用 close 填充前
        # 过滤, 否则零成交行会被伪装成有效日K, 并在 batch 同步后作为实时残留
        # 反复触发历史完整性修复。
        from app.indicators.pipeline import filter_halt_days
        result = filter_halt_days(result)
        # 修复: API 在非交易时段可能返回 open/high/low=0 或 null,
        # 导致蜡烛从 0 开始。用 close 填充这些异常值。
        for col in ("open", "high", "low"):
            if col in result.columns:
                result = result.with_columns(
                    pl.when((pl.col(col) == 0) | pl.col(col).is_null())
                    .then(pl.col("close"))
                    .otherwise(pl.col(col))
                    .alias(col)
                )
        return result.unique(subset=["symbol", "date"], keep="last").sort(["symbol", "date"])

    @staticmethod
    def _build_quote_extra(records: list[dict]) -> pl.DataFrame:
        """构建 API 直接提供的补充字段 (不写 daily, 只传给 enriched 计算)。

        包含: prev_close, change_pct, change_amount, amplitude, turnover_rate。
        """
        # 补充字段不写入成交价路径；仅排除集合竞价参考行，允许调用方只提供
        # turnover_rate 等扩展字段。
        records = [r for r in records if r.get("price_type") != "auction_reference"]
        if not records:
            return pl.DataFrame()
        df = _realtime_records_frame(records)
        keep = [c for c in [
            "symbol", "prev_close", "change_pct", "change_amount",
            "amplitude", "turnover_rate",
        ] if c in df.columns]
        if not keep or "symbol" not in keep:
            return pl.DataFrame()
        # 整列 null = 数据源未提供该字段 (如 fuyao 的 turnover_rate/amplitude 显式置 None),
        # 必须丢弃: 下游 compute_enriched_today 对这些列是「列存在即直接采用」,
        # 转发全空列会跳过回退计算, 当日换手/振幅将永远为空且每轮实时覆写自锁
        keep = [c for c in keep if c == "symbol" or df[c].null_count() < len(df)]
        out = df.select(keep)
        # 实时 API 的 turnover_rate 入口契约为小数制(0.05 = 5%).
        # enriched 内部统一存百分数值(5 = 5%), 后续页面/筛选直接展示和比较。
        if "turnover_rate" in out.columns:
            out = out.with_columns((pl.col("turnover_rate").cast(pl.Float64, strict=False) * 100).alias("turnover_rate"))
        # 同 symbol 去重保留最后一条 (轮询批次可能重复); 不排序: 调用方按 symbol
        # join, 行序无依赖, 保留数据源原始顺序便于对账 (上游同口径)。
        return out.unique(subset=["symbol"], keep="last", maintain_order=True)

    @staticmethod
    def _build_index_quotes(records: list[dict]) -> pl.DataFrame:
        """构建指数实时行情缓存, 不落股票 parquet。

        注意: API 返回的 change_pct/amplitude 是小数 (0.0366 = 3.66%),
        统一转成百分比输出, 与 _fallback_index_quotes_from_daily 口径一致
        (前端指数侧不x100, 直接 toFixed(2)% 展示)。
        """
        if not records:
            return pl.DataFrame()
        df = _realtime_records_frame(records)
        keep = [c for c in [
            "symbol", "name", "last_price", "prev_close", "open", "high", "low",
            "volume", "amount", "change_pct", "change_amount", "amplitude", "timestamp", "session",
        ] if c in df.columns]
        if not keep or "symbol" not in keep:
            return pl.DataFrame()
        df = df.select(keep)
        # change_pct / amplitude: 小数 → 百分比 (统一指数展示口径)
        for col in ("change_pct", "amplitude"):
            if col in df.columns:
                df = df.with_columns((pl.col(col).cast(pl.Float64) * 100).alias(col))
        if "last_price" in df.columns and "close" not in df.columns:
            df = df.with_columns(pl.col("last_price").alias("close"))
        return df

    @staticmethod
    def _market_phase() -> str:
        """A股行情轮询阶段(北京时间)。

        final 阶段用于午休/收盘定版: 需要至少成功拉取一版边界后的行情, 才算进入休盘。
        close_final 仅保留到 15:30: 超时后进入 closed, 避免收盘失败时整夜全市场重试。
        """
        now = cn_now()
        if now.weekday() >= 5:
            return "closed"
        t = now.time()
        if dt_time(9, 15) <= t < dt_time(9, 30):
            return "preopen"
        if dt_time(9, 30) <= t < dt_time(11, 30):
            return "morning"
        if dt_time(11, 30) <= t < dt_time(12, 55):
            return "morning_final"
        if dt_time(12, 55) <= t < dt_time(13, 0):
            return "pre_afternoon"
        if dt_time(13, 0) <= t < dt_time(15, 0):
            return "afternoon"
        if dt_time(15, 0) <= t < dt_time(15, 30):
            return "close_final"
        return "closed"

    @staticmethod
    def _final_sync_key(phase: str) -> tuple[date, str] | None:
        if phase == "morning_final":
            return (cn_today(), "morning")
        if phase == "close_final":
            return (cn_today(), "close")
        return None

    @classmethod
    def _final_boundary_ms(cls, phase: str) -> int | None:
        """final 阶段定版边界的 epoch ms (按北京时间当日换算, 不依赖服务器时区)。"""
        b = _FINAL_BOUNDARY.get(phase)
        if b is None:
            return None
        return int(datetime.combine(cn_today(), b, tzinfo=CN_TZ).timestamp() * 1000)

    @classmethod
    def _past_final_deadline(cls, phase: str) -> bool:
        """是否已过 final 重试窗口终点 (用于放弃未确认的定版重试)。"""
        dl = _FINAL_DEADLINE.get(phase)
        return dl is not None and cn_now().time() >= dl

    def _holiday_gate(self) -> bool:
        """交易日探针门控: 确定休市 → False (停止轮询, 含 final 定版)。

        探针未知 (None, 未配置 fuyao 且 tickflow 不可用/开盘缓冲窗内) → True,
        维持周几近似现状行为。探针是纯读, 不落盘; 休市结论带 TTL 定期复探,
        误判自愈。首次判定变化打一条日志, 避免每拍刷屏。
        """
        from app.services import trading_day

        holiday = trading_day.is_trading_day() is False
        if holiday != self._holiday_active:
            self._holiday_active = holiday
            if holiday:
                logger.info("交易日探针判定休市, 行情轮询暂停 (30 分钟复探)")
        return not holiday

    def _should_poll_for_phase(self, phase: str) -> bool:
        """是否处于会主动拉行情的阶段。final 阶段成功后即停止。

        节假日 (工作日但休市) 由交易日探针剔除 — 周几门控覆盖不到的部分。
        """
        if not self._holiday_gate():
            return False
        if phase in {"preopen", "morning", "pre_afternoon", "afternoon"}:
            return True
        key = self._final_sync_key(phase)
        return bool(key and key not in self._final_sync_done)

    def _should_fetch_for_phase(self, phase: str) -> bool:
        return self._should_poll_for_phase(phase)

    def _is_trading_hours(self) -> bool:
        """行情轮询窗口(兼容旧调用): 包含盘前预热和未完成的午休/收盘定版。"""
        return self._should_poll_for_phase(self._market_phase())

    @staticmethod
    def _is_continuous_trading() -> bool:
        """A股连续竞价时段(北京时间): 9:30-11:30 / 13:00-15:00, 仅工作日。

        比 _is_trading_hours 严格: 排除 9:15-9:30 集合竞价(指示价, 非成交价)、
        午间与 15:00 后收盘缓冲。监控评估只在此窗口进行, 不对竞价/收盘后的陈旧价告警。
        (节假日由 _evaluate_monitors 里的「快照日期=当日」新鲜度判据兜底, 无需交易日历。)
        """
        now = cn_now()
        t = now.time()
        morning = dt_time(9, 30) <= t <= dt_time(11, 30)
        afternoon = dt_time(13, 0) <= t <= dt_time(15, 0)
        return now.weekday() < 5 and (morning or afternoon)

    @staticmethod
    def _is_auction_strategy_window() -> bool:
        """集合竞价策略评估窗口 (北京时间, 仅工作日)。

        竞价策略 (依赖集合竞价定型盘的 type=strategy 规则) 必须在开盘前出结果,
        留出决策时间。窗口默认 09:25:30~09:30:00, 可通过系统设置调整 (数据源
        定型时刻会变: 2026-11 之前 9:24 就有数据, 之后要到 9:25 撮合后才填充)。

        与 _is_continuous_trading 的区别: 那段窗口专供价格类告警, 竞价指示价不是
        成交价不能用来触发价格告警; 而竞价策略读的是 9:25 定型盘 (撮合结果), 口径正确。
        """
        from app.services import preferences

        enabled, start, end = preferences.get_auction_strategy_window()
        if not enabled:
            return False
        now = cn_now()
        if now.weekday() >= 5:
            return False
        clock = now.strftime("%H:%M:%S")
        return start <= clock < end

    @staticmethod
    def _save_enabled(enabled: bool) -> None:
        from app.services import preferences
        preferences.save({"realtime_quotes_enabled": enabled})

    # ================================================================
    # 策略监控
    # ================================================================

    def _evaluate_monitors(self, daily_df: pl.DataFrame, quote_extra: pl.DataFrame | None) -> None:
        """行情更新后评估统一监控规则引擎,并刷新策略结果缓存。"""
        try:
            # 连续竞价时段正常评估; 集合竞价窗口 (9:25:30~9:30) 额外允许「策略类规则」
            # 评估 —— 竞价策略读的是 9:25 定型盘 (撮合结果), 不是指示价, 9:26 出结果
            # 才能给开盘留出决策时间。价格类告警仍只走连续竞价时段, 避免用竞价指示价
            # 触发止损/突破这类价格事件。
            auction_strategy_window = self._is_auction_strategy_window()
            in_continuous = self._is_continuous_trading()
            if not (in_continuous or auction_strategy_window):
                return
            # 分段计时: 盘中监控评估可达 10s+, 必须能拆出是哪一段(见函数末尾的分段日志)。
            marks: list[tuple[str, float]] = []

            def _mark(name: str, started: float) -> float:
                marks.append((name, time.perf_counter() - started))
                return time.perf_counter()

            # 获取 enriched 数据 (刚算好的)
            enriched_today, enriched_date = self.get_enriched_today()
            # 数据龄: 推送用的价格距现在多久。这是"实时性"唯一可验证的口径。
            data_age_s = self._enriched_data_age_s(enriched_today)
            # 股票快照就绪 = 非空 + 日期为当日。未就绪时仅跳过股票轮,
            # ETF/指数轮有各自的空表+日期守卫, 不受影响 (纯指数行情/自选场景可独立评估)。
            stock_ready = (not enriched_today.is_empty()) and (enriched_date == cn_today())
            if not stock_ready:
                logger.debug("股票快照未就绪(空=%s, 日期=%s), 跳过股票轮",
                             enriched_today.is_empty(), enriched_date)

            rule_events: list[dict] = []
            engine = None
            evaluate_options = (
                {"include_strategies": False}
                if getattr(getattr(self, "_strategy_workers", None), "active", False) else {}
            )
            # 集合竞价窗口(9:25:30~9:30)只跑策略类规则: 策略读 9:25 定型盘口径正确,
            # 价格/信号/板块/异动轮依赖连续竞价行情, 盘前评估会拿指示价误触发。
            auction_only = auction_strategy_window and not in_continuous
            if auction_only:
                evaluate_options["rule_types"] = frozenset({"strategy"})

            # 通用监控规则评估 (统一引擎: signal/price/market/strategy)
            if self._app_state:
                engine = getattr(self._app_state, "monitor_engine", None)
                if engine and engine.rule_count > 0:
                    # 预构建 symbol → name 映射 (enriched 已 drop name 列, 引擎触发时回填用)。
                    # 股票 + ETF + 指数三表合并走 _monitor_name_map -> repo.get_name_map()
                    # 的进程内 memo, 避免每轮监控对 ~7000 行维表 iter_rows 重建。
                    try:
                        name_map = _monitor_name_map(self._app_state.repo)
                        if name_map:
                            engine.set_name_map(name_map)
                    except Exception as e:
                        logger.debug("name_map 构建失败 (不影响监控): %s", e)
                    # 股票轮: 快照未就绪时跳过 (ladder 封单也依赖股票快照日期, 一并跳过)
                    if stock_ready:
                        t0 = time.perf_counter()
                        eval_df = enriched_today
                        if engine.has_rule_type("ladder"):
                            eval_df = self._inject_sealed_vol(enriched_today, enriched_date)
                        if engine.has_rule_type("volume_delta"):
                            eval_df = self._inject_volume_delta(eval_df)
                        eval_df = self._inject_intraday_signals(eval_df, engine, "stock")
                        t0 = _mark("指标注入", t0)
                        rule_events = engine.evaluate(eval_df, asset_type="stock", **evaluate_options)
                        t0 = _mark("股票引擎", t0)
                        if engine.consume_strategy_result_updates():
                            self.notify_strategy_results_updated()
                    # 集合竞价窗口只跑策略规则: 板块/异动/日期轮都依赖连续竞价行情,
                    # 盘前评估没有意义 (且会拿指示价算偏离)。连续竞价内部才走全量轮次。
                    if not auction_only and engine.has_rule_type("sector"):
                        t0 = time.perf_counter()
                        rule_events += engine.evaluate_sectors(
                            enriched_today if stock_ready else pl.DataFrame(),
                            self.get_index_quotes(),
                        )
                        t0 = _mark("板块", t0)
                    # 异动边缘规则轮: 快照 (enriched 偏离列 + 实时叠加) 由
                    # abnormal_moves.build_overview 统一构建, 引擎只做边缘触发判定。
                    # 30s 限频 —— 快照历史部分 60s 缓存, 无需跟行情轮询同频重算。
                    if not auction_only and engine.has_rule_type("abnormal") and self._repo is not None:
                        _now_ts = time.time()
                        if _now_ts - self._abnormal_last_eval >= 30.0:
                            self._abnormal_last_eval = _now_ts
                            t0 = time.perf_counter()
                            try:
                                from app.services import abnormal_moves
                                _overview = abnormal_moves.build_overview(
                                    self._repo, self,
                                    min_closeness=engine.min_abnormal_closeness(),
                                    limit=1000,
                                )
                                rule_events += engine.evaluate_abnormal(_overview.get("rows") or [])
                            except Exception as e:  # noqa: BLE001
                                logger.warning("异动监控规则评估失败 (不影响其他告警): %s", e)
                            t0 = _mark("异动", t0)
                    # 日期提醒轮: 纯日历、无行情, 已在盘中; 引擎内按天 cooldown 保证每天一次
                    if not auction_only and engine.has_rule_type("date"):
                        try:
                            rule_events = rule_events + engine.evaluate_date_rules()
                        except Exception as e:  # noqa: BLE001
                            logger.warning("日期提醒评估失败 (不影响其他告警): %s", e)
                    # ETF 规则轮: 股票快照不含 ETF, 用 ETF enriched 快照单独评估。
                    # 独立 try —— ETF 轮任何异常都不得丢弃本轮已算出的股票告警。
                    # refresh=False —— 不在轮询线程上触发 ETF 冷缓存的同步重算 (缓存由 ETF 实时
                    # flush 焐热; 未焐热说明无 ETF 实时数据, 跳过本轮 ETF 评估)。
                    # 日期守卫同指数轮: 自选/策略等页面会把磁盘上一交易日的 ETF 快照读进缓存,
                    # ETF 实时拉取关闭 (默认) 或休市时它不会被当日数据替换, 不得当作当日评估。
                    if engine.has_asset_rules("etf") and self._repo is not None:
                        t0 = time.perf_counter()
                        try:
                            etf_enriched, etf_date = self._repo.get_enriched_latest_asset("etf", refresh=False)
                            if not etf_enriched.is_empty() and etf_date == cn_today():
                                etf_enriched = self._inject_intraday_signals(etf_enriched, engine, "etf")
                                rule_events = rule_events + engine.evaluate(
                                    etf_enriched, asset_type="etf", reset_strategy_results=False,
                                    **evaluate_options,
                                )
                        except Exception as e:
                            logger.warning("ETF 监控评估失败 (不影响股票告警): %s", e)
                        t0 = _mark("ETF", t0)
                    # 指数规则轮: 复刻 ETF 轮。快照由指数实时 flush 焐热;
                    # refresh=False 冷缓存不同步重算; 显式日期守卫防陈旧 parquet 误告警
                    # (与 ETF 轮同口径)。
                    if engine.has_asset_rules("index") and self._repo is not None:
                        t0 = time.perf_counter()
                        try:
                            index_enriched, index_date = self._repo.get_enriched_latest_asset("index", refresh=False)
                            if not index_enriched.is_empty() and index_date == cn_today():
                                index_enriched = self._inject_intraday_signals(index_enriched, engine, "index")
                                rule_events = rule_events + engine.evaluate(
                                    index_enriched, asset_type="index", reset_strategy_results=False,
                                    **evaluate_options,
                                )
                        except Exception as e:  # noqa: BLE001
                            logger.warning("指数监控评估失败 (不影响股票/ETF 告警): %s", e)
                        t0 = _mark("指数", t0)
            # 持仓守护: 独立于策略池/监控规则, 对最近推送过的买入信号做出场提醒。
            # 重启后策略池为空也能工作 (状态落盘 + 首次从 alerts.jsonl 回填)。
            if in_continuous and stock_ready and self._app_state is not None:
                t0 = time.perf_counter()
                try:
                    from app.services import position_guard
                    _data_dir = self._app_state.repo.store.data_dir
                    if not getattr(self, "_guard_bootstrapped", False):
                        self._guard_bootstrapped = True
                        position_guard.bootstrap_from_alerts(_data_dir)
                    rule_events = rule_events + position_guard.evaluate(_data_dir, enriched_today)
                except Exception as e:  # noqa: BLE001
                    logger.warning("持仓守护评估失败: %s", e)
                t0 = _mark("持仓守护", t0)

            t0 = time.perf_counter()
            feed = self._deliver_monitor_events(rule_events, engine)
            t0 = _mark("告警处理", t0)
            if stock_ready and self._app_state is not None:
                # 盘前策略可以生成跟单, 即时单仍只用连续竞价的成交快照撮合。
                paper_options = {"match_pending": in_continuous}
                if quote_extra is not None:
                    paper_options["quote_extra"] = quote_extra
                self._run_paper_hooks(enriched_today, feed, **paper_options)
                _mark("模拟盘", t0)

            if data_age_s is not None:
                if data_age_s >= self.MONITOR_STALE_WARN_S:
                    logger.warning(
                        "监控数据龄 %.1fs (≥%.0fs, 本轮推送价格已陈旧): 分段 %s",
                        data_age_s, self.MONITOR_STALE_WARN_S,
                        " ".join(f"{n} {s:.1f}s" for n, s in marks if s >= 0.05) or "-",
                    )
                else:
                    logger.info("监控数据龄 %.1fs", data_age_s)

            if marks:
                total = sum(sec for _, sec in marks)
                detail = " ".join(f"{name} {sec:.1f}s" for name, sec in marks if sec >= 0.05)
                logger.info("监控分段 %.1fs: %s", total, detail or "(各段均 <50ms)")
        except Exception as e:  # noqa: BLE001
            logger.warning("监控评估失败: %s", e)

    def _on_strategy_monitor_events(self, events: list[dict]) -> None:
        """单策略完成即发布, 不等待其他策略或普通监控轮。"""
        engine = getattr(self._app_state, "monitor_engine", None)
        if engine is None:
            return
        if engine.consume_strategy_result_updates():
            self.notify_strategy_results_updated()
        feed = self._deliver_monitor_events(events, engine)
        # 策略事件只触发自动跟单; pending 即时单仍由普通行情监控轮撮合一次。
        if feed:
            self._run_paper_hooks(pl.DataFrame(), feed, match_pending=False)

    def _deliver_monitor_events(self, rule_events: list[dict], engine) -> list[dict]:
        """复用落盘、SSE 和通知通道, 沙盒事件仅返回给模拟盘。"""
        all_alerts: list[dict] = []
        from app.strategy.paper_watch import is_paper_watch_event

        paper_watch_events = [ev for ev in rule_events if is_paper_watch_event(ev)]
        rule_events = [ev for ev in rule_events if not is_paper_watch_event(ev)]
        if rule_events:
            rule_events = self._refresh_alert_quotes(rule_events, engine)
            rule_events = self._format_extension_notifications(rule_events)
            # 落盘到 alerts.jsonl
            try:
                from app.services import alert_store
                alert_store.append_many(
                    self._app_state.repo.store.data_dir, rule_events,
                )
            except Exception as e:  # noqa: BLE001 -- 留痕失败不阻断其他通知通道
                logger.warning("告警落盘失败: %s", e)
            try:
                from app.services import strategy_history
                strategy_history.record_monitor_events(
                    self._app_state.repo.store.data_dir, rule_events,
                )
            except Exception as e:  # noqa: BLE001 -- 记录历史失败不阻断实时推送
                logger.warning("策略节点历史记录失败: %s", e)
            # 持仓守护: 买入信号入册, 之后按止损/破 MA5/落袋三条规则独立提醒。
            try:
                from app.services import position_guard
                for ev in rule_events:
                    if (ev.get("type") == "buy_signal" and ev.get("source") == "strategy"
                            and ev.get("strategy_id")):
                        position_guard.register(
                            self._app_state.repo.store.data_dir,
                            strategy_id=str(ev["strategy_id"]),
                            symbol=str(ev.get("symbol") or ""),
                            name=ev.get("name"),
                            price=ev.get("price"),
                            ts=ev.get("ts"),
                        )
            except Exception as e:  # noqa: BLE001 -- 登记失败不影响告警主流程
                logger.warning("持仓守护登记失败: %s", e)
            # 转为 SSE 推送格式 (兼容旧 alert schema)
            for ev in rule_events:
                alert = {
                    "source": ev["source"],
                    "type": ev["type"],
                    "rule_id": ev.get("rule_id"),
                    "strategy_id": ev.get("strategy_id") if ev["source"] == "strategy" else None,
                    "symbol": ev["symbol"],
                    "name": ev["name"],
                    "message": ev["message"],
                    "price": ev["price"],
                    "change_pct": ev["change_pct"],
                    "signals": ev["signals"],
                    "severity": ev.get("severity", "info"),
                    "conditions": ev.get("conditions") or [],
                    "logic": ev.get("logic") or "and",
                }
                for key in (
                    "sector_kind", "sector_key", "sector_name",
                    "sector_source_field", "sector_value", "sector_level",
                    "window_change_pct", "coverage_ratio", "valid_count",
                    "total_count", "up_count", "down_count", "leader",
                    "abnormal_window", "abnormal_value", "abnormal_threshold",
                    "abnormal_closeness", "volume_delta", "volume_delta_span",
                    "volume_delta_amount",
                ):
                    if key in ev:
                        alert[key] = ev[key]
                all_alerts.append(alert)

        # 广播到所有 SSE 订阅者 (背压保护在订阅者队列内做)
        if all_alerts:
            # 按 symbol 富化行业/概念 ext 字段, 使 toast + 触发记录统一展示板块标签。
            self._enrich_alerts_ext(all_alerts)
            self._broadcast_alerts(all_alerts)
            logger.info("监控评估完成: %d 条通知", len(all_alerts))

            # 系统通知 (可选通道, 由 preferences 开关控制)。
            # cooldown 去重已在 MonitorRuleEngine 做过, 这里只负责转发。
            self._maybe_send_system_notifications(all_alerts)

        # Webhook 推送 (飞书等外部 IM, 由规则 webhook_channels 指定渠道)。
        # 紧随系统通知, 同样静默降级不阻断主流程。
        if rule_events:
            self._maybe_send_webhook(rule_events, engine)

        return rule_events + paper_watch_events

    def _run_paper_hooks(
        self, enriched_today: pl.DataFrame, feed: list[dict], *, match_pending: bool,
        quote_extra: pl.DataFrame | None = None,
    ) -> None:
        """事件跟单与行情撮合共用原模拟盘锁和校验。"""
        try:
            from app.strategy import paper as paper_trading
            from app.strategy import paper_auto
            data_dir = self._app_state.repo.store.data_dir
            snapshot = dict(zip(
                enriched_today["symbol"].to_list() if match_pending else [],
                enriched_today["raw_close"].to_list() if match_pending else [],
                strict=False,
            ))
            paper_events: list[dict] = []
            for acc_id in paper_trading.list_account_ids(data_dir):
                if match_pending:
                    paper_events.extend(
                        paper_trading.evaluate_intraday(data_dir, snapshot, account_id=acc_id))
                if feed:
                    created = paper_auto.on_rule_events(data_dir, feed, account_id=acc_id)
                    paper_events.extend(paper_auto.auto_order_events(created, account_id=acc_id))
            # 成交/自动跟单下单推送 (V3): 复用监控中心既有管道 —— SSE toast /
            # 语音 (前端按 source 拼文案) / 系统通知 / alert_store 留痕 /
            # Webhook。全部静默降级。
            if paper_events:
                self._broadcast_alerts(paper_events)
                try:
                    from app.services import alert_store
                    alert_store.append_many(data_dir, paper_events)
                except Exception as e:  # noqa: BLE001
                    logger.warning("模拟盘成交留痕失败: %s", e)
                self._maybe_send_system_notifications(paper_events)
                self._maybe_send_paper_webhook(paper_events, enriched_today, quote_extra)
        except Exception as e:  # noqa: BLE001 -- 模拟盘与监控告警隔离
            logger.warning("模拟盘钩子失败 (不影响监控): %s", e)

    def _format_extension_notifications(self, events: list[dict]) -> list[dict]:
        """Apply optional copy formatters after evaluation and before every output channel."""
        registry = (
            getattr(self._app_state, "extension_registry", None)
            if self._app_state is not None
            else None
        )
        if registry is None or not registry.has_notification_formatters:
            return events

        from app.extensions.contracts import (
            BACKEND_EXTENSION_API_VERSION,
            NotificationFormatContext,
        )

        formatted_events: list[dict] = []
        for event in events:
            formatted = dict(event)
            context = NotificationFormatContext(
                api_version=BACKEND_EXTENSION_API_VERSION,
            )
            for registered in registry.notification_formatters():
                try:
                    message = registered.implementation.format_message(dict(formatted), context)
                    if not isinstance(message, str):
                        raise TypeError("notification formatter must return str")
                    formatted["message"] = message
                except Exception as exc:
                    logger.warning(
                        "notification formatter failed %s: %s",
                        registered.implementation_id,
                        exc,
                    )
            formatted_events.append(formatted)
        return formatted_events

    def _enrich_alerts_ext(self, alerts: list[dict]) -> None:
        """就地给告警事件按 symbol 追加行业/概念 ext 字段。

        读 preferences.get_monitor_ext_fields() 取字段配置, 用 screener._load_ext_value_maps
        (带 parquet mtime 缓存) 富化。富化失败静默降级 (告警照常推送, 只是没标签)。
        每条事件新增 {configId}__{fieldName} 键 (与 watchlist/screener 输出约定一致)。
        """
        if not alerts or not self._app_state or self._repo is None:
            return
        try:
            from app.services import preferences
            fields = preferences.get_monitor_ext_fields()
            # 新结构 {field, maxTags, hiddenIndices}, 后端只需 .field
            parts = []
            for key in ("concept", "industry"):
                item = fields.get(key)
                if isinstance(item, dict) and item.get("field"):
                    parts.append(item["field"])
                elif isinstance(item, str) and item:
                    parts.append(item)  # 兼容旧格式
            if not parts:
                return
            ext_columns = ",".join(parts)
            from app.api.screener import _load_ext_value_maps
            value_maps = _load_ext_value_maps(self._repo, ext_columns)
            if not value_maps:
                return
            for ev in alerts:
                sym = ev.get("symbol")
                if not sym:
                    continue
                for out_col, vmap in value_maps.items():
                    ev[out_col] = vmap.get(str(sym))
        except Exception as e:  # noqa: BLE001
            logger.debug("告警 ext 富化失败 (不影响推送): %s", e)

    def _inject_intraday_signals(self, enriched: pl.DataFrame, engine, asset_type: str) -> pl.DataFrame:
        """每分钟为分时信号规则批量获取一次数据并注入临时布尔列。"""
        get_symbols = getattr(engine, "intraday_signal_symbols", None)
        if not callable(get_symbols):
            return enriched
        symbols = get_symbols(asset_type)
        if not symbols:
            return enriched

        now = cn_now()
        bucket = now.strftime("%Y%m%d%H%M")
        if self._intraday_signal_bucket.get(asset_type) == bucket:
            return self._intraday_signal_evaluator.inject(enriched, [])
        self._intraday_signal_bucket[asset_type] = bucket

        from app.services.kline_sync import (
            fetch_intraday_monitor_batch,
            intraday_monitor_support,
        )

        capset = getattr(self._app_state, "capabilities", None)

        # 全量分钟健康时股票读本地分区 (服务按间隔持续落盘, 与 API 同一列契约),
        # 免去每分钟 bucket 一次的全量 API 拉取; ETF 不在服务 universe 内,
        # 本地读空/异常回落原 API 路径 (含能力与上限检查)
        minute_df = pl.DataFrame()
        if asset_type == "stock":
            svc = getattr(self._app_state, "minute_refresh", None) if self._app_state else None
            if svc is not None and svc.is_healthy() and self._repo is not None:
                try:
                    minute_df = self._repo.get_minute_batch(sorted(symbols), cn_today())
                except Exception as e:  # 本地读异常回落 API
                    logger.warning("分时信号本地读失败, 回退 API 路径: %s", e)
                    minute_df = pl.DataFrame()
        if minute_df.is_empty():
            support = intraday_monitor_support(capset)
            if not support["available"] or len(symbols) > int(support["max_symbols"]):
                return self._intraday_signal_evaluator.inject(enriched, [])
            minute_df = fetch_intraday_monitor_batch(sorted(symbols), capset, now=now)
        prev_close: dict[str, float] = {}
        available_cols = set(enriched.columns)
        for row in enriched.filter(pl.col("symbol").is_in(sorted(symbols))).iter_rows(named=True):
            symbol = str(row.get("symbol") or "")
            reference = row.get("prev_close") if "prev_close" in available_cols else None
            if reference is None and "close" in available_cols and "change_pct" in available_cols:
                close = row.get("close")
                change_pct = row.get("change_pct")
                if close is not None and change_pct is not None and float(change_pct) > -1:
                    reference = float(close) / (1.0 + float(change_pct))
            if symbol and reference is not None:
                prev_close[symbol] = float(reference)

        signals = self._intraday_signal_evaluator.evaluate(
            minute_df,
            symbols=symbols,
            prev_close=prev_close,
            asset_type=asset_type,
            now=now,
            signals=self._load_intraday_signal_defs(),
        )
        return self._intraday_signal_evaluator.inject(enriched, signals)

    def _load_intraday_signal_defs(self) -> list[dict]:
        """加载自定义盘中信号定义(带指纹缓存); 失败时退化为仅内置 4 信号。"""
        try:
            from app.strategy import custom_signals

            return custom_signals.load_intraday_all(self._repo.store.data_dir)
        except Exception as e:
            logger.warning("load intraday signal defs failed: %s", e)
            return []

    @staticmethod
    def _continuous_session_start_ms() -> float:
        """当前连续竞价时段的起点 (北京时间 9:30 或 13:00) 的 epoch 毫秒。"""
        now = cn_now()
        start_time = dt_time(13, 0) if now.time() >= dt_time(13, 0) else dt_time(9, 30)
        return datetime.combine(now.date(), start_time, tzinfo=now.tzinfo).timestamp() * 1000.0

    def _update_volume_delta(self, stock_records: list[dict], fetched_at_ms: float) -> None:
        """全市场相邻两次快照的股票累计成交量差值 (手), 供 volume_delta 规则。

        - prev 每轮都更新 (含非连续竞价时段); 差值只在连续竞价时段内计算
        - 开盘保护: prev 早于本时段起点 (9:30/13:00) 时本轮差值无效 -- 避免
          9:25 集合竞价撮合量 / 午休缺口被当成"突然放量"
        - cur < prev (数据源重置/口径跳变) 的个股丢弃差值; 跨交易日清空
        """
        today = cn_today()
        if getattr(self, "_prev_volume_date", None) != today:
            self._prev_stock_volume = None
            self._prev_volume_fetched_at = None
            self._prev_volume_date = today
            self._volume_delta = {}

        cur: dict[str, tuple[float, float]] = {}
        for r in stock_records:
            sym = r.get("symbol")
            vol = r.get("volume")
            amt = r.get("amount")
            if not sym or not isinstance(vol, (int, float)):
                continue
            cur[str(sym)] = (
                float(vol),
                float(amt) if isinstance(amt, (int, float)) else 0.0,
            )

        prev = self._prev_stock_volume
        prev_ts = self._prev_volume_fetched_at
        if (
            prev is not None
            and prev_ts is not None
            and self._is_continuous_trading()
            and prev_ts >= self._continuous_session_start_ms()
        ):
            delta = {
                sym: (v - prev[sym][0], a - prev[sym][1])
                for sym, (v, a) in cur.items()
                if sym in prev and v >= prev[sym][0] and a >= prev[sym][1] and v - prev[sym][0] > 0
            }
            self._volume_delta = delta
            self._volume_delta_span_s = max((fetched_at_ms - prev_ts) / 1000.0, 0.001)
        else:
            self._volume_delta = {}

        self._prev_stock_volume = cur
        self._prev_volume_fetched_at = fetched_at_ms

    def _inject_volume_delta(self, enriched_today: pl.DataFrame) -> pl.DataFrame:
        """把最近一轮快照差值作为临时列注入 enriched 副本。

        _volume_delta (手) / _volume_delta_amount (元) / _volume_delta_span (秒, 快照间隔)。
        无有效差值 (首轮/开盘保护/暂停后恢复) 时返回原 df, 规则安全降级不触发。
        """
        try:
            delta = self._volume_delta
            if not delta:
                return enriched_today
            span = self._volume_delta_span_s
            delta_df = pl.DataFrame({
                "symbol": list(delta.keys()),
                "_volume_delta": [v for v, _ in delta.values()],
                "_volume_delta_amount": [a for _, a in delta.values()],
                "_volume_delta_span": [span] * len(delta),
            })
            drop_cols = [
                c for c in ("_volume_delta", "_volume_delta_amount", "_volume_delta_span")
                if c in enriched_today.columns
            ]
            df = enriched_today.drop(drop_cols) if drop_cols else enriched_today
            return df.join(delta_df, on="symbol", how="left")
        except Exception as e:  # noqa: BLE001
            logger.debug("快照差值注入失败 (volume_delta 规则将不触发): %s", e)
            return enriched_today

    def _inject_sealed_vol(self, enriched_today: pl.DataFrame, enriched_date) -> pl.DataFrame:
        """从 depth_service 取封单量, 作为临时列 _sealed_vol 注入 enriched 副本。

        涨停封单(买一量) + 跌停封单(卖一量)合并, 供 ladder 规则评估。
        depth 未就绪时返回原 df (不注入, ladder 规则安全降级不触发)。
        """
        try:
            depth_svc = getattr(self._app_state, "depth_service", None)
            if not depth_svc:
                return enriched_today
            # enriched_date 可能是 date 或字符串, 统一为 date
            from datetime import date as date_cls
            target_date = enriched_date if isinstance(enriched_date, date_cls) else date_cls.fromisoformat(str(enriched_date))
            # 取涨停 + 跌停封单, 合并 {symbol: vol}
            up_map = depth_svc.get_sealed_map(target_date, is_down=False)
            down_map = depth_svc.get_sealed_map(target_date, is_down=True)
            sealed: dict[str, int] = {}
            for m in (up_map, down_map):
                for sym, info in m.items():
                    vol = (info or {}).get("vol")
                    if vol and vol > 0:
                        sealed[sym] = vol  # 后者覆盖前者 (同 symbol 不可能在涨跌停都封单)
            if not sealed:
                return enriched_today
            # 构造 (symbol, _sealed_vol) DataFrame, join 到 enriched 副本
            sealed_df = pl.DataFrame({
                "symbol": list(sealed.keys()),
                "_sealed_vol": list(sealed.values()),
            })
            # 若已有残留列先移除 (避免重复 join 报错)
            df = enriched_today.drop("_sealed_vol") if "_sealed_vol" in enriched_today.columns else enriched_today
            return df.join(sealed_df, on="symbol", how="left")
        except Exception as e:
            logger.debug("封单注入失败 (ladder 规则将不触发): %s", e)
            return enriched_today

    def _maybe_send_webhook(self, rule_events: list[dict], engine) -> None:
        """把告警通过 Webhook 推送到外部 IM (由规则 webhook_channels 指定渠道)。

        - 飞书 / 企业微信 / 第三方 Webhook / 邮件均按规则独立选择
        - 仅推送 webhook_channels 非空的规则触发的告警, 且只投递被勾选的渠道
        - 失败静默, 不阻断主流程
        - 去重: 复用 MonitorRuleEngine 的 cooldown, 此处不重复去重

        注意: 用 rule_events (含 rule_id) 而非重建后的 all_alerts,
        以便反查引擎规则判断是否启用推送。
        """
        try:
            from app import secrets_store
            from app.services import email_adapter, preferences, webhook_adapter

            feishu_url = preferences.get_feishu_webhook_url()
            feishu_secret = preferences.get_feishu_webhook_secret()
            wecom_url = preferences.get_wecom_webhook_url()
            custom_url = preferences.get_custom_webhook_url()
            custom_secret = secrets_store.get_custom_webhook_secret()
            email_config = preferences.get_email_smtp_config()
            email_password = secrets_store.get_email_smtp_password()
            if not any((feishu_url, wecom_url, custom_url, email_adapter.is_configured(email_config))):
                return

            # 反查规则, 过滤出启用推送的事件
            rules = engine.rules if engine is not None else {}
            enqueued = 0
            skipped_no_channel = 0
            for ev in rule_events:
                rule = rules.get(ev.get("rule_id"))
                # webhook_channels 指定本规则需要投递的外部渠道。
                # 空列表 = 该规则不推送。仅推送「渠道已选 + 对应地址已配置」的组合。
                channels = rule.get("webhook_channels") if rule else None
                if not channels and ev.get("source") == "guardian":
                    # 持仓守护没有监控规则载体, 走全局默认渠道 (与规则默认值同口径)。
                    channels = preferences.get_webhook_default_channels()
                if not channels:
                    skipped_no_channel += 1
                    logger.debug(
                        "Webhook 跳过: 规则 %s 未配置推送渠道", ev.get("rule_id"),
                    )
                    continue
                source = ev.get("source", "")
                source_label = SOURCE_LABELS.get(source, source or "通知")
                symbol = ev.get("symbol") or ""
                name = ev.get("name") or ""
                message = ev.get("message") or ""
                title = source_label
                body = f"{symbol} {name} {message}".strip() if symbol else (message or name)
                # 补上触发时的现价/涨跌幅, 让推送可执行 (止损到底触发在哪个价位)
                body = _body_with_quote(body, ev)
                # 提交到独立线程池, 不阻塞行情轮询线程 (webhook 慢/重试不拖累实时行情+告警)。
                # 按渠道独立投递: 只投递同时“已勾选 + 已配置”的渠道。
                # 应用内 alerts.jsonl 记录与 SSE 已在前面完成, 不依赖 webhook 成败,
                # 失败由 webhook_adapter 记 WARNING(可见)。
                if feishu_url and "feishu" in channels:
                    _WEBHOOK_EXECUTOR.submit(webhook_adapter.send_feishu, feishu_url, title, body, feishu_secret)
                    enqueued += 1
                if wecom_url and "wecom" in channels:
                    _WEBHOOK_EXECUTOR.submit(webhook_adapter.send_wecom, wecom_url, title, body)
                    enqueued += 1
                if custom_url and "custom" in channels:
                    _WEBHOOK_EXECUTOR.submit(
                        webhook_adapter.send_custom,
                        custom_url,
                        title,
                        body,
                        "monitor_alert",
                        ev,
                        custom_secret,
                    )
                    enqueued += 1
                if email_adapter.is_configured(email_config) and "email" in channels:
                    _WEBHOOK_EXECUTOR.submit(
                        email_adapter.send_email,
                        email_config,
                        email_password,
                        title,
                        body,
                    )
                    enqueued += 1
            if enqueued:
                logger.info("Webhook 已提交 %d 条 (异步投递, 按渠道独立投递, 失败记 WARNING)", enqueued)
            elif skipped_no_channel:
                # 曾经完全静默: 用户只能靠"应用内有、企业微信没有"反推。
                logger.info(
                    "Webhook 未投递: %d 条事件所属规则未勾选推送渠道 "
                    "(监控中心 → 编辑规则 → 推送渠道)",
                    skipped_no_channel,
                )
        except Exception as e:
            logger.warning("Webhook 提交异常 (不影响告警主流程): %s", e)

    def _maybe_send_paper_webhook(
        self,
        events: list[dict],
        enriched_today: pl.DataFrame | None = None,
        quote_extra: pl.DataFrame | None = None,
    ) -> None:
        """模拟盘成交 → 已配置的飞书/企业微信/自定义 Webhook (异步投递, 失败静默)。

        与监控规则的按规则勾选不同: 成交事件无规则载体, 渠道地址已配置即投递。
        模拟盘成交低频 (手动 + cooldown 规则), 刷屏风险低。

        正文补全: 事件本身只有 symbol/message/rule_id, 推送里看不出「哪只票、
        什么策略触发、当时什么价位」。这里用本轮 enriched 快照补名称与涨跌幅、
        用监控规则补策略名, 让收到的人不用回应用里翻。
        """
        try:
            from app import secrets_store
            from app.services import preferences, webhook_adapter

            # 独立开关: 模拟盘成交不经规则的 webhook_channels 勾选, 只受这个总开关
            # 控制。关掉它只停模拟盘, 策略告警与竞价推送照常。
            if not preferences.get_paper_webhook_enabled():
                return

            feishu_url = preferences.get_feishu_webhook_url()
            feishu_secret = preferences.get_feishu_webhook_secret()
            wecom_url = preferences.get_wecom_webhook_url()
            custom_url = preferences.get_custom_webhook_url()
            custom_secret = secrets_store.get_custom_webhook_secret()
            if not any((feishu_url, wecom_url, custom_url)):
                return

            # 名称: symbol → name (维表 memo, 不做 iter_rows 重建)
            name_map: dict[str, str] = {}
            if self._app_state is not None:
                try:
                    name_map = _monitor_name_map(self._app_state.repo)
                except Exception as e:  # noqa: BLE001
                    logger.debug("模拟盘推送取名称失败 (不影响推送): %s", e)

            # 涨跌幅: 优先用本轮实时补充字段, 缺失时用 enriched 的 close/raw_close 兜底
            pct_map: dict[str, float] = {}
            if quote_extra is not None and not quote_extra.is_empty() \
                    and "change_pct" in quote_extra.columns:
                pct_map = {
                    str(s): float(v) for s, v in zip(
                        quote_extra["symbol"].to_list(),
                        quote_extra["change_pct"].to_list(), strict=False,
                    ) if v is not None
                }
            price_map: dict[str, float] = {}
            if enriched_today is not None and not enriched_today.is_empty():
                cols = set(enriched_today.columns)
                if "close" in cols:
                    price_map = {
                        str(s): float(v) for s, v in zip(
                            enriched_today["symbol"].to_list(),
                            enriched_today["close"].to_list(), strict=False,
                        ) if v is not None
                    }

            # 策略名: rule_id → 监控规则名 (规则里同时有 strategy_id)
            rule_name_map: dict[str, str] = {}
            engine = getattr(self._app_state, "monitor_engine", None) if self._app_state else None
            if engine is not None:
                for rid, rule in list(getattr(engine, "rules", {}).items()):
                    label = str(rule.get("name") or "").strip()
                    if label:
                        rule_name_map[str(rid)] = label

            enqueued = 0
            for ev in events:
                symbol = str(ev.get("symbol") or "")
                # 优先用事件自带的展示字段 (paper_auto 在触发时已把名称/涨跌/规则名
                # 带出来, 异步投递时也不会过期); 老事件缺字段时回退到本轮行情快照。
                name = str(ev.get("name") or "").strip() or name_map.get(symbol, "")
                message = str(ev.get("message") or "")
                rule_name = str(ev.get("rule_name") or "").strip()
                if not rule_name:
                    rule_name = rule_name_map.get(str(ev.get("rule_id") or ""), "")

                parts = [f"{symbol} {name}".strip() if name else symbol, message]
                if rule_name:
                    parts.append(f"策略「{rule_name}」")
                body = " · ".join(p for p in parts if p)
                # 现价/涨跌幅 (沿用监控推送同一格式化, 避免两套口径)
                body = _body_with_quote(body, {
                    "price": ev.get("price") if ev.get("price") is not None else price_map.get(symbol),
                    "change_pct": (
                        ev.get("change_pct") if ev.get("change_pct") is not None
                        else pct_map.get(symbol)
                    ),
                })

                if feishu_url:
                    _WEBHOOK_EXECUTOR.submit(
                        webhook_adapter.send_feishu, feishu_url, "模拟盘成交", body, feishu_secret)
                    enqueued += 1
                if wecom_url:
                    _WEBHOOK_EXECUTOR.submit(webhook_adapter.send_wecom, wecom_url, "模拟盘成交", body)
                    enqueued += 1
                if custom_url:
                    _WEBHOOK_EXECUTOR.submit(
                        webhook_adapter.send_custom, custom_url, "模拟盘成交", body, "paper_fill", ev, custom_secret)
                    enqueued += 1
            if enqueued:
                logger.info("模拟盘 Webhook 已提交 %d 条 (异步投递, 失败记 WARNING)", enqueued)
        except Exception as e:  # noqa: BLE001
            logger.warning("模拟盘 Webhook 提交异常 (不影响主流程): %s", e)

    # 告警行情刷新上限: 全市场快照一轮 20s+, 触发的标的通常 <=5 只;
    # 一次补拉最多一批 (50 只) 加少量余量, 避免异常规则把行情线程拖长。
    ALERT_QUOTE_REFRESH_MAX = 64

    def _refresh_alert_quotes(self, rule_events: list[dict], engine) -> list[dict]:
        """用最新一笔行情覆盖告警里的展示价。

        全市场快照一轮 20s+, 告警里的 price/change_pct 是快照值, 推到企业微信
        时可能已经过去十几秒。这里只对本轮触发的少数标的补拉一次行情 (1 批,
        ~1s), 把价格更新到最新, 并写入 quote_ts 供事后核对数据时间。

        策略判定、入选结果、冷却去重都不受影响 —— 只有展示/推送字段变新。
        """
        symbols = sorted({
            str(ev.get("symbol") or "").strip().upper()
            for ev in rule_events if ev.get("symbol")
        })
        if not symbols:
            return rule_events
        try:
            records = self._fetch_symbol_quotes(symbols[: self.ALERT_QUOTE_REFRESH_MAX])
        except Exception as e:  # noqa: BLE001
            logger.warning("告警行情刷新失败 (保留快照价): %s", e)
            return rule_events
        latest = {
            str(record.get("symbol") or "").strip().upper(): record
            for record in records or []
            if record.get("symbol") and record.get("last_price") is not None
        }
        if not latest:
            return rule_events

        rules = engine.rules if engine is not None else {}
        refreshed = 0
        for ev in rule_events:
            symbol = str(ev.get("symbol") or "").strip().upper()
            record = latest.get(symbol)
            if record is None:
                continue
            ev["price"] = record.get("last_price")
            ev["change_pct"] = record.get("change_pct")
            ev["quote_ts"] = record.get("timestamp")
            rule = rules.get(ev.get("rule_id"))
            # 默认文案里含涨跌幅, 价格刷新后同步重算; 用户自定义的 message
            # 是原文, 不擅自改写。
            if rule and not rule.get("message") and engine is not None:
                try:
                    ev["message"] = engine.rebuild_default_message(rule, ev)
                except Exception as e:  # noqa: BLE001
                    logger.debug("告警文案重算失败 (保留原文): %s", e)
            refreshed += 1
        if refreshed:
            logger.info("告警行情已刷新 %d 条 (最新一笔, 快照价不再滞后一轮)", refreshed)
        return rule_events

    def _fetch_symbol_quotes(self, symbols: list[str]) -> list[dict]:
        """按 symbol 精确补拉行情; 数据源不支持按码拉取时返回空 (保留快照价)。"""
        from app.services import preferences

        provider_name = preferences.get_realtime_data_provider()
        if provider_name == "tickflow":
            return []
        from app.data_providers import custom as custom_sources

        if not custom_sources.provider_has_dataset(provider_name, "realtime"):
            return []
        provider = custom_sources.get_provider(provider_name)
        if not self._provider_accepts_realtime_symbols(provider):
            return []
        return list(provider.get_realtime(symbols=symbols) or [])

    def _maybe_send_system_notifications(self, all_alerts: list[dict]) -> None:
        """把告警转发到操作系统通知中心 (由 preferences 开关控制)。

        - 开关关闭: 直接返回
        - 开关开启: 逐条发系统通知; 失败静默, 不阻断主流程
        - 去重: 复用 MonitorRuleEngine 的 cooldown, 此处不重复去重
        - 批量策略事件 (symbol="") 聚合为一条通知, 避免刷屏
        - 投递在专用线程池执行 (subprocess 每条最长 5s), 不阻塞行情轮询线程
        """
        try:
            from app.services import preferences

            if not preferences.get_system_notify_enabled():
                return

            for ev in all_alerts:
                # 通知标题: 用 source 分类 (策略/信号/价格/异动)
                source = ev.get("source", "")
                source_label = SOURCE_LABELS.get(source, source or "通知")

                name = ev.get("name") or ""
                symbol = ev.get("symbol") or ""
                message = ev.get("message") or ""

                # 正文: 优先用现成 message, 拼上 symbol/name 让用户一眼定位
                if symbol:
                    body = f"{symbol} {name} {message}".strip()
                else:
                    body = message or name
                # 补上触发时的现价/涨跌幅 (日期提醒无行情, 自然为空)
                body = _body_with_quote(body, ev)

                title = f"TickFlow · {source_label}"
                _SYSNOTIFY_EXECUTOR.submit(_deliver_system_notify, title, body)
        except Exception as e:  # noqa: BLE001
            logger.debug("系统通知发送异常 (不影响告警主流程): %s", e)

    @staticmethod
    def _get_strategy_monitor():
        """获取 StrategyMonitorService — 不再使用, 改用 _app_state 注入。"""
        return None

    # ================================================================
    # enriched 增量计算
    # ================================================================

    def _schedule_full_enriched_rebuild(
        self,
        daily_df: pl.DataFrame,
        quote_extra: pl.DataFrame | None,
        *,
        asset_type: str,
        merge: bool,
    ) -> None:
        """提交一次全量 enriched 重建, 同日重复请求合并。

        这个任务仍复用 repository 的写锁和 heavy-job limiter, 但不占住行情
        轮询线程; 轮询线程只做快照落盘和增量路径。
        """
        now = time.monotonic()
        with self._enriched_rebuild_lock:
            if self._enriched_rebuild_running:
                logger.debug("enriched 全量重建已在运行, 合并本轮请求")
                return
            if now - self._enriched_rebuild_last_started < self.FULL_ENRICHED_REBUILD_COOLDOWN_S:
                logger.debug("enriched 全量重建仍在冷却窗口, 跳过本轮请求")
                return
            self._enriched_rebuild_running = True
            self._enriched_rebuild_last_started = now

        # 股票主路径直接复用 repository 已有的 warmup, 它会更新
        # enriched/live_agg 两份缓存。不要在行情线程里自己重算一遍。
        starter = getattr(self._repo, "start_enriched_warmup", None)
        if asset_type == "stock" and callable(starter):
            try:
                started = bool(starter())
                logger.info("enriched 全量重建请求%s (repository warmup)", "已提交" if started else "已在运行")
            except Exception:
                logger.warning("提交 enriched warmup 失败", exc_info=True)
            finally:
                with self._enriched_rebuild_lock:
                    self._enriched_rebuild_running = False
            return

        daily_snapshot = daily_df.clone()
        quote_snapshot = quote_extra.clone() if quote_extra is not None else None

        def _run() -> None:
            try:
                self._flush_live_enriched(
                    daily_snapshot,
                    quote_snapshot,
                    asset_type=asset_type,
                    merge=merge,
                    _background=True,
                    _force_full=True,
                )
            finally:
                with self._enriched_rebuild_lock:
                    self._enriched_rebuild_running = False

        threading.Thread(
            target=_run,
            name="enriched-live-rebuild",
            daemon=True,
        ).start()
        logger.info("enriched 全量重建已转后台 (asset_type=%s)", asset_type)

    @staticmethod
    def _live_history_files(root: Path, today: date) -> tuple:
        # Daily storage uses date partitions. Probe only the existing 150-day
        # warmup horizon, so old years and today's repeated writes cost no scan.
        files = []
        for offset in range(150, 0, -1):
            folder = root / f"date={today - timedelta(days=offset)}"
            for path in sorted(folder.glob("*.parquet")):
                try:
                    stat = path.stat()
                except FileNotFoundError:
                    continue
                files.append((str(path), stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size, stat.st_ino))
        return tuple(files)

    def _live_asset_history(
        self, asset_type: str, today: date, columns: list[str],
    ) -> pl.DataFrame | None:
        root = self._repo.store.data_dir / f"kline_{asset_type}_daily"
        files = self._live_history_files(root, today)
        if not files:
            self._live_history_cache.pop(asset_type, None)
            return None  # Preserve the original empty-history fallback.
        key = (str(root), today, tuple(columns), files)
        cached = self._live_history_cache.get(asset_type)
        if cached is not None and cached[0] == key:
            return cached[1]
        frame = guarded_collect(
            scan_daily_parquet([entry[0] for entry in files], glob=False)
            .select(columns)
            .filter((pl.col("date") >= today - timedelta(days=150)) & (pl.col("date") != today))
            .sort(["symbol", "date"]),
            priority="background",
        )
        # A bounded immutable input cache only: formulas, adjustment factors and
        # signals are still evaluated on each tick by the original pipeline.
        self._live_history_cache.pop(asset_type, None)
        if frame.estimated_size() <= 64 * 1024**2 and files == self._live_history_files(root, today):
            self._live_history_cache[asset_type] = (key, frame)
        return frame

    def _flush_live_enriched(
        self,
        daily_df: pl.DataFrame,
        quote_extra: pl.DataFrame = None,
        asset_type: str = "stock",
        merge: bool = True,
        *,
        _background: bool = False,
        _force_full: bool = False,
    ) -> None:
        """增量计算今天的 enriched: 用昨天的递推状态 + 今天 OHLCV → 只算今天 5500 行。

        quote_extra: API 直接提供的补充字段 (prev_close, change_pct 等),
                     不写 daily, 直接传给 compute_enriched_today 避免重复计算。

        merge 默认 True (按 symbol 合并写): 单轮行情只要部分标的拉取失败,
        daily_df/enriched_today 就会少于全市场; 覆盖写会把其余标的当天分区
        整行删掉 (2026-10-19 收盘最终同步只拿到 2837 只, 分区从 5563 缩到
        2837)。合并写保留旧行, 单轮残缺只影响当轮自己那几只。
        """
        try:
            today = cn_today()
            t0 = time.perf_counter()

            # ---- 尝试增量路径 ----
            if asset_type == "stock":
                peek_live_agg = getattr(self._repo, "peek_live_agg", None)
                live_agg = peek_live_agg() if callable(peek_live_agg) else self._repo.get_live_agg()
            else:
                live_agg = pl.DataFrame()
            if asset_type == "stock":
                peek_enriched_latest = getattr(self._repo, "peek_enriched_latest", None)
                if callable(peek_enriched_latest):
                    prev_enriched, prev_date = peek_enriched_latest()
                else:
                    prev_enriched, prev_date = self._repo.get_enriched_latest()
            else:
                prev_enriched, prev_date = self._repo.get_enriched_latest_asset(asset_type)

            use_incremental = (
                not _force_full
                and
                asset_type == "stock"
                and not live_agg.is_empty()
                and not prev_enriched.is_empty()
                and prev_date is not None
            )

            if use_incremental:
                from app.indicators.pipeline import compute_enriched_today
                from app.market_time import trading_minutes_elapsed, trading_minutes_elapsed_from_ts
                instruments = self._repo.get_instruments()
                # 竞价结果在盘后管道从 quote_ticks 一次性附着；盘中热路径
                # 不扫描数百万条事实文件，动态竞价由 auction replay 直接读
                # quote_ticks，避免每轮实时行情重复做全市场磁盘扫描。
                today_ohlcv = daily_df
                if quote_extra is not None and not quote_extra.is_empty():
                    today_ohlcv = today_ohlcv.join(quote_extra, on="symbol", how="left")
                # 量比时间折算: 优先用行情 quote_ts (真实成交时间), 缺失则兜底服务端时间
                elapsed_minutes: float | None = None
                if "quote_ts" in daily_df.columns and not daily_df.is_empty():
                    valid_ts = daily_df["quote_ts"].drop_nulls()
                    if not valid_ts.is_empty():
                        elapsed_minutes = trading_minutes_elapsed_from_ts(valid_ts.median())
                if elapsed_minutes is None:
                    elapsed_minutes = trading_minutes_elapsed()
                enriched_today = compute_enriched_today(
                    live_agg=live_agg,
                    prev_enriched=prev_enriched,
                    today_ohlcv=today_ohlcv,
                    instruments=instruments,
                    elapsed_minutes=elapsed_minutes,
                )
                if enriched_today.is_empty():
                    logger.warning("增量计算结果为空, 回退到全量计算")
                    use_incremental = False

            # 全量重建转后台是本地 single-flight 优化(股票全市场体量才值得);
            # ETF/指数没有 live_agg, 每轮本就走同步全量回退, 不能被转后台吞掉
            # (上游契约: 同一轮内完成 flush)。
            if (
                not use_incremental
                and not _background
                and asset_type == "stock"
                and not _has_enriched_history(self._repo, asset_type)
            ):
                self._schedule_full_enriched_rebuild(
                    daily_df,
                    quote_extra,
                    asset_type=asset_type,
                    merge=merge,
                )
                return

            # ---- 全量回退路径 ----
            if not use_incremental:
                if asset_type == "stock" and getattr(self._repo, "enriched_warming", False):
                    logger.info("enriched 后台预热中, 跳过本轮实时全量计算")
                    return

                from datetime import timedelta

                from app.indicators.pipeline import compute_enriched
                from app.repository import _live_agg_window_start

                logger.info("enriched 全量计算 (live_agg=%s, 上次日期=%s)",
                            "ok" if not live_agg.is_empty() else "空", prev_date)

                cutoff = today - timedelta(days=90)
                table = {"etf": "kline_etf_daily", "index": "kline_index_daily"}.get(asset_type, "kline_daily")
                daily_dir = self._repo.store.data_dir / table
                # 只按需要的日期分区拼文件列表, 不要 "**/*.parquet" 全量 glob。
                # kline_index_daily 有近 2900 个 date= 分区(2015 至今), 而这里
                # 每次只需要最近 90 天 + 60 天暖机; 全量 glob 让每轮为 4 只指数
                # 付 1.7s 的文件枚举成本(实测 enriched 全量 4 只 = 1749ms)。
                hist_paths: list[str] = []
                cursor = cutoff - timedelta(days=60)
                while cursor < today:
                    part_dir = daily_dir / f"date={cursor.isoformat()}"
                    if part_dir.is_dir():
                        hist_paths.extend(str(p) for p in part_dir.glob("*.parquet"))
                    cursor += timedelta(days=1)
                # 分区命名与预期不符时回退到全量 glob, 保持兼容; parquet_glob 负责
                # Windows 上目录名大小写/Unicode 的转义。
                hist_source = hist_paths if hist_paths else parquet_glob(daily_dir)
                ohlcv_cols = ["symbol", "date", "open", "high", "low", "close", "volume", "amount", "quote_ts"]
                # ETF/指数没有股票的 live_agg, 复用不含当日的历史输入,
                # 避免每轮为少量指数重扫全指数历史; 当日价格仍逐轮重算。
                asset_hist = (
                    self._live_asset_history(asset_type, today, ohlcv_cols)
                    if asset_type in {"etf", "index"} else None
                )
                daily_ohlcv = daily_df.select([c for c in ohlcv_cols if c in daily_df.columns])
                if daily_ohlcv.is_empty() or "symbol" not in daily_ohlcv.columns:
                    return

                # 全量回退按 symbol 分批, 避免一次物化 90 日 × 全市场形成内存尖峰。
                symbols = daily_ohlcv["symbol"].unique().sort().to_list()
                batch_size = 512
                factor_dir = {"stock": "adj_factor", "etf": "adj_factor_etf"}.get(asset_type)
                factor_path = self._repo.store.data_dir / factor_dir / "all.parquet" if factor_dir else None
                factors = pl.DataFrame()
                if factor_path and factor_path.exists():
                    try:
                        factors = pl.read_parquet(factor_path, glob=False)
                    except Exception as e:  # noqa: BLE001
                        # fail-visible: 复权因子读失败继续算会让本轮 enriched 以
                        # 不复权口径落盘并进缓存, 后续增量轮以此为基准 — 必须留痕
                        logger.warning(
                            "%s 复权因子读取失败, 本轮 enriched 退化为不复权口径: %s",
                            asset_type, e,
                        )

                instruments = self._repo.get_instruments() if asset_type == "stock" else None

                today_parts: list[pl.DataFrame] = []
                # 命中历史输入缓存时直接复用, 否则按 date= 分区拼路径扫描。
                hist_lf = (
                    asset_hist.lazy() if asset_hist is not None
                    else scan_daily_parquet(hist_source)
                ).filter(
                    # 多读一段自然日, 再按交易日计数确定窗口起点
                    # (长假前后 90 个自然日不足 60 个交易日)
                    (pl.col("date") >= cutoff - timedelta(days=60)) & (pl.col("date") != today)
                )
                hist_schema = set(hist_lf.collect_schema().names())
                hist_cols = [c for c in ohlcv_cols if c in hist_schema]
                if not hist_cols:
                    return
                hist_lf = hist_lf.select(hist_cols)
                # 交易日口径定位窗口起点: 窗口不满 60 个交易日时 rolling_mean(60)/
                # shift(60) 会让 ETF/指数盘中 MA60、60 日极值、60 日动量为空。
                hist_dates = hist_lf.select("date").unique().collect(engine="streaming")["date"]
                window_start = _live_agg_window_start(hist_dates, today, cutoff)
                hist_lf = hist_lf.filter(pl.col("date") >= window_start)

                for offset in range(0, len(symbols), batch_size):
                    batch = symbols[offset:offset + batch_size]
                    hist_batch = (
                        hist_lf.filter(pl.col("symbol").is_in(batch))
                        .collect(engine="streaming")
                    )
                    daily_batch = daily_ohlcv.filter(pl.col("symbol").is_in(batch))
                    full_batch = pl.concat(
                        [hist_batch, daily_batch], how="diagonal_relaxed"
                    ).sort(["symbol", "date"])
                    del hist_batch, daily_batch
                    if full_batch.is_empty():
                        continue
                    batch_factors = factors
                    if not factors.is_empty() and "symbol" in factors.columns:
                        batch_factors = factors.filter(pl.col("symbol").is_in(batch))
                    batch_instruments = instruments
                    if instruments is not None and not instruments.is_empty() and "symbol" in instruments.columns:
                        batch_instruments = instruments.filter(pl.col("symbol").is_in(batch))
                    enriched_batch = compute_enriched(
                        full_batch,
                        factors=batch_factors,
                        instruments=batch_instruments,
                        historical_shares=(
                            self._repo.get_historical_shares()
                            if asset_type == "stock"
                            else None
                        ),
                    )
                    if "close" in enriched_batch.columns:
                        # momentum_3d 不在指标全集里, 但 deviate_3d 需要; 多日帧上 shift 补算。
                        enriched_batch = enriched_batch.sort(["symbol", "date"]).with_columns(
                            (pl.col("close") / pl.col("close").shift(3).over("symbol") - 1).alias("momentum_3d")
                        )
                    del full_batch
                    today_batch = enriched_batch.filter(pl.col("date") == today)
                    del enriched_batch
                    if not today_batch.is_empty():
                        today_parts.append(today_batch)

                if not today_parts:
                    return
                enriched_today = pl.concat(today_parts, how="diagonal_relaxed")
                del today_parts

            if enriched_today.is_empty():
                return

            # 异动偏离列: 盘中路径不经过 _refresh_enriched 冷刷新,
            # 需在此附着 (基准 = 历史帧 + 指数实时外推), 否则盘中异动列表为空
            if asset_type == "stock":
                from app.indicators.pipeline import attach_deviation_columns_today
                try:
                    index_quotes = self.get_index_quotes()
                except Exception:
                    index_quotes = None
                enriched_today = attach_deviation_columns_today(
                    enriched_today, self._repo.store.data_dir, index_quotes
                )

            # ---- 写盘 + 更新缓存 ----
            if merge:
                self._repo.merge_live_enriched_asset(asset_type, enriched_today)
            else:
                self._repo.flush_live_enriched_asset(asset_type, enriched_today)

            elapsed = time.perf_counter() - t0
            mode_label = "增量" if use_incremental else "全量"
            logger.info("enriched %s: %d 只, %s, 耗时 %.0fms",
                        mode_label, len(enriched_today), today, elapsed * 1000)
        except Exception as e:
            logger.warning("enriched 计算失败: %s", e)
