"""四度空间 · TPO 市场轮廓（Market Profile）—— 外部后端扩展。

数据来源：本地分钟 K，以及宿主可选的只读分钟能力（按已配置的分钟源取数）。
计算口径：
  - 段（TPO letter）：默认 30 分钟一段，A 股 4 小时 → A..H 共 8 段；
    9:25 集合竞价若存在并入 A 段，午休 11:30-13:00 断开，13:00 起继续编号。
  - 价格档：以 0.01 元为基准自适应，目标约 40 档（低价股/高价股自动放大档位）。
  - TPO 计数：同一段内同一价格档只记 1 个字母（时间机会口径，不是成交量）。
  - 价值区 VA：从 POC 向两侧按相邻档 TPO 比较逐档并入，直至覆盖 70% 总 TPO。
  - 形态：b / D / p（Steidlmayer 市场轮廓形态）+ 双峰检测。

只读：不写任何文件，不进入 enriched 流水线；历史/回放只读本地，当日可按需更新。
"""

from __future__ import annotations

import logging
import math
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import polars as pl
from fastapi import APIRouter, HTTPException, Query

from app.extensions import BACKEND_EXTENSION_API_VERSION
from app.services.symbols import normalize_symbol

EXTENSION_ID = "market.profile"
EXTENSION_API_VERSION = BACKEND_EXTENSION_API_VERSION

_MINUTE_DIRNAME = "kline_minute"
_ETF_MINUTE_DIRNAME = "kline_etf_minute"
_MINUTE_COLUMNS = ("symbol", "datetime", "open", "high", "low", "close", "volume", "amount")
_SEG_LETTERS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"

_DATA_DIR: Path | None = None
_MINUTE_READER: Any | None = None
_DATES_CACHE: tuple[float, list[str]] | None = None
_DATES_TTL = 60.0

# 北京时间固定偏移(不依赖 tzdata, Windows 上 zoneinfo 可能缺数据库)
_CN_TZ = timezone(timedelta(hours=8))
_SESSION_AM = (9 * 60 + 30, 11 * 60 + 30)
_SESSION_PM = (13 * 60, 15 * 60)
logger = logging.getLogger(__name__)


def startup(context) -> None:
    """保存数据目录；核心数据层初始化完成后调用。"""
    global _DATA_DIR, _DATES_CACHE, _MINUTE_READER
    _DATA_DIR = Path(context.data_dir)
    _DATES_CACHE = None
    _MINUTE_READER = getattr(context, "minute_reader", None)


# ── 数据访问 ────────────────────────────────────────────────

def now_cn() -> datetime:
    return datetime.now(_CN_TZ)


def market_phase(now: datetime | None = None) -> dict[str, Any]:
    """连续竞价时段判定(工作日 09:30-11:30 / 13:00-15:00)。节假日无法识别, 由数据新鲜度兜底。"""
    now = now or now_cn()
    if now.weekday() >= 5:
        return {"phase": "weekend", "open": False, "seq": None}
    m = now.hour * 60 + now.minute
    if m < _SESSION_AM[0]:
        return {"phase": "pre_open", "open": False, "seq": None}
    if m < _SESSION_AM[1]:
        return {"phase": "morning", "open": True, "seq": m - _SESSION_AM[0]}
    if m < _SESSION_PM[0]:
        return {"phase": "lunch_break", "open": False, "seq": None}
    if m < _SESSION_PM[1]:
        return {"phase": "afternoon", "open": True, "seq": 120 + (m - _SESSION_PM[0])}
    return {"phase": "closed", "open": False, "seq": None}


def _seq_done(phase: str, now: datetime) -> int:
    """到当前时刻为止走完的分钟序号(0..240)。"""
    m = now.hour * 60 + now.minute
    if phase == "morning":
        return m - _SESSION_AM[0]
    if phase == "lunch_break":
        return 120
    if phase == "afternoon":
        return 120 + (m - _SESSION_PM[0])
    if phase == "closed":
        return 240
    return 0


def build_live(
    df: pl.DataFrame,
    day: str,
    seg_minutes: int,
    n_seg: int,
    *,
    replay_at: str | None = None,
) -> dict[str, Any]:
    """实时/回放上下文: 数据新鲜度、进行中的段、轮廓是否已定型。"""
    now = now_cn()
    if replay_at:
        phase_info = {"phase": "replay", "open": False, "seq": None}
        ref = datetime.strptime(f"{day} {replay_at}", "%Y-%m-%d %H:%M").replace(tzinfo=_CN_TZ)
        minutes = ref.hour * 60 + ref.minute
        seq_done = min(max(minutes - _SESSION_AM[0], 0), 120)
        seq_done += min(max(minutes - _SESSION_PM[0], 0), 120)
    else:
        if day < now.date().isoformat():
            phase_info = {"phase": "closed", "open": False, "seq": None}
        elif day > now.date().isoformat():
            phase_info = {"phase": "pre_open", "open": False, "seq": None}
        else:
            phase_info = market_phase(now)
        seq_done = _seq_done(phase_info["phase"], now)

    last_dt = df["datetime"][-1]
    stale = (now.replace(tzinfo=None) - last_dt).total_seconds() if not replay_at else 0.0

    cur_seg = min(seq_done // seg_minutes, n_seg - 1) if seq_done < 240 else n_seg - 1
    seg_elapsed = seq_done - cur_seg * seg_minutes if seq_done < 240 else seg_minutes
    closed_segments = min(seq_done // seg_minutes, n_seg)

    is_today = day == now.date().isoformat()
    provisional = bool(replay_at) or (
        is_today and phase_info["phase"] not in ("closed", "weekend")
    )

    return {
        "phase": phase_info["phase"],
        "market_open": bool(phase_info["open"]),
        "now": now.strftime("%Y-%m-%d %H:%M:%S"),
        "as_of": last_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "stale_seconds": round(stale, 1),
        "current_segment": cur_seg,
        "current_segment_label": _seg_label(cur_seg, seg_minutes),
        "segment_elapsed_minutes": int(seg_elapsed),
        "segment_minutes": seg_minutes,
        "closed_segments": int(closed_segments),
        "provisional": provisional,
        "replay_at": replay_at,
    }


def _minute_root() -> Path:
    if _DATA_DIR is None:
        raise HTTPException(status_code=503, detail="扩展尚未完成初始化（缺少 data_dir）")
    return _DATA_DIR / _MINUTE_DIRNAME


def available_dates(limit: int = 300) -> list[str]:
    """本地分钟 K 已有数据的交易日，按倒序返回。"""
    global _DATES_CACHE
    now = time.time()
    if _DATES_CACHE and _DATES_CACHE[0] > now:
        return _DATES_CACHE[1][:limit]
    found: set[str] = set()
    try:
        data_dir = _minute_root().parent
        roots = [data_dir / name for name in (_MINUTE_DIRNAME, _ETF_MINUTE_DIRNAME)]
        roots.append(data_dir / "research" / "index_minute")
        for root in roots:
            if not root.is_dir():
                continue
            for d in root.iterdir():
                if not d.is_dir() or not d.name.startswith("date="):
                    continue
                if re.fullmatch(r"\d{4}-\d{2}-\d{2}", d.name[5:]) and any(d.glob("*.parquet")):
                    found.add(d.name[5:])
        for symbol in INDEX_SYMBOLS:
            path = data_dir / "research" / "index_minute_30m" / f"{symbol}.parquet"
            if not path.is_file():
                continue
            try:
                days = (
                    pl.scan_parquet(path)
                    .select(pl.col("datetime").dt.date().cast(pl.Utf8).unique())
                    .collect()["datetime"].drop_nulls().to_list()
                )
                found.update(days)
            except (pl.exceptions.PolarsError, OSError):
                continue
    except HTTPException:
        raise
    except OSError as exc:
        raise HTTPException(status_code=503, detail="无法读取本地分钟数据目录，请检查访问权限") from exc
    dates = sorted(found, reverse=True)
    _DATES_CACHE = (now + _DATES_TTL, dates)
    return dates[:limit]


def _partition_file(date_str: str, dirname: str = _MINUTE_DIRNAME) -> Path | None:
    folder = _minute_root().parent / dirname / f"date={date_str}"
    if not folder.is_dir():
        return None
    files = sorted(folder.glob("*.parquet"))
    return files[0] if files else None


def _read_symbol(path: Path, symbol: str) -> pl.DataFrame:
    return (
        pl.scan_parquet(str(path))
        .filter(pl.col("symbol") == symbol)
        .select(list(_MINUTE_COLUMNS))
        .collect()
    )


INDEX_SYMBOLS = ("000001.SH", "399001.SZ", "399006.SZ")


def _index_dir(*parts: str) -> Path:
    return _DATA_DIR.joinpath("research", *parts) if _DATA_DIR else Path()


def _normalize_index_frame(df: pl.DataFrame, symbol: str, date_str: str) -> pl.DataFrame:
    """单标的研究文件可省略 symbol；已有身份字段时必须校验，不能覆盖改名。"""
    if not {"datetime", "high", "low", "close"}.issubset(df.columns):
        raise ValueError("指数分钟文件缺少必要的时间或价格字段")
    df = df.filter(pl.col("datetime").dt.date().cast(pl.Utf8) == date_str)
    if "symbol" in df.columns:
        df = df.filter(pl.col("symbol") == symbol)
    else:
        df = df.with_columns(pl.lit(symbol).alias("symbol"))
    if df.is_empty():
        raise ValueError("指数分钟文件没有所选日期和标的的数据")
    if "open" not in df.columns:
        df = df.with_columns(pl.col("close").alias("open"))
    return df.sort("datetime")


def load_index_minute(symbol: str, date_str: str) -> tuple[pl.DataFrame, str]:
    """指数分钟：优先 1 分钟（research/index_minute），回退 30 分钟（research/index_minute_30m）。"""
    f1 = _index_dir("index_minute") / f"date={date_str}" / f"{symbol}.parquet"
    if f1.exists():
        try:
            return _normalize_index_frame(pl.read_parquet(f1), symbol, date_str), "index_1m"
        except Exception:  # noqa: BLE001
            pass
    f30 = _index_dir("index_minute_30m") / f"{symbol}.parquet"
    if f30.exists():
        try:
            return _normalize_index_frame(pl.read_parquet(f30), symbol, date_str), "index_30m"
        except Exception:  # noqa: BLE001
            pass
    raise HTTPException(
        status_code=404,
        detail=(
            f"{date_str} 没有 {symbol} 的指数分钟数据。"
            "请检查本地 research/index_minute 或 index_minute_30m 的采集覆盖；扩展不会自动补抓。"
        ),
    )


def _load_minute_with_source(symbol: str, date_str: str) -> tuple[pl.DataFrame, str]:
    """保留主库的查找顺序，并返回实际命中的目录，避免把 ETF 标为股票。"""
    for dirname in (_MINUTE_DIRNAME, _ETF_MINUTE_DIRNAME):
        path = _partition_file(date_str, dirname)
        if path is None:
            continue
        df = _read_symbol(path, symbol)
        if not df.is_empty():
            return df.sort("datetime"), dirname
    raise HTTPException(
        status_code=404,
        detail=f"{date_str} 没有 {symbol} 的本地分钟 K（股票查 kline_minute，ETF 查 kline_etf_minute）",
    )


def load_minute(symbol: str, date_str: str) -> pl.DataFrame:
    """股票查 kline_minute，ETF 查 kline_etf_minute。"""
    return _load_minute_with_source(symbol, date_str)[0]


def load_minute_ex(symbol: str, date_str: str) -> tuple[pl.DataFrame, str]:
    """统一入口：指数走 research 目录，股票/ETF 走主库；同时返回数据来源标签。"""
    if symbol in INDEX_SYMBOLS:
        return load_index_minute(symbol, date_str)
    return _load_minute_with_source(symbol, date_str)


def _profile_minutes(symbol: str, day: str, refresh: bool) -> tuple[pl.DataFrame, str, dict[str, str]]:
    state = {"status": "local"}
    now = now_cn()
    phase = market_phase(now)["phase"]
    eligible = day == now.date().isoformat() and phase in {
        "morning", "lunch_break", "afternoon", "closed",
    }
    if refresh and eligible:
        if _MINUTE_READER is None:
            state = {"status": "unsupported", "message": "宿主未提供实时分钟能力，显示本地数据"}
        else:
            try:
                snapshot = _MINUTE_READER.read_minute(symbol, datetime.strptime(day, "%Y-%m-%d").date())
                if snapshot.asset_type not in {"stock", "etf", "index"}:
                    raise ValueError("实时分钟资产类型无效")
                frame = snapshot.frame
                if not isinstance(frame, pl.DataFrame) or not set(_MINUTE_COLUMNS).issubset(frame.columns):
                    raise ValueError("实时分钟缺少标准字段")
                dtype = frame.schema["datetime"]
                if not isinstance(dtype, pl.Datetime) or dtype.time_zone is not None:
                    raise ValueError("实时分钟必须使用北京墙上时间")
                frame = frame.filter(
                    (pl.col("symbol") == symbol)
                    & (pl.col("datetime").dt.date().cast(pl.Utf8) == day)
                ).sort("datetime")
                if frame.is_empty():
                    raise ValueError("实时分钟身份或日期不匹配")
                return frame, f"{snapshot.asset_type}_live_1m", {"status": "live"}
            except Exception as exc:  # noqa: BLE001 -- 可选数据能力失败时明确降级，不泄露源配置。
                logger.warning("实时分钟更新失败 %s (%s)", symbol, type(exc).__name__)
                state = {"status": "failed", "message": "实时分钟更新失败，显示本地缓存"}
    try:
        frame, source = load_minute_ex(symbol, day)
    except HTTPException:
        if state["status"] in {"failed", "unsupported"}:
            raise HTTPException(status_code=503, detail="实时分钟暂不可用，且没有该标的的本地缓存") from None
        raise
    return frame, source, state


# ── 计算 ────────────────────────────────────────────────────

def _segment_expr(seg_minutes: int, *, close_stamped: bool = False) -> pl.Expr:
    """分钟序号：09:30=0 … 11:30=119，13:00=120 … 15:00=239（含竞价并入 0）。

    注意 dt.hour()/dt.minute() 是 Int8，直接 ×60 会溢出（15:00 → 900 > 127），
    必须先 cast 到 Int32。
    """
    minutes = (
        pl.col("datetime").dt.hour().cast(pl.Int32) * 60
        + pl.col("datetime").dt.minute().cast(pl.Int32)
    )
    if close_stamped:
        minutes = minutes - 1
    seq = (
        pl.when(minutes < 720)
        .then((minutes - 570).clip(0, 119))
        .otherwise(minutes - 780 + 120)
    )
    return seq.clip(0, 239)


def _pick_step(low: float, high: float, target_bins: int = 40) -> float:
    """按价格跨度选一个“好看”的档位宽度（0.01 的 1/2/5/10/… 倍）。"""
    span = float(high) - float(low)
    if not (span > 0):
        return 0.01
    raw = span / max(target_bins, 5)
    for mult in (1, 2, 5, 10, 20, 25, 50, 100, 200, 250, 500, 1000):
        step = round(mult * 0.01, 4)
        if step >= raw:
            return step
    return 10.0


def _seg_label(seg: int, seg_minutes: int) -> str:
    if seg_minutes >= 30:
        return _SEG_LETTERS[seg] if seg < len(_SEG_LETTERS) else f"{seg + 1}"
    return f"{seg + 1:02d}"


def _shape(prices: list[float], counts: list[int], poc_i: int) -> str:
    """按 TPO 密集区近似分类：b（下部）/ D（中部）/ p（上部）/ double（双峰）。"""
    n = len(counts)
    if n < 5:
        return "D"
    top = max(counts)
    peaks = [
        i for i in range(1, n - 1)
        if counts[i] >= counts[i - 1] and counts[i] > counts[i + 1] and counts[i] >= max(2, top * 0.35)
    ]
    best: tuple[float, int, int, int] | None = None
    for a in range(len(peaks)):
        for b in range(a + 1, len(peaks)):
            i, j = peaks[a], peaks[b]
            if j - i < 3:
                continue
            valley = min(counts[i : j + 1])
            score = min(counts[i], counts[j]) - valley
            if best is None or score > best[0]:
                best = (score, i, j, valley)
    if best is not None:
        score, i, j, valley = best
        if score >= 2 and valley <= 0.8 * min(counts[i], counts[j]):
            return "double"
    if poc_i <= max(0, int(n * 0.25) - 1):
        return "b"
    if poc_i >= min(n - 1, int(n * 0.75)):
        return "p"
    return "D"


def compute_profile(
    df: pl.DataFrame,
    seg_minutes: int = 30,
    step: float | None = None,
    *,
    rows_as_segments: bool = False,
) -> dict[str, Any]:
    """核心：单标的单日 TPO 轮廓。纯计算，无 IO。

    rows_as_segments=True 表示 K 线以周期结束时刻标记（如 30 分钟指数数据）。
    按实际时间归段，缺失某根 K 时不会把后续时段向前挤。
    """
    seg_minutes = max(1, min(int(seg_minutes or 30), 240))
    df = df.sort("datetime")
    n_seg = math.ceil(240 / seg_minutes)
    df = df.with_columns([
        _segment_expr(seg_minutes, close_stamped=rows_as_segments).alias("_seq"),
    ])
    df = df.with_columns([(pl.col("_seq") // seg_minutes).clip(0, n_seg - 1).alias("_seg")])

    low = float(df["low"].min())
    high = float(df["high"].max())
    if not (high > 0 and low > 0):
        raise HTTPException(status_code=422, detail="分钟 K 价格非法")
    step = float(step) if step is not None else _pick_step(low, high)
    if not math.isfinite(step) or step <= 0:
        raise HTTPException(status_code=422, detail="价格档宽必须是大于 0 的有限数值")
    lower, upper = low / step, high / step
    if not all(math.isfinite(v) and abs(v) < 2**63 - 1 for v in (lower, upper)):
        raise HTTPException(status_code=422, detail="价格档宽过小，无法安全计算")
    first_bin = math.floor(lower + 1e-6)
    last_bin = math.ceil(upper - 1e-6)
    levels = last_bin - first_bin + 1
    if levels > 4000:
        raise HTTPException(status_code=422, detail="价格档过密，请增大档宽（最多 4000 档）")

    cells = (
        df.with_columns([
            (pl.col("low") / step + 1e-6).floor().cast(pl.Int64).alias("_b0"),
            (pl.col("high") / step - 1e-6).ceil().cast(pl.Int64).alias("_b1"),
        ])
        .with_columns([
            (pl.col("_b1") - pl.col("_b0") + 1).clip(1, 4000).alias("_nb"),
        ])
        .with_columns([pl.int_ranges(pl.col("_b0"), pl.col("_b1") + 1).alias("_b")])
        .explode("_b")
    )

    # TPO：同段同档只记一个字母
    tpo = (
        cells.unique(subset=["_b", "_seg"])
        .group_by("_b")
        .agg([
            pl.len().alias("tpo"),
            pl.col("_seg").sort().alias("segs"),
        ])
    )
    # 成交量按覆盖档数均摊，避免一根长实体 K 被重复放大
    vol = cells.group_by("_b").agg((pl.col("volume") / pl.col("_nb")).sum().alias("vol"))
    # 保留未触及的价格档；否则 VA 会跨越价格空档，错误比较远处的密集峰。
    grid = pl.DataFrame({"_b": range(first_bin, last_bin + 1)}, schema={"_b": pl.Int64})
    prof = grid.join(tpo.join(vol, on="_b"), on="_b", how="left").sort("_b")

    prices = [round(int(b) * step, 3) for b in prof["_b"].to_list()]
    counts = [int(c or 0) for c in prof["tpo"].to_list()]
    vols = [float(v or 0.0) for v in prof["vol"].to_list()]
    segs_list = [list(s) if s is not None else [] for s in prof["segs"].to_list()]
    total = sum(counts)
    if total <= 0 or not prices:
        raise HTTPException(status_code=422, detail="TPO 轮廓为空")

    poc_i = max(range(len(counts)), key=lambda i: (counts[i], -abs(i - len(counts) // 2)))
    acc = counts[poc_i]
    lo_i = hi_i = poc_i
    target = total * 0.7
    while acc < target and (lo_i > 0 or hi_i < len(counts) - 1):
        up = counts[hi_i + 1] if hi_i < len(counts) - 1 else -1
        dn = counts[lo_i - 1] if lo_i > 0 else -1
        if up >= dn:
            hi_i += 1
            acc += counts[hi_i]
        else:
            lo_i -= 1
            acc += counts[lo_i]

    ib_seg = max(1, 60 // seg_minutes)
    ib = df.filter(pl.col("_seg") < ib_seg)
    ib_high = float(ib["high"].max()) if ib.height else high
    ib_low = float(ib["low"].min()) if ib.height else low

    close = float(df["close"][-1])
    open_ = float(df["open"][0])
    vah = prices[hi_i]
    val = prices[lo_i]
    if close > vah:
        va_pos = "above"
    elif close < val:
        va_pos = "below"
    else:
        va_pos = "inside"

    rows = []
    for i, price in enumerate(prices):
        rows.append({
            "price": price,
            "tpo": counts[i],
            "vol": round(vols[i], 2),
            "letters": "".join(_seg_label(s, seg_minutes) for s in segs_list[i]),
            "segs": [int(s) for s in segs_list[i]],
            "in_va": val <= price <= vah,
        })

    return {
        "symbol": str(df["symbol"][0]),
        "date": df["datetime"][0].date().isoformat(),
        "segment_minutes": seg_minutes,
        "segments": n_seg,
        "step": step,
        "bars": df.height,
        "bars_expected": 240,
        "total_tpo": total,
        "profile": rows,
        "poc": prices[poc_i],
        "poc_tpo": counts[poc_i],
        "vah": vah,
        "val": val,
        "va_ratio": round(acc / total, 4),
        "ib": {"high": round(ib_high, 3), "low": round(ib_low, 3)},
        "open": round(open_, 3),
        "close": round(close, 3),
        "high": round(high, 3),
        "low": round(low, 3),
        "range_pct": round((high - low) / open_ * 100, 2) if open_ else None,
        "va_position": va_pos,
        "shape": _shape(prices, counts, poc_i),
        "letters_legend": [
            {"seg": i, "label": _seg_label(i, seg_minutes)} for i in range(n_seg)
        ],
    }


def _previous_date(date_str: str, symbol: str, lookback: int = 8) -> str | None:
    if symbol in INDEX_SYMBOLS:
        root = _index_dir("index_minute")
        if root.is_dir():
            for d in sorted(root.glob("date=*"), reverse=True):
                day = d.name[5:]
                if day < date_str and (d / f"{symbol}.parquet").exists():
                    return day
        f30 = _index_dir("index_minute_30m") / f"{symbol}.parquet"
        if f30.exists():
            try:
                days = (
                    pl.read_parquet(f30, columns=["datetime"])
                    .select(pl.col("datetime").dt.date().cast(pl.Utf8).alias("d"))
                    .unique().sort("d", descending=True)["d"].to_list()
                )
                for day in days:
                    if day < date_str:
                        return day
            except Exception:  # noqa: BLE001
                pass
        return None
    dates = available_dates()
    tried = 0
    for d in dates:
        if d >= date_str:
            continue
        tried += 1
        if tried > lookback:
            break
        for dirname in (_MINUTE_DIRNAME, _ETF_MINUTE_DIRNAME):
            path = _partition_file(d, dirname)
            if path is None:
                continue
            hit = (
                pl.scan_parquet(str(path))
                .filter(pl.col("symbol") == symbol)
                .select(pl.len())
                .collect()
                .item()
            )
            if hit:
                return d
    return None


def _settle_symbol(raw: str) -> str:
    s = normalize_symbol(raw)
    if not s:
        raise HTTPException(status_code=422, detail="symbol 不能为空")
    return s


# ── 路由 ────────────────────────────────────────────────────

def setup(registrar) -> None:
    router = APIRouter(prefix=f"/api/extensions/{EXTENSION_ID}")

    @router.get("/meta")
    def meta() -> dict[str, Any]:
        dates = available_dates()
        now = now_cn()
        return {
            "ready": _DATA_DIR is not None,
            "extension_id": EXTENSION_ID,
            "dates": dates,
            "latest": dates[0] if dates else None,
            "earliest": dates[-1] if dates else None,
            "count": len(dates),
            "today": now.date().isoformat(),
            "market_phase": market_phase(now)["phase"],
            "live_minute_supported": _MINUTE_READER is not None,
            "segment_options": [30, 15, 5],
            "index_symbols": [
                {"symbol": "000001.SH", "label": "上证指数"},
                {"symbol": "399001.SZ", "label": "深证成指"},
                {"symbol": "399006.SZ", "label": "创业板指"},
            ],
        }

    @router.get("/profile")
    def profile(
        symbol: str = Query(..., description="标的代码，如 000001.SZ"),
        date_str: str = Query("", alias="date", description="交易日 YYYY-MM-DD，空取最新"),
        segment: int = Query(30, description="TPO 段长（分钟）：30/15/5"),
        step: float | None = Query(
            None, gt=0, allow_inf_nan=False, description="价格档宽度，空则自适应",
        ),
        at: str | None = Query(None, description="盘中回放：只用到 HH:MM 为止的分钟 K"),
        refresh: bool = Query(False, alias="live", description="当日按需读取宿主分钟源，不写盘"),
    ) -> dict[str, Any]:
        if segment not in (30, 15, 5):
            raise HTTPException(status_code=422, detail="段长仅支持 30、15 或 5 分钟")
        sym = _settle_symbol(symbol)
        dates = available_dates()
        day = (date_str or (dates[0] if dates else (
            now_cn().date().isoformat() if refresh and _MINUTE_READER is not None else ""
        ))).strip()
        if not day:
            raise HTTPException(status_code=404, detail="本地没有分钟 K 数据（data/kline_minute 为空）")
        try:
            datetime.strptime(day, "%Y-%m-%d")
        except ValueError:
            raise HTTPException(status_code=422, detail=f"日期格式错误：{day}") from None

        df, data_source, refresh_state = _profile_minutes(sym, day, refresh and not at)
        # 周期由数据源契约决定；缺分钟不能把 1 分钟 K 误判成粗周期。
        bar_minutes = 30 if data_source == "index_30m" else 1
        rows_as_segments = bar_minutes >= max(segment, 30)
        effective_segment = bar_minutes if rows_as_segments else segment
        replay_at: str | None = None
        if at:
            try:
                if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", at.strip()):
                    raise ValueError
                hh, mm = [int(x) for x in at.strip().split(":")]
                target = hh * 60 + mm
            except (ValueError, AttributeError):
                raise HTTPException(status_code=422, detail=f"at 格式应为 HH:MM，收到：{at}") from None
            df = df.filter(
                (
                    pl.col("datetime").dt.hour().cast(pl.Int32) * 60
                    + pl.col("datetime").dt.minute().cast(pl.Int32)
                ) <= target
            )
            if df.is_empty():
                raise HTTPException(status_code=422, detail=f"回放到 {at} 时没有可用的分钟 K")
            replay_at = f"{hh:02d}:{mm:02d}"

        out = compute_profile(
            df, seg_minutes=effective_segment, step=step, rows_as_segments=rows_as_segments,
        )
        out["data_source"] = data_source
        out["refresh"] = refresh_state
        out["bar_minutes"] = bar_minutes
        if rows_as_segments:
            out["bars_expected"] = math.ceil(240 / bar_minutes)
        live = build_live(
            df, day, out["segment_minutes"], out["segments"], replay_at=replay_at,
        )
        out["live"] = live

        prev_day = _previous_date(day, sym)
        prev: dict[str, Any] | None = None
        if prev_day:
            try:
                prev_df, _prev_src = load_minute_ex(sym, prev_day)
                prev_bm = 30 if _prev_src == "index_30m" else 1
                prev_coarse = prev_bm >= max(segment, 30)
                prev = compute_profile(
                    prev_df, seg_minutes=prev_bm if prev_coarse else segment, step=step,
                    rows_as_segments=prev_coarse,
                )
            except HTTPException:
                prev = None
        if prev:
            out["previous"] = {
                "date": prev["date"],
                "poc": prev["poc"],
                "vah": prev["vah"],
                "val": prev["val"],
                "close": prev["close"],
                "poc_delta": round(out["poc"] - prev["poc"], 3),
                "value_migration": (
                    "上移" if out["poc"] > prev["poc"]
                    else ("下移" if out["poc"] < prev["poc"] else "持平")
                ),
                "open_outside_value": (
                    "开盘高于昨日价值区" if out["open"] > prev["vah"]
                    else ("开盘低于昨日价值区" if out["open"] < prev["val"] else "开盘在昨日价值区内")
                ),
                "va_overlap": _overlap_ratio(
                    (out["val"], out["vah"]), (prev["val"], prev["vah"]),
                ),
            }
        else:
            out["previous"] = None

        out["signals"] = build_signals(out, live)
        out["notes"] = _notes(out, live)
        return out

    @router.get("/dates")
    def dates_api() -> dict[str, Any]:
        dates = available_dates()
        return {"dates": dates, "latest": dates[0] if dates else None, "count": len(dates)}

    registrar.include_router(router)


def build_signals(profile: dict[str, Any], live: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """状态灯：只描述"价格相对某个参照位在什么位置"，不含任何动作语义。

    tone 仅表示方向上/下/持平，不表示该买或该卖。
    """
    live = live or {}
    prev = profile.get("previous") or {}
    close = float(profile.get("close") or 0.0)
    val = float(profile.get("val") or 0.0)
    vah = float(profile.get("vah") or 0.0)
    price_tag = "现价" if live.get("provisional") else "收盘"
    out: list[dict[str, Any]] = []

    # 1. 当日价值区位置
    pos = profile.get("va_position")
    out.append({
        "key": "today_va",
        "tone": {"above": "up", "below": "down"}.get(pos, "flat"),
        "label": {
            "above": "当日价值区上沿之外",
            "below": "当日价值区下沿之外",
        }.get(pos, "当日价值区之内"),
        "detail": f"{price_tag} {close:.2f}，VAL {val:.2f} / VAH {vah:.2f}",
    })

    # 2. 昨日价值区位置（隔夜跳空/价值区迁移）
    if prev.get("val") is not None and prev.get("vah") is not None:
        pv, pvh = float(prev["val"]), float(prev["vah"])
        if close > pvh:
            tone, label = "up", "站上昨日价值区上沿"
        elif close < pv:
            tone, label = "down", "失守昨日价值区下沿"
        else:
            tone, label = "flat", "在昨日价值区内"
        out.append({
            "key": "prev_va",
            "tone": tone,
            "label": label,
            "detail": f"昨日 VAL {pv:.2f} / VAH {pvh:.2f}（{prev.get('date', '')}）",
        })

    # 3. IB（前 60 分钟）位置；未定型时明确标注
    ib = profile.get("ib") or {}
    ib_low, ib_high = ib.get("low"), ib.get("high")
    if ib_low is not None and ib_high is not None:
        elapsed = int(live.get("closed_segments") or 0) * int(live.get("segment_minutes") or 30)
        ib_ready = elapsed >= 60 or live.get("phase") in (
            "lunch_break", "afternoon", "closed",
        ) or not live.get("provisional")
        if close > ib_high:
            tone, label = "up", "IB 上破"
        elif close < ib_low:
            tone, label = "down", "IB 下破"
        else:
            tone, label = "flat", "IB 区间内"
        suffix = "" if ib_ready else "（IB 未定型）"
        out.append({
            "key": "ib",
            "tone": tone if ib_ready else "muted",
            "label": f"{label}{suffix}",
            "detail": f"IB {float(ib_low):.2f} ~ {float(ib_high):.2f}"
                      + ("" if ib_ready else "，10:30 前仍在变动"),
        })

    # 4. POC 迁移
    if prev.get("poc") is not None:
        delta = round(float(profile.get("poc")) - float(prev["poc"]), 3)
        tone = "up" if delta > 0 else ("down" if delta < 0 else "flat")
        out.append({
            "key": "poc_migration",
            "tone": tone,
            "label": f"POC {'上移' if delta > 0 else '下移' if delta < 0 else '持平'}",
            "detail": f"{delta:+.2f}（昨日 {float(prev['poc']):.2f} → 今日 {float(profile.get('poc')):.2f}）",
        })

    # 5. 形态
    shape = profile.get("shape") or "D"
    shape_label = {"b": "b 形（控制点在下部）", "p": "p 形（控制点在上部）",
                   "double": "双峰（含 LVN）"}.get(shape, "D 形（均衡）")
    out.append({
        "key": "shape",
        "tone": "muted" if live.get("provisional") else "flat",
        "label": shape_label + ("（未定型）" if live.get("provisional") else ""),
        "detail": "按控制点位置与 TPO 峰值近似分类，不代表买卖方向",
    })
    return out


def _overlap_ratio(a: tuple[float, float], b: tuple[float, float]) -> float:
    lo = max(a[0], b[0])
    hi = min(a[1], b[1])
    if hi <= lo:
        return 0.0
    span = max(a[1] - a[0], 1e-9)
    return round((hi - lo) / span, 3)


def _notes(profile: dict[str, Any], live: dict[str, Any] | None = None) -> list[str]:
    """把形态与位置翻译成客观描述。"""
    out: list[str] = []
    live = live or {}
    provisional = bool(live.get("provisional"))
    shape_map = {
        "b": "b 形：控制点位于分布下部，属于低位密集形态的近似分类",
        "p": "p 形：控制点位于分布上部，属于高位密集形态的近似分类",
        "D": "D 形：控制点居中，属于中部均衡形态的近似分类",
        "double": "双峰：出现两个 TPO 密集峰，中间为时间机会稀疏区（LVN）",
    }
    shape_text = shape_map.get(profile.get("shape", "D"), "")
    if provisional and shape_text:
        shape_text = f"（未定型）{shape_text}"
    out.append(shape_text)
    pos = profile.get("va_position")
    pos_label = "现价" if provisional else "收盘"
    out.append({
        "above": f"{pos_label}位于价值区上方（收在 VA 之外）",
        "below": f"{pos_label}位于价值区下方（收在 VA 之外）",
        "inside": f"{pos_label}位于价值区内",
    }.get(pos, ""))
    bars = profile.get("bars") or 0
    if provisional and live.get("replay_at"):
        out.insert(
            0,
            f"盘中回放：只用到 {live['replay_at']} 为止的 {bars} 根分钟 K，"
            f"当前进行到第 {live['current_segment_label']} 段"
            f"（段内已走 {live['segment_elapsed_minutes']}/{live['segment_minutes']} 分钟），"
            "POC / 价值区尚未定型",
        )
    elif provisional and live.get("phase") == "pre_open":
        out.insert(0, "盘前参考轮廓：连续竞价尚未开始，POC / 价值区 / IB 均未定型")
    elif provisional:
        out.insert(
            0,
            f"盘中实时：已收盘 {live.get('closed_segments', 0)}/{profile.get('segments', 8)} 段，"
            f"当前 {live.get('current_segment_label', '')} 段进行中"
            f"（{live.get('segment_elapsed_minutes', 0)}/{live.get('segment_minutes', 30)} 分钟），"
            "POC / 价值区会随剩余时段移动，形态仅作参考",
        )
    elif bars < (expected := profile.get("bars_expected", 240)):
        out.append(f"当日 {profile.get('bar_minutes', 1)} 分钟 K 仅 {bars}/{expected} 根，可能是停牌、半日市或数据缺失")
    prev = profile.get("previous")
    if prev:
        out.append(f"对比上一交易日（{prev['date']}）：控制点{prev['value_migration']}，{prev['open_outside_value']}")
    return [n for n in out if n]
