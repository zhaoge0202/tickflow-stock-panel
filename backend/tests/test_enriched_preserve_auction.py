"""回归: 实时 enriched 写不得抹掉已附着的竞价事实列。

2026-11-03/04 实测: 盘后管道用 quote_ticks 附着 09:25 竞价后, 任意一次实时
enriched 写 (后端重启/手动刷新/自选 merge) 都会把 13 个 ``auction_*`` 列整行
覆盖成 null —— 实时帧算不出这些列。2026-11-23 更严重: 实时帧缺列导致分区
schema 从 28 列缩到 15 列, 只能重跑回补脚本才能恢复。

本测试锁住三条写路径的保留语义:
1. ``merge_live_enriched_asset`` 的 merge-upsert (按 symbol/dat 行覆盖);
2. ``flush_live_enriched_asset`` 的整分区覆写 (列级丢失);
3. ``append_enriched`` 的全量重算帧 (同样不带 auction_* 列)。
"""
from __future__ import annotations

from datetime import date

import polars as pl

from app.tickflow.repository import DataStore, KlineRepository

DAY = date(2026, 11, 3)


def _base_row(symbol: str, close: float) -> dict:
    return {
        "symbol": symbol,
        "date": DAY,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 1000.0,
        "amount": 10000.0,
        "quote_ts": 1762131600000,
    }


def _part_path(tmp_path, day: date = DAY):
    return tmp_path / "kline_daily_enriched" / f"date={day.isoformat()}" / "part.parquet"


def _seed_attached(repo: KlineRepository, tmp_path) -> None:
    """模拟盘后管道: 写入带竞价真值的完整分区。"""
    rows = []
    for symbol, price in (("000001.SZ", 12.34), ("000002.SZ", 8.5)):
        rows.append({
            **_base_row(symbol, price),
            "auction_result_price": price,
            "auction_result_volume": 8892.0,
            "auction_result_amount": 11070540.0,
            "auction_tick_count": 12,
        })
    repo.append_enriched(pl.DataFrame(rows))
    frame = pl.read_parquet(_part_path(tmp_path))
    assert frame["auction_result_price"].to_list() == [12.34, 8.5]


def test_merge_live_enriched_keeps_attached_auction(tmp_path):
    """实时 merge (算不出竞价) 不得把已附着竞价抹成 null。"""
    repo = KlineRepository(DataStore(tmp_path))
    _seed_attached(repo, tmp_path)

    # 实时帧: 只有行情列, 没有 auction_*
    live = pl.DataFrame([_base_row("000001.SZ", 12.40)])
    assert "auction_result_price" not in live.columns
    repo.merge_live_enriched_asset("stock", live)

    frame = pl.read_parquet(_part_path(tmp_path))
    got = {r["symbol"]: r for r in frame.to_dicts()}
    # 收盘价被实时值覆盖, 竞价事实保留
    assert got["000001.SZ"]["close"] == 12.40
    assert got["000001.SZ"]["auction_result_price"] == 12.34
    assert got["000001.SZ"]["auction_result_volume"] == 8892.0
    assert got["000002.SZ"]["auction_result_price"] == 8.5


def test_merge_live_enriched_overwrites_auction_when_provided(tmp_path):
    """入参带竞价值时按 normal 覆盖语义更新 (保留只对缺失列生效)。"""
    repo = KlineRepository(DataStore(tmp_path))
    _seed_attached(repo, tmp_path)

    live = pl.DataFrame([{
        **_base_row("000001.SZ", 12.40),
        "auction_result_price": 12.45,
        "auction_result_volume": 9000.0,
    }])
    repo.merge_live_enriched_asset("stock", live)

    frame = pl.read_parquet(_part_path(tmp_path))
    row = {r["symbol"]: r for r in frame.to_dicts()}["000001.SZ"]
    assert row["auction_result_price"] == 12.45
    assert row["auction_result_volume"] == 9000.0


def test_flush_live_enriched_keeps_missing_columns(tmp_path):
    """整分区覆写时入参缺列 (实时帧) 不得让 auction_* 整列消失。"""
    repo = KlineRepository(DataStore(tmp_path))
    _seed_attached(repo, tmp_path)

    live = pl.DataFrame([
        _base_row("000001.SZ", 12.40),
        _base_row("000002.SZ", 8.55),
    ])
    repo.flush_live_enriched(live)

    frame = pl.read_parquet(_part_path(tmp_path))
    assert "auction_result_price" in frame.columns, "覆写不得丢列"
    got = {r["symbol"]: r for r in frame.to_dicts()}
    assert got["000001.SZ"]["auction_result_price"] == 12.34
    assert got["000002.SZ"]["auction_result_price"] == 8.5


def test_append_enriched_recalc_frame_keeps_attached_auction(tmp_path):
    """全量重算帧 (无 auction_* 列) 写入后历史竞价仍在。"""
    repo = KlineRepository(DataStore(tmp_path))
    _seed_attached(repo, tmp_path)

    recalc = pl.DataFrame([
        _base_row("000001.SZ", 12.41),
        _base_row("000002.SZ", 8.51),
    ])
    repo.append_enriched(recalc)

    frame = pl.read_parquet(_part_path(tmp_path))
    got = {r["symbol"]: r for r in frame.to_dicts()}
    assert got["000001.SZ"]["auction_result_price"] == 12.34
    assert got["000002.SZ"]["auction_result_price"] == 8.5


def test_partition_without_auction_column_still_written(tmp_path):
    """无竞价事实的分区 (新日期) 照常写入, 不因保留语义报错。"""
    repo = KlineRepository(DataStore(tmp_path))
    live = pl.DataFrame([_base_row("000001.SZ", 12.40)])
    repo.flush_live_enriched(live)

    frame = pl.read_parquet(_part_path(tmp_path))
    assert frame.height == 1
    assert frame["close"].to_list() == [12.40]


def test_history_read_cols_keep_auction_process_fields():
    """历史窗口扫描列必须覆盖 13 个 auction_*, 否则前端历史日期恒为空。

    2026-11-16/23 实测: 磁盘分区 28 列、过程特征有值, 但
    ``_enriched_history_cache`` 只读了 3 个 ``auction_result_*``,
    ``get_daily`` 命中缓存后 tick/pressure 全为 null。
    """
    from app.tickflow.repository import _enriched_history_read_cols

    schema = {
        "symbol", "date", "close", "volume",
        "auction_result_price", "auction_result_volume", "auction_result_amount",
        "auction_tick_count", "auction_tick_seconds",
        "auction_trade_price_change", "auction_trade_price_range",
        "auction_trade_volume_delta", "auction_trade_volume_per_second",
        "auction_trade_unmatched_ratio", "auction_trade_pressure_score",
        "auction_trade_depth_imbalance", "auction_trade_spread_pct",
    }
    cols = _enriched_history_read_cols(schema)
    assert len([c for c in cols if c.startswith("auction_")]) == 13
    assert "auction_trade_pressure_score" in cols
    # 未落盘的列不得进入扫描清单 (否则 select 抛列不存在)
    assert "auction_trade_depth_imbalance" in cols
    assert "auction_trade_depth_imbalance" not in _enriched_history_read_cols({"symbol", "date"})
