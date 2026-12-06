"""竞价快照状态统计只读取本地数据，并遵循状态接口的后台缓存契约。"""
from __future__ import annotations

from types import SimpleNamespace

import polars as pl
import pytest
from app.api import data as data_api
from app.services.data_status_cache import DataStatusCache


@pytest.fixture
def repo(tmp_path):
    return SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path))


def write_partition(repo, day, values):
    folder = repo.store.data_dir / "kline_daily_enriched" / f"date={day}"
    folder.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(values).write_parquet(folder / "part.parquet")


def test_missing_or_empty_enriched_returns_none(repo):
    assert data_api._safe_aggregate_auction_snapshot(repo) is None
    (repo.store.data_dir / "kline_daily_enriched").mkdir()
    assert data_api._safe_aggregate_auction_snapshot(repo) is None


def test_old_schema_reports_auction_unavailable(repo):
    write_partition(repo, "2026-12-01", {"symbol": ["000001.SZ"], "close": [10.0]})
    result = data_api._safe_aggregate_auction_snapshot(repo)
    assert result["available"] is False
    assert result["fields"] == []
    assert result["earliest_date"] is None
    assert result["latest_populated"] == 0


def test_auction_dates_fields_and_populated_count(repo):
    write_partition(repo, "2026-11-27", {"close": [10.0]})
    write_partition(repo, "2026-11-30", {"auction_tick_seconds": [120]})
    write_partition(repo, "2026-12-01", {
        "auction_result_price": [10.0, None, 11.0],
        "auction_tick_seconds": [120, None, 180],
        "auction_trade_pressure_score": [0.2, None, 0.3],
    })
    assert data_api._safe_aggregate_auction_snapshot(repo) == {
        "available": True,
        "fields": list(data_api._AUCTION_FIELDS),
        "latest_date": "2026-12-01",
        "earliest_date": "2026-11-30",
        "partition_days": 3,
        "latest_populated": 2,
        "source": "eltdx_0x056a",
    }


def test_all_null_auction_values_have_zero_populated_rows(repo):
    write_partition(repo, "2026-12-01", {"auction_tick_seconds": [None, None]})
    result = data_api._safe_aggregate_auction_snapshot(repo)
    assert result["available"] is True
    assert result["latest_populated"] == 0


@pytest.mark.parametrize("corrupt", [False, True])
def test_missing_or_corrupt_partition_does_not_break_status(repo, corrupt):
    folder = repo.store.data_dir / "kline_daily_enriched" / "date=2026-12-01"
    folder.mkdir(parents=True)
    if corrupt:
        (folder / "part.parquet").write_bytes(b"invalid parquet")
    result = data_api._safe_aggregate_auction_snapshot(repo)
    assert result["available"] is False
    assert result["latest_date"] == "2026-12-01"
    assert result["latest_populated"] == 0


async def test_status_publishes_auction_snapshot_through_background_cache(repo, monkeypatch):
    write_partition(repo, "2026-12-01", {"auction_tick_seconds": [120]})
    cache = DataStatusCache({**data_api._TABLE_TTLS, "storage": 60, "last_runs": float("inf")})
    monkeypatch.setattr(data_api, "_status_cache", cache)
    monkeypatch.setattr(data_api, "_data_pipeline_busy", lambda request: False)
    for name in data_api._TABLE_TTLS:
        if name != "auction_snapshot":
            monkeypatch.setattr(data_api, f"_safe_aggregate_{name}", lambda _repo: None)
    monkeypatch.setattr(data_api, "_compute_storage", lambda _path: None)
    monkeypatch.setattr(data_api, "_load_last_runs", lambda: {})
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(
        repo=repo, indicators_ready=True,
    )))
    pending = await data_api.status(request)
    assert "auction_snapshot" in pending
    thread = cache._thread
    if thread is not None:
        thread.join(3)
        assert not thread.is_alive()
    ready = await data_api.status(request)
    assert ready["stats_pending"] is False
    assert ready["auction_snapshot"]["latest_populated"] == 1
