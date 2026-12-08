"""扩展只读分钟桥：路由、价格基准、共享请求及旧上下文兼容。"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from datetime import date, datetime
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import polars as pl
import pytest

from app.extensions import BACKEND_EXTENSION_API_VERSION, ExtCollectorContext, ExtensionContext
from app.extensions.loader import current_extension_context
from app.services import extension_minutes as mod


@pytest.fixture
def bridge(tmp_path, monkeypatch):
    mod._reads.clear()
    repo = SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path), resolve_asset_type=Mock(return_value="etf"))
    capabilities = Mock(return_value=object())
    frame = pl.DataFrame({"symbol": ["159001.SZ"], "datetime": [datetime(2026, 12, 1, 10, 0)]})
    fetch = Mock(return_value=frame)
    stamp = Mock(return_value=("source-a",))
    monkeypatch.setattr(mod, "cn_today", lambda: date(2026, 12, 1))
    monkeypatch.setattr(mod.preferences, "data_source_stamp", stamp)
    monkeypatch.setattr(mod.minute_adjust, "minute_basis_is_raw", lambda _: True)
    monkeypatch.setattr(mod.kline_sync, "fetch_minute_single", fetch)
    reader = mod.ExtensionMinuteReader(repo, capabilities)
    yield SimpleNamespace(reader=reader, repo=repo, capabilities=capabilities, fetch=fetch, stamp=stamp, frame=frame)
    mod._reads.clear()


@pytest.mark.parametrize("asset", ["stock", "etf", "index"])
def test_bridge_uses_host_asset_resolution_and_price_basis(bridge, asset):
    bridge.repo.resolve_asset_type.return_value = asset
    result = bridge.reader.read_minute("159001.sz", date(2026, 12, 1))
    assert result.asset_type == asset
    assert result.frame.equals(bridge.frame)
    bridge.fetch.assert_called_once_with(
        "159001.SZ", date(2026, 12, 1), asset,
        capset=bridge.capabilities.return_value, raw_basis=True,
    )
    assert list(bridge.repo.store.data_dir.rglob("*")) == []


def test_repeated_reads_share_one_bounded_snapshot(bridge):
    first = bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    second = bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    assert first.frame.equals(second.frame)
    assert bridge.fetch.call_count == 1


def test_snapshot_expires_and_pulls_new_minutes(bridge, monkeypatch):
    from app.services import shared_work

    clock = [100.0]
    monkeypatch.setattr(shared_work, "time", SimpleNamespace(
        monotonic=lambda: clock[0], perf_counter=lambda: clock[0],
    ))
    bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    clock[0] += 31
    bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    assert bridge.fetch.call_count == 2


def test_parallel_tabs_share_one_source_request(bridge):
    started, release = Event(), Event()

    def pull(*args, **kwargs):
        started.set()
        assert release.wait(3)
        return bridge.frame

    bridge.fetch.side_effect = pull
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(bridge.reader.read_minute, "159001.SZ", date(2026, 12, 1)) for _ in range(4)]
        assert started.wait(3)
        release.set()
        assert all(future.result(timeout=4).frame.equals(bridge.frame) for future in futures)
    assert bridge.fetch.call_count == 1


def test_source_or_capability_changes_do_not_reuse_old_snapshot(bridge):
    bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    bridge.stamp.return_value = ("source-b",)
    bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    bridge.capabilities.return_value = object()
    bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    assert bridge.fetch.call_count == 3


def test_price_basis_changes_do_not_reuse_old_snapshot(bridge, monkeypatch):
    bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    monkeypatch.setattr(mod.minute_adjust, "minute_basis_is_raw", lambda _: False)
    bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    assert bridge.fetch.call_count == 2
    assert bridge.fetch.call_args.kwargs["raw_basis"] is False


def test_source_change_during_pull_is_rejected(bridge):
    bridge.stamp.side_effect = [("source-a",), ("source-b",)]
    with pytest.raises(RuntimeError, match="已变化"):
        bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))


def test_empty_provider_result_is_not_reported_as_live(bridge):
    bridge.fetch.return_value = pl.DataFrame()
    with pytest.raises(RuntimeError, match="没有返回"):
        bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))


@pytest.mark.parametrize("symbol", ["159001", "ALL", "SOXLUSDT", "../000001.SH"])
def test_noncanonical_symbols_do_not_reach_provider(bridge, symbol):
    with pytest.raises(ValueError):
        bridge.reader.read_minute(symbol, date(2026, 12, 1))
    bridge.fetch.assert_not_called()


@pytest.mark.parametrize("day", [date(2026, 12, 2), "2026-12-01", datetime(2026, 12, 1)])
def test_invalid_or_future_dates_do_not_reach_provider(bridge, day):
    with pytest.raises(ValueError):
        bridge.reader.read_minute("159001.SZ", day)
    bridge.fetch.assert_not_called()


def test_unsupported_asset_does_not_reach_provider(bridge):
    bridge.repo.resolve_asset_type.return_value = "crypto"
    with pytest.raises(ValueError):
        bridge.reader.read_minute("159001.SZ", date(2026, 12, 1))
    bridge.fetch.assert_not_called()


def test_old_extension_context_stays_compatible_and_immutable():
    context = current_extension_context(data_dir=Path("data"), repository=object())
    assert context.minute_reader is None
    with pytest.raises(FrozenInstanceError):
        context.minute_reader = object()


def test_context_exposes_only_injected_minute_capability(bridge):
    context = current_extension_context(data_dir=Path("data"), repository=object(), minute_reader=bridge.reader)
    assert context.minute_reader is bridge.reader
    assert not hasattr(context, "app")
    assert not hasattr(context, "state")


def test_legacy_context_defaults_keep_both_capabilities_optional(tmp_path):
    context = ExtensionContext(BACKEND_EXTENSION_API_VERSION, tmp_path, object())
    assert context.minute_reader is None
    assert context.market is None


def test_context_serves_minutes_and_collector_market_data_together(bridge):
    names = {"159001.SZ": "测试ETF"}
    bridge.repo.get_name_map = Mock(return_value=names)
    data_dir = bridge.repo.store.data_dir
    context = current_extension_context(
        data_dir=data_dir, repository=bridge.repo, minute_reader=bridge.reader,
    )
    collector_context = ExtCollectorContext(
        api_version=context.api_version, data_dir=data_dir,
        target_date=date(2026, 12, 1), config_id="test.collector", market=context.market,
    )

    assert collector_context.market.get_name_map(["159001.SZ"]) == names
    snapshot = context.minute_reader.read_minute("159001.SZ", date(2026, 12, 1))

    assert snapshot.asset_type == "etf"
    assert snapshot.frame.equals(bridge.frame)
    bridge.repo.get_name_map.assert_called_once_with(["159001.SZ"])
    bridge.fetch.assert_called_once_with(
        "159001.SZ", date(2026, 12, 1), "etf", capset=bridge.capabilities.return_value,
        raw_basis=True,
    )
    assert list(data_dir.rglob("*")) == []
