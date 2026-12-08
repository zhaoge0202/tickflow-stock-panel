"""分钟 K API 刷新策略测试。"""
from __future__ import annotations

import datetime as dt
from types import SimpleNamespace

import polars as pl
import pytest
from fastapi import HTTPException

from app.api import kline
from app.data_providers.base import ProviderRequestError
from app.market_time import CN_TZ


class _FrozenDate(dt.date):
    @classmethod
    def today(cls) -> dt.date:
        return cls(2026, 7, 8)


class _Repo:
    def __init__(self, local_df: pl.DataFrame, data_dir):
        self.local_df = local_df
        # get_minute 读 repo.store.data_dir 判定分钟复权口径 (raw/前复权)
        self.store = SimpleNamespace(data_dir=data_dir)

    def resolve_asset_type(self, symbol: str) -> str:
        return "stock"

    def latest_minute_date(self, symbol: str, asset_type: str = "stock") -> dt.date | None:
        return dt.date(2026, 7, 8)

    def get_minute(self, symbol: str, trade_date: dt.date, asset_type: str = "stock") -> pl.DataFrame:
        return self.local_df


class _Capset:
    """最小能力集桩: get_minute 只把 capset 透传给分钟拉取层。"""

    @staticmethod
    def has(cap) -> bool:
        return True


def _request(repo: _Repo):
    return SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(repo=repo, capabilities=_Capset())),
    )


def _minute_df(day: dt.date, count: int, close: float) -> pl.DataFrame:
    start = dt.datetime(day.year, day.month, day.day, 9, 30)
    return pl.DataFrame({
        "symbol": ["000725.SZ"] * count,
        "datetime": [start + dt.timedelta(minutes=i) for i in range(count)],
        "open": [close] * count,
        "high": [close] * count,
        "low": [close] * count,
        "close": [close] * count,
        "volume": [100.0] * count,
        "amount": [close * 100.0] * count,
    })


def _freeze_today(monkeypatch, day: dt.date = dt.date(2026, 7, 8)) -> None:
    """同时冻结 date.today 与 cn_today, 覆盖合并后的双路径判断。"""
    monkeypatch.setattr(kline, "date", _FrozenDate)
    monkeypatch.setattr(kline, "cn_today", lambda: day)
    monkeypatch.setattr(kline, "normalize_symbol", lambda symbol, repo=None: symbol)


def test_get_minute_today_prefers_live_over_complete_local(monkeypatch, tmp_path):
    _freeze_today(monkeypatch)
    monkeypatch.setattr(kline, "_get_stock_info", lambda repo, symbol: {})
    monkeypatch.setattr(kline, "in_continuous_session", lambda: True)

    local_df = _minute_df(dt.date(2026, 7, 8), 240, 7.30)
    live_df = _minute_df(dt.date(2026, 7, 8), 3, 7.40)
    calls: list[tuple[str, dt.date]] = []

    def fake_fetch(
        symbol: str, trade_date: dt.date, asset_type: str = "stock", **_kwargs
    ) -> pl.DataFrame:
        calls.append((symbol, trade_date))
        return live_df

    monkeypatch.setattr(kline.kline_sync, "fetch_minute_single", fake_fetch)

    resp = kline.get_minute(
        _request(_Repo(local_df, tmp_path)),
        "000725.SZ",
        dt.date(2026, 7, 8),
        live=True,
    )

    assert resp["source"] == "live"
    assert len(resp["rows"]) == 3
    assert resp["rows"][-1]["close"] == 7.40
    assert calls == [("000725.SZ", dt.date(2026, 7, 8))]


def test_get_minute_today_falls_back_to_local_when_live_empty(monkeypatch, tmp_path):
    _freeze_today(monkeypatch)
    monkeypatch.setattr(kline, "_get_stock_info", lambda repo, symbol: {})

    local_df = _minute_df(dt.date(2026, 7, 8), 240, 7.30)
    monkeypatch.setattr(
        kline.kline_sync,
        "fetch_minute_single",
        lambda symbol, trade_date, asset_type="stock", **kwargs: pl.DataFrame(),
    )

    resp = kline.get_minute(
        _request(_Repo(local_df, tmp_path)), "000725.SZ", dt.date(2026, 7, 8)
    )

    assert resp["source"] == "local"
    assert len(resp["rows"]) == 240


def test_get_minute_history_uses_complete_local_without_live_fetch(monkeypatch, tmp_path):
    _freeze_today(monkeypatch)
    monkeypatch.setattr(kline, "_get_stock_info", lambda repo, symbol: {})
    monkeypatch.setattr(
        kline.kline_sync,
        "fetch_minute_single",
        lambda symbol, trade_date: (_ for _ in ()).throw(AssertionError("历史完整分钟K不应拉 live")),
    )

    local_df = _minute_df(dt.date(2026, 7, 7), 240, 7.30)
    resp = kline.get_minute(
        _request(_Repo(local_df, tmp_path)), "000725.SZ", dt.date(2026, 7, 7)
    )

    assert resp["source"] == "local"
    assert len(resp["rows"]) == 240


@pytest.mark.parametrize("error_type", [ProviderRequestError, kline.kline_sync.MinuteFetchError])
def test_get_minute_reports_transient_provider_failure(monkeypatch, tmp_path, error_type):
    _freeze_today(monkeypatch)
    monkeypatch.setattr(kline, "_get_stock_info", lambda repo, symbol: {})
    monkeypatch.setattr(
        kline.kline_sync,
        "fetch_minute_single",
        lambda symbol, trade_date, asset_type="stock", **kwargs: (_ for _ in ()).throw(
            error_type("TDX 分钟K请求失败，重试 3 次仍未恢复")
        ),
    )

    with pytest.raises(HTTPException) as exc_info:
        kline.get_minute(
            _request(_Repo(pl.DataFrame(), tmp_path)),
            "000725.SZ",
            dt.date(2026, 7, 8),
        )

    assert exc_info.value.status_code == 502
    assert "重试 3 次" in str(exc_info.value.detail)


@pytest.mark.parametrize("error_type", [ProviderRequestError, kline.kline_sync.MinuteFetchError])
def test_get_minute_keeps_partial_local_rows_when_live_source_fails(monkeypatch, tmp_path, error_type):
    _freeze_today(monkeypatch)
    monkeypatch.setattr(kline, "cn_now", lambda: dt.datetime(2026, 7, 8, 10, 0, tzinfo=CN_TZ))
    monkeypatch.setattr(kline, "_get_stock_info", lambda repo, symbol: {})
    monkeypatch.setattr(kline, "in_continuous_session", lambda: True)
    monkeypatch.setattr(
        kline.kline_sync, "fetch_minute_single",
        lambda *args, **kwargs: (_ for _ in ()).throw(error_type("分钟源暂不可用")),
    )
    local = _minute_df(dt.date(2026, 7, 8), 3, 7.30)
    result = kline.get_minute(
        _request(_Repo(local, tmp_path)), "000725.SZ", dt.date(2026, 7, 8), live=True,
    )
    assert result["source"] == "local_partial"
    assert result["actual"] == 3
    assert result["rows"][-1]["close"] == 7.30
