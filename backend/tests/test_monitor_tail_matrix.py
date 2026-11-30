"""监控实时矩阵尾部切片 (settings.realtime_matrix_tail_rows) 的边界与口径保持。

覆盖:
- 关闭时原样返回, 不做切片;
- 开启时只保留最后 N 行, 且 live_bar_progress 随切片保留 (量比类特征依赖);
- 行数不足 tail 时不切片;
- realtime_matrix_tail_verify 首轮同时跑全量/切片, 且走 StrategyDef.matrix_strategy。
"""
from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from app.backtest.matrix import (
    RealtimeMarketDataMatrix,
    SignalMatrix,
    slice_market_data_matrix,
)
from app.config import settings
from app.strategy import monitor as monitor_module
from app.strategy.monitor import _tail_matrix_for_monitor


def _panel(days: int = 4, symbols: tuple[str, ...] = ("000001.SZ", "600000.SH")) -> pl.DataFrame:
    rows = []
    for i in range(days):
        for j, symbol in enumerate(symbols):
            rows.append(
                {
                    "symbol": symbol,
                    "date": date(2024, 1, 2) + timedelta(days=i),
                    "open": 10.0 + i + j,
                    "high": 10.2 + i + j,
                    "low": 9.8 + i + j,
                    "close": 10.1 + i + j,
                    "volume": 1_000.0 + i,
                }
            )
    return pl.DataFrame(rows)


def _snapshot(days: int = 4, progress: float | None = 0.5):
    live = RealtimeMarketDataMatrix(_panel(days), field_columns=set())
    return live.snapshot(live_bar_progress=progress)


class _StubMatrixStrategy:
    def __init__(self) -> None:
        self.row_counts: list[int] = []

    def compute_signals(self, market, params) -> SignalMatrix:
        self.row_counts.append(int(market.close.shape[0]))
        shape = market.close.shape
        return SignalMatrix(
            entry=np.ones(shape, dtype=bool),
            exit=np.zeros(shape, dtype=bool),
            score=market.close.astype(float),
            entry_signal_code=np.zeros(shape, dtype=np.int64),
            exit_signal_code=np.zeros(shape, dtype=np.int64),
        )


class _StubStrategyDef:
    def __init__(self, matrix_strategy) -> None:
        self.matrix_strategy = matrix_strategy


@pytest.fixture(autouse=True)
def _reset_tail_state():
    monitor_module._TAIL_LOGGED.clear()
    monitor_module._TAIL_VERIFIED.clear()
    yield
    monitor_module._TAIL_LOGGED.clear()
    monitor_module._TAIL_VERIFIED.clear()


def test_tail_slice_disabled_returns_original(monkeypatch):
    monkeypatch.setattr(settings, "realtime_matrix_tail_rows", 0)
    matrix = _snapshot()
    assert _tail_matrix_for_monitor("disabled", matrix, None, {}) is matrix


def test_tail_slice_keeps_last_rows_and_live_progress(monkeypatch):
    monkeypatch.setattr(settings, "realtime_matrix_tail_rows", 2)
    matrix = _snapshot(days=4, progress=0.5)
    sliced = _tail_matrix_for_monitor("enabled", matrix, None, {})
    assert sliced is not matrix
    assert len(sliced.timestamps) == 2
    np.testing.assert_array_equal(sliced.timestamps, matrix.timestamps[-2:])
    np.testing.assert_array_equal(sliced.close, matrix.close[-2:])
    assert sliced.live_bar_progress == pytest.approx(0.5)
    # 切片保持最后一个未完成 bar 的当日成交进度
    assert slice_market_data_matrix(matrix, 1, 3).live_bar_progress == pytest.approx(0.5)


def test_tail_slice_skips_when_rows_within_tail(monkeypatch):
    monkeypatch.setattr(settings, "realtime_matrix_tail_rows", 10)
    matrix = _snapshot(days=3)
    assert _tail_matrix_for_monitor("short", matrix, None, {}) is matrix


def test_tail_slice_verify_uses_matrix_strategy(monkeypatch):
    monkeypatch.setattr(settings, "realtime_matrix_tail_rows", 2)
    monkeypatch.setattr(settings, "realtime_matrix_tail_verify", True)
    matrix = _snapshot(days=4)
    stub = _StubMatrixStrategy()
    sliced = _tail_matrix_for_monitor("verify", matrix, _StubStrategyDef(stub), {"params": {"n": 1}})
    assert len(sliced.timestamps) == 2
    assert stub.row_counts == [4, 2]


def test_tail_verify_runs_once_per_strategy(monkeypatch):
    monkeypatch.setattr(settings, "realtime_matrix_tail_rows", 2)
    monkeypatch.setattr(settings, "realtime_matrix_tail_verify", True)
    matrix = _snapshot(days=4)
    stub = _StubMatrixStrategy()
    strategy_def = _StubStrategyDef(stub)
    _tail_matrix_for_monitor("verify-once", matrix, strategy_def, {})
    _tail_matrix_for_monitor("verify-once", matrix, strategy_def, {})
    assert stub.row_counts == [4, 2]  # 第二轮不再重复跑全量校验
    assert "verify-once" in monitor_module._TAIL_VERIFIED
