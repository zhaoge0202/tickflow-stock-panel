"""外部四度空间扩展的数值、数据路由和 HTTP 契约回归。"""
from __future__ import annotations

import importlib.util
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient


@pytest.fixture
def profile_module(tmp_path):
    source = Path(__file__).resolve().parents[2] / "extensions/market-profile/backend/extension.py"
    spec = importlib.util.spec_from_file_location("market_profile_under_test", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.startup(SimpleNamespace(data_dir=tmp_path))
    return module


@pytest.fixture
def minute_frame():
    return pl.DataFrame({
        "symbol": ["000001.SZ"] * 3,
        "datetime": [datetime(2026, 12, 1, 9, 30), datetime(2026, 12, 1, 9, 31),
                     datetime(2026, 12, 1, 10, 0)],
        "open": [10.0, 10.0, 10.01],
        "high": [10.02, 10.02, 10.03],
        "low": [10.0, 10.0, 10.01],
        "close": [10.01, 10.01, 10.02],
        "volume": [100.0, 200.0, 300.0],
        "amount": [1000.0, 2000.0, 3000.0],
    })


def write_minute(module, frame, dirname="kline_minute"):
    folder = module._DATA_DIR / dirname / "date=2026-12-01"
    folder.mkdir(parents=True)
    frame.write_parquet(folder / "part.parquet")


def test_tpo_deduplicates_segment_and_price_and_covers_value_area(profile_module, minute_frame):
    result = profile_module.compute_profile(minute_frame, step=0.01)
    assert result["total_tpo"] == 6
    assert result["poc"] == pytest.approx(10.02)
    assert result["poc_tpo"] == 2
    assert result["va_ratio"] >= 0.7
    assert result["val"] <= result["poc"] <= result["vah"]
    assert sum(row["vol"] for row in result["profile"]) == pytest.approx(600.0, abs=0.02)
    assert result["ib"] == {"high": 10.03, "low": 10.0}


def test_minute_sequence_handles_afternoon_without_int8_overflow(profile_module):
    frame = pl.DataFrame({"datetime": [
        datetime(2026, 12, 1, 9, 30), datetime(2026, 12, 1, 10, 0),
        datetime(2026, 12, 1, 13, 0), datetime(2026, 12, 1, 15, 0),
    ]})
    assert frame.select(profile_module._segment_expr(30)).to_series().to_list() == [0, 30, 120, 239]


def test_stock_lookup_falls_back_to_separate_etf_table(profile_module, minute_frame):
    frame = minute_frame.with_columns(pl.lit("159001.SZ").alias("symbol"))
    write_minute(profile_module, frame, "kline_etf_minute")
    loaded = profile_module.load_minute("159001.SZ", "2026-12-01")
    assert loaded.height == 3
    assert loaded["symbol"].unique().to_list() == ["159001.SZ"]


def test_index_falls_back_to_thirty_minute_data(profile_module, minute_frame):
    folder = profile_module._DATA_DIR / "research/index_minute_30m"
    folder.mkdir(parents=True)
    frame = minute_frame.with_columns(pl.lit("000001.SH").alias("symbol"))
    frame.write_parquet(folder / "000001.SH.parquet")
    loaded, source = profile_module.load_minute_ex("000001.SH", "2026-12-01")
    assert source == "index_30m"
    assert loaded.height == 3


def test_routes_report_missing_data(profile_module):
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        assert client.get("/api/extensions/market.profile/meta").json()["count"] == 0
        assert client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SZ",
        }).status_code == 404


def test_routes_expose_profile_replay_and_reject_invalid_date(profile_module, minute_frame):
    write_minute(profile_module, minute_frame)
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        assert client.get("/api/extensions/market.profile/meta").json()["latest"] == "2026-12-01"
        assert client.get("/api/extensions/market.profile/dates").json()["count"] == 1
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SZ", "date": "2026-12-01", "at": "09:31",
        })
        assert response.status_code == 200
        result = response.json()
        assert result["bars"] == 2
        assert result["live"]["phase"] == "replay"
        assert result["live"]["provisional"] is True
        assert {signal["key"] for signal in result["signals"]} >= {"today_va", "ib", "shape"}
        invalid = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SZ", "date": "not-a-date",
        })
        assert invalid.status_code == 422
