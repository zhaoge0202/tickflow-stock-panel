"""外部四度空间扩展的数值、数据路由和 HTTP 契约回归。"""
from __future__ import annotations

import importlib.util
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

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


def write_minute(module, frame, dirname="kline_minute", date_str="2026-12-01", filename="part.parquet"):
    folder = module._DATA_DIR / dirname / f"date={date_str}"
    folder.mkdir(parents=True)
    frame.write_parquet(folder / filename)


@pytest.fixture
def full_session_frame():
    from datetime import timedelta

    stamps = [datetime(2026, 12, 1, h, m) + timedelta(minutes=i)
              for h, m in [(9, 31), (13, 1)] for i in range(120)]
    return pl.DataFrame({
        "symbol": ["159001.SZ"] * 240, "datetime": stamps,
        "open": [10.0] * 240, "high": [10.01] * 240,
        "low": [10.0] * 240, "close": [10.01] * 240,
        "volume": [100.0] * 240, "amount": [1000.0] * 240,
    })


@pytest.mark.parametrize("extra", [[], [(9, 30)], [(9, 30), (13, 0)]])
def test_full_minute_sessions_do_not_report_false_missing_bars(
    profile_module, full_session_frame, extra,
):
    frame = full_session_frame
    for h, m in extra:
        frame = pl.concat([frame, frame.head(1).with_columns(
            pl.lit(datetime(2026, 12, 1, h, m)).alias("datetime"),
        )])
    write_minute(profile_module, frame, "kline_etf_minute")
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "159001.SZ", "date": "2026-12-01",
        })
    assert response.status_code == 200
    result = response.json()
    assert result["bars_expected"] == 240
    assert result["bars"] == 240 + len(extra)
    assert not any("数据缺失" in note for note in result["notes"])


def test_short_minute_session_still_reports_missing_bars(profile_module, full_session_frame):
    write_minute(profile_module, full_session_frame.head(239), "kline_etf_minute")
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        result = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "159001.SZ", "date": "2026-12-01",
        }).json()
    assert any("239/240" in note for note in result["notes"])


def attach_minute_reader(module, monkeypatch, reader, *, hour=10):
    monkeypatch.setattr(module, "now_cn", lambda: datetime(
        2026, 12, 1, hour, 15, tzinfo=module._CN_TZ,
    ))
    module.startup(SimpleNamespace(data_dir=module._DATA_DIR, minute_reader=reader))


@pytest.mark.parametrize("symbol, asset", [
    ("000001.SZ", "stock"), ("159001.SZ", "etf"), ("000001.SH", "index"),
])
def test_live_profile_reads_normalized_host_minutes_without_writing(
    profile_module, minute_frame, monkeypatch, symbol, asset,
):
    frame = minute_frame.with_columns(pl.lit(symbol).alias("symbol"))
    reader = SimpleNamespace(read_minute=Mock(return_value=SimpleNamespace(
        asset_type=asset, frame=frame,
    )))
    attach_minute_reader(profile_module, monkeypatch, reader)
    before = sorted(profile_module._DATA_DIR.rglob("*"))
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        meta = client.get("/api/extensions/market.profile/meta").json()
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": symbol, "date": "2026-12-01", "live": True,
        })
    assert response.status_code == 200
    result = response.json()
    assert meta["live_minute_supported"] is True
    assert meta["today"] == "2026-12-01"
    assert result["data_source"] == f"{asset}_live_1m"
    assert result["refresh"]["status"] == "live"
    assert result["bar_minutes"] == 1
    reader.read_minute.assert_called_once_with(symbol, datetime(2026, 12, 1).date())
    assert sorted(profile_module._DATA_DIR.rglob("*")) == before


@pytest.mark.parametrize("query, hour", [
    ({"live": False}, 10), ({"live": True, "at": "10:00"}, 10),
    ({"live": True}, 8),
])
def test_read_only_contexts_do_not_pull_minutes(
    profile_module, minute_frame, monkeypatch, query, hour,
):
    write_minute(profile_module, minute_frame)
    reader = SimpleNamespace(read_minute=Mock(side_effect=AssertionError("不应拉取")))
    attach_minute_reader(profile_module, monkeypatch, reader, hour=hour)
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SZ", "date": "2026-12-01", **query,
        })
    assert response.status_code == 200
    reader.read_minute.assert_not_called()


def test_failed_live_pull_is_explicit_and_preserves_local_minutes(
    profile_module, minute_frame, monkeypatch,
):
    write_minute(profile_module, minute_frame)
    path = profile_module._DATA_DIR / "kline_minute/date=2026-12-01/part.parquet"
    before = path.read_bytes()
    reader = SimpleNamespace(read_minute=Mock(side_effect=RuntimeError("SECRET_MUST_NOT_LEAK")))
    attach_minute_reader(profile_module, monkeypatch, reader)
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SZ", "date": "2026-12-01", "live": True,
        })
    assert response.status_code == 200
    assert response.json()["refresh"]["status"] == "failed"
    assert response.json()["data_source"] == "kline_minute"
    assert "SECRET_MUST_NOT_LEAK" not in response.text
    assert path.read_bytes() == before


def test_mismatched_live_symbol_fails_closed(profile_module, minute_frame, monkeypatch):
    reader = SimpleNamespace(read_minute=Mock(return_value=SimpleNamespace(
        asset_type="etf", frame=minute_frame,
    )))
    attach_minute_reader(profile_module, monkeypatch, reader)
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "159001.SZ", "date": "2026-12-01", "live": True,
        })
    assert response.status_code == 503


def test_historical_live_query_does_not_pull_source(profile_module, minute_frame, monkeypatch):
    write_minute(profile_module, minute_frame)
    reader = SimpleNamespace(read_minute=Mock(side_effect=AssertionError("不能拉历史")))
    attach_minute_reader(profile_module, monkeypatch, reader)
    monkeypatch.setattr(profile_module, "now_cn", lambda: datetime(2026, 12, 2, 10, 0, tzinfo=profile_module._CN_TZ))
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SZ", "date": "2026-12-01", "live": True,
        })
    assert response.status_code == 200
    reader.read_minute.assert_not_called()


@pytest.fixture(params=[
    ("000001.SZ", "kline_minute", "kline_minute"),
    ("159001.SZ", "kline_etf_minute", "kline_etf_minute"),
    ("000001.SH", "research/index_minute", "index_1m"),
], ids=["stock", "etf", "index"])
def one_minute_source(request):
    return request.param


def test_profile_reports_actual_minute_source(profile_module, minute_frame, one_minute_source):
    symbol, dirname, expected_source = one_minute_source
    frame = minute_frame.with_columns(pl.lit(symbol).alias("symbol"))
    write_minute(profile_module, frame, dirname, filename=f"{symbol}.parquet")
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": symbol, "date": "2026-12-01",
        })
    assert response.status_code == 200
    assert response.json()["data_source"] == expected_source


@pytest.mark.parametrize("segment", [5, 15, 30])
def test_sparse_one_minute_data_keeps_source_granularity(
    profile_module, minute_frame, one_minute_source, segment,
):
    symbol, dirname, _ = one_minute_source
    frame = minute_frame.with_columns(
        pl.lit(symbol).alias("symbol"),
        pl.Series("datetime", [datetime(2026, 12, 1, h, m)
                               for h, m in [(9, 30), (10, 30), (13, 30)]]),
    )
    write_minute(profile_module, frame, dirname, filename=f"{symbol}.parquet")
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": symbol, "date": "2026-12-01", "segment": segment,
        })
    assert response.status_code == 200
    result = response.json()
    assert result["bar_minutes"] == 1
    assert result["segment_minutes"] == segment
    assert result["segments"] == 240 // segment
    assert {seg for row in result["profile"] for seg in row["segs"]} == {
        0, 60 // segment, 150 // segment,
    }


def test_previous_sparse_minutes_use_same_tpo_contract(profile_module, one_minute_source):
    symbol, dirname, _ = one_minute_source
    previous = pl.DataFrame({
        "symbol": [symbol] * 4,
        "datetime": [datetime(2026, 12, 1, h, m)
                     for h, m in [(9, 30), (10, 30), (13, 0), (14, 0)]],
        **{column: [10.0, 10.0, 12.0, 12.0] for column in ("open", "high", "low", "close")},
        "volume": [100.0] * 4, "amount": [1000.0] * 4,
    })
    current = previous.with_columns(pl.col("datetime") + pl.duration(days=1))
    write_minute(profile_module, previous, dirname, filename=f"{symbol}.parquet")
    write_minute(profile_module, current, dirname, "2026-12-02", f"{symbol}.parquet")
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": symbol, "date": "2026-12-02", "step": 1,
        })
    assert response.status_code == 200
    result = response.json()
    assert result["previous"]["date"] == "2026-12-01"
    assert result["previous"]["poc"] == pytest.approx(10.0)
    assert result["poc"] == pytest.approx(10.0)
    assert result["previous"]["poc_delta"] == pytest.approx(0.0)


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


@pytest.mark.parametrize("raw, expected", [
    ("000001", "000001.SZ"), ("300750", "300750.SZ"),
    ("510300", "510300.SH"), ("600519", "600519.SH"),
    ("830799", "830799.BJ"), ("430047", "430047.BJ"),
    ("920002", "920002.BJ"), (" 000001.sh ", "000001.SH"),
])
def test_bare_symbol_uses_host_exchange_rules(profile_module, raw, expected):
    assert profile_module._settle_symbol(raw) == expected


def test_morning_close_stays_in_morning_segment(profile_module):
    frame = pl.DataFrame({"datetime": [
        datetime(2026, 12, 1, 9, 25), datetime(2026, 12, 1, 11, 29),
        datetime(2026, 12, 1, 11, 30), datetime(2026, 12, 1, 13, 0),
        datetime(2026, 12, 1, 15, 0),
    ]})
    assert frame.select(profile_module._segment_expr(30)).to_series().to_list() == [
        0, 119, 119, 120, 239,
    ]


@pytest.mark.parametrize("at, closed, current, elapsed", [
    ("11:30", 4, 4, 0), ("12:00", 4, 4, 0),
    ("13:00", 4, 4, 0), ("13:30", 5, 5, 0), ("15:00", 8, 7, 30),
])
def test_replay_clock_excludes_lunch_break(
    profile_module, minute_frame, at, closed, current, elapsed,
):
    live = profile_module.build_live(minute_frame, "2026-12-01", 30, 8, replay_at=at)
    assert live["closed_segments"] == closed
    assert live["current_segment"] == current
    assert live["segment_elapsed_minutes"] == elapsed


@pytest.mark.parametrize("segment, closed, ready", [
    (5, 2, False), (15, 2, False), (30, 1, False),
    (5, 12, True), (15, 4, True), (30, 2, True),
])
def test_initial_balance_requires_sixty_minutes(
    profile_module, minute_frame, segment, closed, ready,
):
    profile = profile_module.compute_profile(minute_frame, seg_minutes=segment)
    live = {"phase": "replay", "provisional": True,
            "segment_minutes": segment, "closed_segments": closed}
    signal = next(s for s in profile_module.build_signals(profile, live) if s["key"] == "ib")
    assert ("未定型" not in signal["label"]) is ready


@pytest.mark.parametrize("at", ["24:00", "13:60", "10:30:45", "-1:30", "noon"])
def test_invalid_replay_time_returns_validation_error(profile_module, minute_frame, at):
    write_minute(profile_module, minute_frame)
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SZ", "date": "2026-12-01", "at": at,
        })
    assert response.status_code == 422


@pytest.mark.parametrize("query", [
    {"segment": 0}, {"segment": 10}, {"segment": 240},
    {"step": "0"}, {"step": "-0.01"}, {"step": "nan"}, {"step": "inf"},
])
def test_invalid_profile_parameters_return_validation_error(
    profile_module, minute_frame, query,
):
    write_minute(profile_module, minute_frame)
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SZ", "date": "2026-12-01", **query,
        })
    assert response.status_code == 422


def test_coarse_index_uses_actual_segment_length_before_computing_ib(
    profile_module, minute_frame,
):
    write_minute(profile_module, minute_frame)
    frame = pl.DataFrame({
        "symbol": ["000001.SH"] * 8,
        "datetime": [datetime(2026, 12, 1, h, m) for h, m in [
            (10, 0), (10, 30), (11, 0), (11, 30),
            (13, 30), (14, 0), (14, 30), (15, 0),
        ]],
        "open": [100.0] * 8, "high": [101.0 + i for i in range(8)],
        "low": [100.0] * 8, "close": [101.0] * 8, "volume": [100.0] * 8,
    })
    folder = profile_module._DATA_DIR / "research/index_minute_30m"
    folder.mkdir(parents=True)
    frame.write_parquet(folder / "000001.SH.parquet")
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "000001.SH", "date": "2026-12-01", "segment": 5,
        })
    assert response.status_code == 200
    result = response.json()
    assert result["segment_minutes"] == 30
    assert result["ib"] == {"high": 102.0, "low": 100.0}
    assert result["letters_legend"][0]["label"] == "A"
    assert not any("数据缺失" in note for note in result["notes"])


def test_sparse_coarse_bars_keep_actual_time_segments(profile_module):
    frame = pl.DataFrame({
        "symbol": ["000001.SH"] * 2,
        "datetime": [datetime(2026, 12, 1, 10, 30), datetime(2026, 12, 1, 13, 30)],
        "open": [10.0, 11.0], "high": [10.5, 12.0], "low": [10.0, 11.0],
        "close": [10.1, 11.5], "volume": [100.0, 200.0],
    })
    result = profile_module.compute_profile(frame, rows_as_segments=True)
    assert result["segments"] == 8
    assert {seg for row in result["profile"] for seg in row["segs"]} == {1, 4}
    assert result["ib"] == {"high": 10.5, "low": 10.0}


def test_historical_profile_does_not_claim_current_market_is_open(
    profile_module, minute_frame, monkeypatch,
):
    monkeypatch.setattr(profile_module, "now_cn", lambda: datetime(
        2026, 12, 7, 10, 0, tzinfo=profile_module._CN_TZ,
    ))
    live = profile_module.build_live(minute_frame, "2026-12-01", 30, 8)
    assert live["phase"] == "closed"
    assert live["market_open"] is False
    assert live["closed_segments"] == 8


def test_market_is_closed_at_fifteen(profile_module):
    assert profile_module.market_phase(datetime(2026, 12, 7, 15, 0))["open"] is False


@pytest.mark.parametrize("step", [1e-10, 1e-310])
def test_dense_grid_is_rejected_before_allocating_cells(
    profile_module, minute_frame, monkeypatch, step,
):
    def forbidden_expansion(*args, **kwargs):
        pytest.fail("超密价格档必须在分配数组前拒绝")

    monkeypatch.setattr(profile_module.pl, "int_ranges", forbidden_expansion)
    with pytest.raises(profile_module.HTTPException) as exc:
        profile_module.compute_profile(minute_frame, step=step)
    assert exc.value.status_code == 422


@pytest.mark.parametrize("counts, poc_index, expected", [
    ([1, 1, 2, 3, 4, 6, 8, 10, 12, 11], 8, "p"),
    ([11, 12, 10, 8, 6, 4, 3, 2, 1, 1], 1, "b"),
    ([1, 2, 3, 6, 8, 9, 8, 6, 3, 1], 5, "D"),
])
def test_shape_labels_match_distribution_orientation(profile_module, counts, poc_index, expected):
    assert profile_module._shape(list(range(10)), counts, poc_index) == expected


def test_etf_only_data_is_discoverable_and_queryable(profile_module, minute_frame):
    frame = minute_frame.with_columns(pl.lit("159001.SZ").alias("symbol"))
    write_minute(profile_module, frame, "kline_etf_minute")
    app = FastAPI()
    profile_module.setup(app)
    with TestClient(app) as client:
        assert client.get("/api/extensions/market.profile/meta").json()["latest"] == "2026-12-01"
        response = client.get("/api/extensions/market.profile/profile", params={
            "symbol": "159001.SZ", "date": "2026-12-01",
        })
    assert response.status_code == 200
    assert response.json()["symbol"] == "159001.SZ"


def test_partial_index_minute_is_not_replaced_by_coarse_full_day(profile_module, minute_frame):
    frame = minute_frame.with_columns(pl.lit("000001.SH").alias("symbol"))
    one_minute = profile_module._DATA_DIR / "research/index_minute/date=2026-12-01"
    one_minute.mkdir(parents=True)
    frame.write_parquet(one_minute / "000001.SH.parquet")
    coarse = profile_module._DATA_DIR / "research/index_minute_30m"
    coarse.mkdir(parents=True)
    frame.with_columns(pl.lit(999.0).alias("high")).write_parquet(coarse / "000001.SH.parquet")
    loaded, source = profile_module.load_index_minute("000001.SH", "2026-12-01")
    assert source == "index_1m"
    assert loaded["high"].max() == pytest.approx(10.03)


def test_index_only_dates_include_coarse_history(profile_module, minute_frame):
    folder = profile_module._DATA_DIR / "research/index_minute_30m"
    folder.mkdir(parents=True)
    minute_frame.write_parquet(folder / "000001.SH.parquet")
    assert profile_module.available_dates() == ["2026-12-01"]


@pytest.mark.parametrize("source", ["index_minute", "index_minute_30m"])
def test_single_index_file_supplies_missing_symbol_and_open(profile_module, minute_frame, source):
    folder = profile_module._DATA_DIR / "research" / source
    if source == "index_minute":
        folder /= "date=2026-12-01"
    folder.mkdir(parents=True)
    minute_frame.drop("symbol", "open").write_parquet(folder / "000001.SH.parquet")
    loaded, _ = profile_module.load_index_minute("000001.SH", "2026-12-01")
    assert loaded["symbol"].unique().to_list() == ["000001.SH"]
    assert loaded["open"].to_list() == loaded["close"].to_list()


@pytest.mark.parametrize("source", ["index_minute", "index_minute_30m"])
def test_index_file_does_not_relabel_another_symbol(profile_module, minute_frame, source):
    folder = profile_module._DATA_DIR / "research" / source
    if source == "index_minute":
        folder /= "date=2026-12-01"
    folder.mkdir(parents=True)
    minute_frame.write_parquet(folder / "000001.SH.parquet")
    with pytest.raises(profile_module.HTTPException) as exc:
        profile_module.load_index_minute("000001.SH", "2026-12-01")
    assert exc.value.status_code == 404


def test_value_area_does_not_jump_over_unvisited_price_levels(profile_module):
    rows = []
    for segment in range(12):
        minute = segment * 15
        hour, offset = (9, 30 + minute) if minute < 120 else (13, minute - 120)
        for shift, price, present in [(0, 10.0, True), (1, 11.0, segment < 8),
                                      (2, 9.99, segment < 7)]:
            if present:
                stamp = datetime(2026, 12, 1, hour + (offset + shift) // 60,
                                 (offset + shift) % 60)
                rows.append({"symbol": "000001.SZ", "datetime": stamp, "open": price,
                             "high": price, "low": price, "close": price, "volume": 100.0})
    result = profile_module.compute_profile(pl.DataFrame(rows), seg_minutes=15, step=0.01)
    assert result["poc"] == pytest.approx(10.0)
    assert result["val"] == pytest.approx(9.99)
    assert result["vah"] == pytest.approx(10.0)
    assert result["total_tpo"] == 27
    assert any(row["tpo"] == 0 and row["segs"] == [] for row in result["profile"])
    assert sum(row["vol"] for row in result["profile"]) == pytest.approx(2700.0)


def test_preopen_auction_data_does_not_finalize_initial_balance(
    profile_module, minute_frame, monkeypatch,
):
    monkeypatch.setattr(profile_module, "now_cn", lambda: datetime(
        2026, 12, 7, 9, 28, tzinfo=profile_module._CN_TZ,
    ))
    frame = minute_frame.head(1).with_columns(
        pl.lit(datetime(2026, 12, 7, 9, 25)).alias("datetime"),
    )
    live = profile_module.build_live(frame, "2026-12-07", 30, 8)
    assert live["phase"] == "pre_open"
    assert live["provisional"] is True
    profile = profile_module.compute_profile(frame)
    signal = next(s for s in profile_module.build_signals(profile, live) if s["key"] == "ib")
    assert "未定型" in signal["label"]
