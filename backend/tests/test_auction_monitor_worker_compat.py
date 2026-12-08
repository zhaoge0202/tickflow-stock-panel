"""竞价策略窗口与独立策略线程合并后的业务边界。"""
from datetime import date
from types import SimpleNamespace

import polars as pl
import pytest

from app.services import quote_service
from app.services.quote_service import QuoteService
from app.strategy.monitor import MonitorRuleEngine

TODAY = date(2026, 12, 3)


def test_auction_snapshot_reaches_independent_strategy_workers(monkeypatch):
    service = QuoteService()
    frame = pl.DataFrame({"symbol": ["600519.SH"], "raw_close": [10.0]})
    engine = MonitorRuleEngine()
    engine.set_rules([{"id": "strategy", "type": "strategy", "strategy_id": "example"}])
    service._repo = SimpleNamespace(get_name_map=lambda: {})
    service._app_state = SimpleNamespace(monitor_engine=engine)
    service.get_enriched_today = lambda: (frame, TODAY)
    submitted = []
    service._strategy_workers = SimpleNamespace(
        submit=lambda data, asset_type: submitted.append((data, asset_type)),
    )
    monkeypatch.setattr(quote_service, "cn_today", lambda: TODAY)
    monkeypatch.setattr(service, "_is_continuous_trading", lambda: False)
    monkeypatch.setattr(service, "_is_auction_strategy_window", lambda: True)

    service._submit_strategy_monitors()

    assert len(submitted) == 1
    assert submitted[0][0] is frame
    assert submitted[0][1] == "stock"


@pytest.mark.parametrize("workers_active", [False, True])
def test_auction_poll_filters_price_rules_and_keeps_pending_orders_unmatched(
    monkeypatch, tmp_path, workers_active,
):
    service = QuoteService()
    frame = pl.DataFrame({"symbol": ["600519.SH"], "raw_close": [10.0]})
    engine = MonitorRuleEngine()
    engine.set_rules([
        {"id": "stock_strategy", "type": "strategy", "strategy_id": "example"},
        {"id": "stock_price", "type": "price"},
        {"id": "etf_price", "type": "price", "asset_type": "etf"},
        {"id": "index_price", "type": "price", "asset_type": "index"},
    ])
    evaluated = []

    def evaluate_rule(data, rule, now):
        evaluated.append(rule["id"])
        return [{"rule_id": rule["id"]}]

    monkeypatch.setattr(engine, "_evaluate_rule", evaluate_rule)
    service._repo = SimpleNamespace(
        store=SimpleNamespace(data_dir=tmp_path),
        get_name_map=lambda: {},
        get_enriched_latest_asset=lambda *args, **kwargs: (frame, TODAY),
    )
    service._app_state = SimpleNamespace(monitor_engine=engine, repo=service._repo)
    service._strategy_workers = SimpleNamespace(active=workers_active)
    service.get_enriched_today = lambda: (frame, TODAY)
    monkeypatch.setattr(quote_service, "cn_today", lambda: TODAY)
    monkeypatch.setattr(service, "_is_continuous_trading", lambda: False)
    monkeypatch.setattr(service, "_is_auction_strategy_window", lambda: True)
    delivered = []

    def deliver(events, monitor):
        delivered.extend(events)
        return events

    hooks = []
    guard_calls = []
    monkeypatch.setattr(service, "_deliver_monitor_events", deliver)
    monkeypatch.setattr(service, "_run_paper_hooks", lambda *args, **kwargs: hooks.append(kwargs))
    monkeypatch.setattr(
        "app.services.position_guard.evaluate",
        lambda *args: guard_calls.append(args) or [],
    )

    service._evaluate_monitors(frame, None)

    expected = [] if workers_active else ["stock_strategy"]
    assert evaluated == expected
    assert delivered == [{"rule_id": rule_id} for rule_id in expected]
    assert guard_calls == []
    assert hooks == [{"match_pending": False}]


def test_rule_type_filter_preserves_results_owned_by_strategy_workers(monkeypatch):
    engine = MonitorRuleEngine()
    engine.set_rules([
        {"id": "strategy", "type": "strategy", "strategy_id": "example"},
        {"id": "price", "type": "price"},
    ])
    previous = {"example": {"symbols": ["600519.SH"]}}
    engine._latest_strategy_results = previous
    engine._successful_strategy_runs.add("example")
    monkeypatch.setattr(
        engine, "_evaluate_rule", lambda data, rule, now: [{"rule_id": rule["id"]}],
    )
    frame = pl.DataFrame({"symbol": ["600519.SH"], "raw_close": [10.0]})

    events = engine.evaluate(frame, rule_types=frozenset({"price"}))

    assert events == [{"rule_id": "price"}]
    assert engine.latest_strategy_results() is previous
    assert engine._successful_strategy_runs == {"example"}
    assert engine.evaluate(
        frame, rule_types=frozenset({"strategy"}), include_strategies=False,
    ) == []
    assert engine.latest_strategy_results() is previous


def test_refactored_paper_hooks_keep_webhook_quote_snapshot(monkeypatch, tmp_path):
    service = QuoteService()
    service._app_state = SimpleNamespace(repo=SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path)))
    frame = pl.DataFrame({"symbol": ["600519.SH"], "raw_close": [10.0]})
    quote_extra = pl.DataFrame({"symbol": ["600519.SH"], "change_pct": [0.02]})
    paper_event = {"symbol": "600519.SH", "source": "paper"}
    monkeypatch.setattr("app.strategy.paper.list_account_ids", lambda data_dir: ["test"])
    monkeypatch.setattr("app.strategy.paper.evaluate_intraday", lambda *args, **kwargs: [paper_event])
    monkeypatch.setattr("app.services.alert_store.append_many", lambda *args: None)
    monkeypatch.setattr(service, "_broadcast_alerts", lambda events: None)
    monkeypatch.setattr(service, "_maybe_send_system_notifications", lambda events: None)
    snapshots = []
    monkeypatch.setattr(
        service, "_maybe_send_paper_webhook",
        lambda events, enriched, extra: snapshots.append((events, enriched, extra)),
    )

    service._run_paper_hooks(frame, [], match_pending=True, quote_extra=quote_extra)

    assert len(snapshots) == 1
    assert snapshots[0][0] == [paper_event]
    assert snapshots[0][1] is frame
    assert snapshots[0][2] is quote_extra
