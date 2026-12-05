from datetime import UTC, datetime, timedelta

import pytest

from predict_engine.research_actions_v2 import (
    Forecast,
    FundingPayment,
    MarketBar,
    PolicyConfig,
    simulate,
)

BEGIN = datetime(2026, 1, 1, tzinfo=UTC)
CONFIG = PolicyConfig("test", 20, 0.20, 0.10)


def t(minute, seconds=0):
    return BEGIN + timedelta(minutes=minute, seconds=seconds)


def forecast(minute, edge=0.003, *, horizon=5, quality=True):
    return Forecast(t(minute), t(minute), edge, 0.01, horizon, quality)


def bars(*prices):
    return [MarketBar(t(i), t(i), price) for i, price in enumerate(prices)]


def test_next_bar_only_and_terminal_close_override_pending_entry():
    result = simulate([forecast(0), forecast(2, -0.004)], bars(100, 110, 120, 130), [], CONFIG)
    first, last = result["fills"]
    assert first["event_time"] == t(1)
    assert first["decision_time"] == t(0)
    assert first["mark_price"] == 110
    assert last["event_time"] == t(3)
    assert last["action"] == "CLOSE_LONG"
    assert last["reason"] == "terminal"
    assert result["summary"]["complete"]
    assert result["summary"]["trade_count"] == 1
    assert result["equity"][-1]["position_qty"] == 0


def test_late_bar_cannot_be_filled_before_it_is_observed_or_be_the_decision_bar():
    market = [
        MarketBar(t(0), t(0), 100),
        MarketBar(t(1), t(1, 5), 102),
        MarketBar(t(2), t(2, 7), 103),
        MarketBar(t(3), t(3), 104),
    ]
    result = simulate([forecast(1)], market, [], CONFIG)
    first = result["fills"][0]
    assert first["event_time"] == t(2, 7)
    assert first["bar_end_time"] == t(2)
    assert first["mark_price"] == 103


def test_future_forecast_is_rejected_and_unobserved_terminal_price_is_never_used():
    with pytest.raises(ValueError, match="forecast"):
        simulate([Forecast(t(0), t(1), 0.004, 0.01, 5)], bars(100, 101), [], CONFIG)

    market = [*bars(100, 101, 102), MarketBar(t(3), t(4), 130)]
    result = simulate([forecast(0)], market, [], CONFIG, end=t(3))
    assert [r["event_time"] for r in result["fills"]] == [t(1)]
    assert result["equity"][-1]["mark_price"] == 102
    assert not result["summary"]["complete"]
    assert result["summary"]["ending_equity"] is None
    assert result["summary"]["net_pnl"] is None
    assert result["summary"]["last_known_equity"] == result["equity"][-1]["equity"]


def test_stale_forecast_closes_and_bad_forecast_does_not_extend_freshness():
    result = simulate(
        [forecast(0, horizon=2), forecast(2, quality=False)], bars(*([100] * 6)), [], CONFIG
    )
    opening, close = result["fills"]
    assert opening["event_time"] == t(1)
    assert close["event_time"] == t(3)
    assert close["reason"] == "stale_forecast"
    assert result["summary"]["staleness_count"] == 1


def test_expired_pending_forecast_cannot_open_into_a_gap():
    market = [MarketBar(t(0), t(0), 100), MarketBar(t(4), t(4), 100), MarketBar(t(5), t(5), 100)]
    result = simulate([forecast(0, horizon=2)], market, [], CONFIG)
    assert result["fills"] == []
    assert result["summary"]["complete"]


def test_drawdown_stop_closes_next_bar_and_remains_latched_after_recovery():
    result = simulate(
        [forecast(0, 0.01), forecast(2, 0.01), forecast(4, 0.01), forecast(5, 0.01)],
        bars(100, 100, 70, 111, 112, 113, 114),
        [],
        CONFIG,
    )
    opening, close = result["fills"]
    assert opening["event_time"] == t(1)
    assert close["event_time"] == t(3)
    assert close["reason"] == "drawdown_stop"
    assert result["summary"]["risk_stop_count"] == 1
    assert result["summary"]["ending_equity"] > 1000


def test_adjacent_forecast_batches_share_account_and_marks_never_repeat_an_order():
    first_fold = [forecast(0)]
    second_fold = [forecast(3, 0.004)]
    result = simulate([*first_fold, *second_fold], bars(100, 101, 102, 103, 104, 105), [], CONFIG)
    opening, addition, close = result["fills"]
    assert [opening["event_time"], addition["event_time"], close["event_time"]] == [
        t(1),
        t(4),
        t(5),
    ]
    assert opening["action"] == "OPEN_LONG"
    assert addition["action"] == "ADD_LONG"
    assert result["equity"][2]["position_qty"] == opening["position_qty"]
    assert result["equity"][3]["position_qty"] == opening["position_qty"]
    assert result["summary"]["trade_count"] == 1


def test_funding_uses_half_open_holding_and_terminal_boundary():
    market = bars(100, 100, 100, 100, 100)
    funding = [
        FundingPayment(t(0), 0.30, 100),
        FundingPayment(t(1), 0.001, 102),
        FundingPayment(t(2, 15), -0.002, 103),
        FundingPayment(t(3), 0.001, 101),
        FundingPayment(t(4), 0.30, 100),
    ]
    result = simulate([forecast(0), forecast(2, -0.004)], market, funding, CONFIG)
    opening, reversal, closing = result["fills"]
    expected = -opening["position_qty"] * (0.001 * 102 - 0.002 * 103)
    expected -= reversal["position_qty"] * 0.001 * 101
    assert reversal["action"] == "REVERSE"
    assert result["summary"]["funding_pnl"] == pytest.approx(expected)
    assert [r["event_time"] for r in result["equity"] if r["funding_pnl"]] == [t(1), t(2, 15), t(3)]
    debit = next(row for row in result["equity"] if row["event_time"] == t(1))
    assert debit["funding_rate"] == 0.001 and debit["funding_mark_price"] == 102
    assert closing["position_qty"] == 0
    assert result["summary"]["ending_equity"] == pytest.approx(
        1000
        + expected
        - sum(row["delta_qty"] * row["fill_price"] + row["fee"] for row in result["fills"])
    )
    assert result["summary"]["gross_pnl"] == pytest.approx(0, abs=1e-12)
    assert (
        simulate([forecast(0), forecast(2, -0.004)], market, funding, CONFIG, trace=False)[
            "summary"
        ]
        == result["summary"]
    )


def test_upward_mark_drift_cannot_keep_short_above_gross_limit():
    config = PolicyConfig("test", 20, 0.20, 0.90)
    result = simulate([forecast(0, -0.01)], bars(100, 100, 110, 112, 115), [], config)
    opening, reduction, close = result["fills"]
    assert opening["action"] == "OPEN_SHORT"
    assert reduction["action"] == "REDUCE_SHORT"
    assert reduction["reason"] == "gross_limit"
    assert reduction["event_time"] == t(3)
    exposure = next(row["exposure"] for row in result["equity"] if row["event_time"] == t(3))
    assert exposure == pytest.approx(-1)
    assert close["reason"] == "terminal"


def test_independent_window_excludes_earlier_forecasts():
    result = simulate([forecast(0, 0.01)], bars(100, 110, 120, 130), [], CONFIG, start=t(1))
    assert result["summary"]["complete"]
    assert result["summary"]["ending_equity"] == 1000
    assert result["fills"] == []


def test_late_older_bar_cannot_replace_a_newer_mark():
    market = [
        MarketBar(t(0), t(0), 100),
        MarketBar(t(1), t(3), 50),
        MarketBar(t(2), t(2), 102),
        MarketBar(t(4), t(4), 104),
    ]
    result = simulate([forecast(0)], market, [], CONFIG)
    assert [r["mark_price"] for r in result["equity"]] == [100, 102, 104]
    assert [r["event_time"] for r in result["fills"]] == [t(2), t(4)]


def test_fresh_hold_decision_does_not_send_another_order():
    result = simulate([forecast(0), forecast(2)], bars(100, 100, 100, 100, 100), [], CONFIG)
    assert [(row["event_time"], row["action"]) for row in result["actions"]] == [
        (t(0), "OPEN_LONG"),
        (t(2), "HOLD"),
        (t(4), "CLOSE_LONG"),
    ]
    assert [r["event_time"] for r in result["fills"]] == [t(1), t(4)]


def test_minute_forecasts_preserve_orders_for_late_bars():
    market = [MarketBar(t(i), t(i, 5), 100) for i in range(6)]
    result = simulate([forecast(i) for i in range(5)], market, [], CONFIG)
    opening, closing = result["fills"]
    assert (opening["decision_time"], opening["event_time"]) == (t(0), t(1, 5))
    assert (closing["position_qty"], closing["event_time"]) == (0, t(5, 5))
    intervening = next(row for row in result["actions"] if row["event_time"] == t(1))
    assert intervening["action"] == "WAIT"
    assert intervening["reason"] == "order_pending"


def test_pending_order_expires_under_newer_valid_forecasts():
    market = [
        MarketBar(t(0), t(0), 100),
        MarketBar(t(2), t(2, 5), 100),
        MarketBar(t(4), t(4, 5), 100),
        MarketBar(t(5), t(5, 5), 100),
    ]
    forecasts = [forecast(0, horizon=2), forecast(1, -0.01), forecast(3, -0.01)]
    result = simulate(forecasts, market, [], CONFIG)
    opening, closing = result["fills"]
    assert opening["action"] == "OPEN_SHORT"
    assert (opening["decision_time"], opening["event_time"]) == (t(3), t(4, 5))
    assert closing["event_time"] == t(5, 5)


def test_gross_limit_recovery_cannot_add_to_existing_position():
    config = PolicyConfig("test", 20, 0.20, 0.90)
    result = simulate([forecast(0, -0.01)], bars(100, 100, 110, 95, 95), [], config)
    opening, closing = result["fills"]
    assert opening["action"] == "OPEN_SHORT"
    assert closing["action"] == "CLOSE_SHORT" and closing["reason"] == "terminal"
    breach, recovered = result["equity"][2:4]
    assert breach["exposure"] < -1 < recovered["exposure"]
    assert recovered["position_qty"] == breach["position_qty"] == opening["position_qty"]
    assert result["summary"]["reason_counts"]["gross_limit"] == 1
