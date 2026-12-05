from datetime import UTC, datetime, timedelta

import numpy as np
import pytest

from predict_engine.research_actions_v2.contracts import (
    Forecast,
    FundingPayment,
    MarketBar,
    PolicyConfig,
)
from predict_engine.research_actions_v2.experiment import (
    active_profit,
    fixed_allocation,
    reconcile,
)
from predict_engine.research_actions_v2.models import fit_mean
from predict_engine.research_actions_v2.simulation import simulate


def test_no_trade_is_not_eligible_for_profitable_strategy():
    assert not active_profit({"net_pnl": 0.0, "trade_count": 0, "complete": True})
    assert not active_profit({"net_pnl": 10.0, "trade_count": 0, "complete": True})
    assert not active_profit({"net_pnl": 10.0, "trade_count": 2, "complete": False})
    assert active_profit({"net_pnl": 10.0, "trade_count": 2, "complete": True})


def test_passive_opening_holds_without_forecasts_until_account_end():
    start = datetime(2026, 4, 1, tzinfo=UTC)
    times = [start + timedelta(minutes=i) for i in range(4)]
    bars = [MarketBar(time, time, 100.0 + i) for i, time in enumerate(times)]
    config = PolicyConfig("passive", 0, 1, 1, fee_rate=0, slippage=0)
    replay = simulate([], bars, [], config, start=start, end=times[-1], opening_target=1.0)
    opened, closed = replay["fills"]
    assert opened["decision_time"] == start
    assert opened["event_time"] == times[1]
    assert opened["reason"] == "passive_open"
    assert closed["reason"] == "terminal"
    assert replay["summary"]["net_pnl"] == pytest.approx(2000 / 101)


def test_real_model_fixed_control_keeps_units_across_fold_change_and_settles_after_fill():
    left = datetime(2026, 4, 14, 22, tzinfo=UTC)
    times = [left + timedelta(minutes=i) for i in range(6)]
    market = [MarketBar(time, time, 100.0 + i) for i, time in enumerate(times)]
    x = np.array([[1.0], [2.0], [3.0], [4.0]])
    first, second = [fit_mean("ridge", x, np.full(4, m)) for m in (0.04, 0.03)]
    forecasts = [
        Forecast(time, time, float(model.predict([[2.0]])[0]), 0.002, 5)
        for time, model in ((times[0], first), (times[2], second))
    ]
    payment = FundingPayment(times[1], 0.001, 101.0)
    config = PolicyConfig("test", 20, 0.04, 0.2, fee_rate=0, slippage=0)
    replay = simulate(
        forecasts,
        market,
        [payment],
        config,
        start=left,
        end=times[-1],
        decision_policy=fixed_allocation,
    )
    opened, closed = replay["fills"]
    assert opened["decision_time"] == times[0]
    assert opened["event_time"] == times[1]
    assert opened["delta_qty"] == pytest.approx(250 / 101)
    assert closed["event_time"] == times[5]
    assert closed["delta_qty"] == -opened["delta_qty"]
    assert next(a for a in replay["actions"] if a["event_time"] == times[2])["action"] == "HOLD"
    assert replay["summary"]["funding_pnl"] == pytest.approx(-0.25)
    assert replay["summary"]["net_pnl"] == pytest.approx(250 / 101 * 4 - 0.25)
    assert abs(reconcile(replay, [payment], left, times[-1])["equity_error"]) < 1e-9
