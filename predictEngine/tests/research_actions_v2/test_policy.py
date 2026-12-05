from dataclasses import FrozenInstanceError
from datetime import UTC, datetime

import pytest

from predict_engine.research_actions_v2 import AccountState, Forecast, PolicyConfig, choose_target

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def test_below_cost_edge_stays_flat():
    decision = choose_target(
        Forecast(NOW, NOW, 0.001, 0.01, 15),
        AccountState(1000, 0, 100, 1000),
        PolicyConfig("balanced", 20, 0.02, 0.10),
    )
    assert decision.action == "WAIT"
    assert decision.target_exposure == 0
    assert decision.expected_utility == 0
    with pytest.raises(FrozenInstanceError):
        setattr(decision, "target_exposure", 1)  # noqa: B010


def test_economically_optimal_hold_and_neutral_close():
    config = PolicyConfig("test", 20, 0.20, 0.10, cost_buffer=1)
    long = AccountState(1000, 5, 100, 1000)
    hold = choose_target(Forecast(NOW, NOW, 0.0012, 0.01, 60), long, config)
    close = choose_target(Forecast(NOW, NOW, 0, 0.01, 60), long, config)
    assert hold.action == "HOLD"
    assert hold.target_exposure == 0.5
    assert close.action == "CLOSE_LONG"
    assert close.target_exposure == 0


def test_edge_and_risk_change_fractional_target():
    config = PolicyConfig("test", 20, 0.20, 0.10)
    flat = AccountState(1000, 0, 100, 1000)
    base, higher_edge, higher_risk = [
        choose_target(Forecast(NOW, NOW, edge, risk, 60), flat, config).target_exposure
        for edge, risk in [(0.00165, 0.01), (0.0021, 0.01), (0.00165, 0.02)]
    ]
    assert base == pytest.approx(0.14375)
    assert higher_edge == pytest.approx(0.36875)
    assert higher_risk == pytest.approx(0.0359375)


@pytest.mark.parametrize(
    ("edge", "risk", "current", "equity"),
    [
        (0.004, 0.01, 0, 1000),
        (-0.00183, 0.011, 0.32, 988),
        (0.00154, 0.009, -0.41, 971),
        (0.00012, 0.01, -0.28, 1000),
        (0.0013, 0.004, 0.12, 1000),
        (-0.004, 0, 0, 985),
        (0.001, 0.002, 0, 940),
    ],
)
def test_policy_matches_dense_grid_oracle(edge, risk, current, equity):
    config = PolicyConfig("balanced", 20, 0.02, 0.10)
    forecast = Forecast(NOW, NOW, edge, risk, 60)
    decision = choose_target(
        forecast, AccountState(equity, current * equity / 100, 100, 1000), config
    )
    sigma = max(risk, 0.0001)
    cap = min(1, 0.02 * (60 / 1440) ** 0.5 / sigma) * max(0, 1 - (1 - equity / 1000) / 0.10)

    def objective(x):
        return edge * x - 10 * sigma**2 * x**2 - 0.00075 * abs(x - current) - 0.0006125 * abs(x)

    grid_utility = max(objective(cap * (i / 10000 - 1)) for i in range(20001))
    assert -cap - 1e-15 <= decision.target_exposure <= cap + 1e-15
    assert decision.expected_utility == pytest.approx(
        objective(decision.target_exposure), abs=1e-14
    )
    assert decision.expected_utility >= grid_utility - 1e-14


def test_volatility_and_drawdown_caps_dominate_hold_even_without_new_edge():
    config = PolicyConfig("balanced", 20, 0.02, 0.10)
    forecast = Forecast(NOW, NOW, 0.003, 0.01, 60)
    reduce = choose_target(forecast, AccountState(950, 5, 100, 1000), config)
    stop = choose_target(forecast, AccountState(900, 5, 100, 1000), config)
    assert reduce.action == "REDUCE_LONG"
    assert reduce.target_exposure == pytest.approx(0.2041241452319315)
    assert stop.action == "CLOSE_LONG"
    assert stop.reason == "drawdown_stop"
    assert stop.target_exposure == 0
