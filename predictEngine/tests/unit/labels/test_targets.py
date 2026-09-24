from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import log, sqrt

import pytest

from predict_engine.labels.contracts import (
    CostModelConfig,
    DirectionLabel,
    ExecutionProxy,
    OutcomeWindow,
)
from predict_engine.labels.targets import generate_targets


def window(prices: tuple[str, ...]) -> OutcomeWindow:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    values = tuple(Decimal(price) for price in prices)
    return OutcomeWindow(
        decision_time=decision,
        horizon_minutes=len(values) - 1,
        label_end_time=decision + timedelta(minutes=len(values)),
        prices=values,
        entry_price=values[0],
        exit_price=values[-1],
        proxy=ExecutionProxy.NEXT_MINUTE_VWAP_V1,
    )


def test_return_and_realized_risk_formulas() -> None:
    result = generate_targets(window(("100", "101", "102")), CostModelConfig())

    expected_risk = sqrt(log(101 / 100) ** 2 + log(102 / 101) ** 2)
    assert result.forward_return == pytest.approx(0.02)
    assert result.realized_risk == pytest.approx(expected_risk)
    assert result.direction is DirectionLabel.UP


@pytest.mark.parametrize(
    ("exit_price", "expected"),
    [
        ("100.15", DirectionLabel.FLAT),
        ("99.85", DirectionLabel.FLAT),
        ("100.1501", DirectionLabel.UP),
        ("99.8499", DirectionLabel.DOWN),
    ],
)
def test_direction_threshold_is_strict_and_symmetric(exit_price, expected) -> None:
    result = generate_targets(window(("100", exit_price)), CostModelConfig())
    assert result.direction is expected


def test_cost_version_change_can_change_direction() -> None:
    outcome = window(("100", "100.2"))

    cheap = generate_targets(outcome, CostModelConfig())
    expensive = generate_targets(
        outcome,
        CostModelConfig(
            version="research_cost_v2",
            round_trip_cost_bps=Decimal("20"),
            safety_margin_bps=Decimal("5"),
        ),
    )

    assert cheap.direction is DirectionLabel.UP
    assert expensive.direction is DirectionLabel.FLAT
