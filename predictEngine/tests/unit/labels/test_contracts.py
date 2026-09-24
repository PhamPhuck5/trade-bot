from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from predict_engine.labels.contracts import (
    CostModelConfig,
    DirectionLabel,
    ExecutionProxy,
    LabelConfig,
    OutcomeWindow,
)


def test_default_label_and_cost_versions_are_explicit() -> None:
    labels = LabelConfig()
    costs = CostModelConfig()

    assert labels.version == "label_v1"
    assert labels.decision_policy_version == "feature_as_of_v1"
    assert labels.horizons_minutes == (5, 15, 60)
    assert labels.execution_proxy is ExecutionProxy.NEXT_MINUTE_VWAP_V1
    assert labels.effective_lookahead_minutes == 61
    assert costs.version == "research_cost_v1"
    assert costs.direction_threshold_return == Decimal("0.0015")


@pytest.mark.parametrize("horizons", [(), (0, 5), (5, 5), (15, 5)])
def test_horizons_must_be_nonempty_positive_unique_and_sorted(horizons) -> None:
    with pytest.raises(ValidationError):
        LabelConfig(horizons_minutes=horizons)


def test_outcome_window_requires_h_plus_one_prices() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(ValidationError):
        OutcomeWindow(
            decision_time=start,
            horizon_minutes=2,
            label_end_time=start + timedelta(minutes=3),
            prices=(Decimal("100"), Decimal("101")),
            entry_price=Decimal("100"),
            exit_price=Decimal("101"),
            proxy=ExecutionProxy.NEXT_MINUTE_VWAP_V1,
        )


def test_direction_enum_has_exactly_three_classes() -> None:
    assert tuple(DirectionLabel) == (
        DirectionLabel.UP,
        DirectionLabel.FLAT,
        DirectionLabel.DOWN,
    )
