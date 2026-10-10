from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from predict_engine.experiments.contracts import ModelInputContract as FrozenContract
from predict_engine.runtime.config import LateRequestAction, RuntimePolicy
from predict_engine.runtime.contracts import (
    DirectionTaskOutput,
    ModelInputContract,
    PredictionRequest,
    RiskTaskOutput,
    TaskPredictions,
)
from tests.support.phase3 import BTC


def test_canonical_contract_is_preserved_without_rewriting_identity() -> None:
    assert ModelInputContract is FrozenContract


@pytest.mark.parametrize("horizons", [(), (15, 5), (5, 5), (0,), (-5,)])
def test_invalid_horizons_are_rejected(horizons: tuple[int, ...]) -> None:
    with pytest.raises(ValidationError, match="horizons_must_be_positive_sorted_unique"):
        PredictionRequest(
            instrument=BTC, as_of=datetime.now(UTC), horizons_minutes=horizons, batches=()
        )


@pytest.mark.parametrize(
    "probabilities",
    [(0.8, 0.4, 0.1), (0.7, float("nan"), 0.3), (-0.1, 0.2, 0.9), (0.0, 0.0, float("inf"))],
)
def test_invalid_direction_outputs_fail_closed(probabilities: tuple[float, float, float]) -> None:
    with pytest.raises(ValidationError):
        DirectionTaskOutput(probabilities=probabilities)


@pytest.mark.parametrize("risk", [-0.01, float("inf"), float("nan")])
def test_invalid_risk_outputs_fail_closed(risk: float) -> None:
    with pytest.raises(ValidationError):
        RiskTaskOutput(predicted_realized_risk=risk)


def test_fusion_output_must_be_finite_and_bounded() -> None:
    with pytest.raises(ValidationError):
        TaskPredictions(
            direction_probabilities=(0.2, 0.3, 0.5),
            expected_forward_return=0.01,
            predicted_realized_risk=0.02,
            fused_score=float("nan"),
        )


def test_default_late_request_policy_preserves_historical_cutoff() -> None:
    policy = RuntimePolicy()
    assert policy.maximum_request_delay_seconds is None
    assert policy.late_request_action == LateRequestAction.WARN
    assert policy.maximum_future_skew_seconds == 0
