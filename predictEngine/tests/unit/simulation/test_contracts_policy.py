from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from predict_engine.simulation.contracts import PredictionEvent, SimulationConfig, SimulationError
from predict_engine.simulation.policy import target_intent


def signal(**changes):
    fields = dict(
        decision_time=datetime(2026, 1, 1, tzinfo=UTC),
        available_time=datetime(2026, 1, 1, tzinfo=UTC),
        fold_id="f1",
        instrument="BTC",
        market_type="usd_m_perpetual",
        horizon_minutes=5,
        path_id="natural",
        role="primary",
        status="PASS",
        fused_score=0.2,
        base_example_id="e1",
        variant_id="v1",
    )
    return PredictionEvent(**(fields | changes))


@pytest.mark.parametrize(
    "score,market,expected",
    [
        (0.2, "usd_m_perpetual", 1),
        (-0.2, "usd_m_perpetual", -1),
        (-0.2, "spot", 0),
        (0.19, "spot", 0),
        (0.0, "usd_m_perpetual", 0),
    ],
)
def test_threshold_boundaries(score, market, expected):
    assert target_intent(signal(fused_score=score, market_type=market), 0.2) == expected


@pytest.mark.parametrize(
    "status",
    [
        "NO_PREDICTION",
        "ANOMALY_GATE_BLOCKED",
        "FUSION_UNAVAILABLE",
        "MODEL_FAILURE",
        "SCHEMA_FAILURE",
        "UNSUPPORTED_CONDITION",
    ],
)
def test_failed_signal_stale_score_holds(status):
    assert target_intent(signal(status=status, fused_score=0.9), 0.2) is None


def test_missing_score_holds_and_suspicious_warning_is_preserved():
    assert target_intent(signal(fused_score=None), 0.2) is None
    event = signal(warnings=("SUSPICIOUS",))
    assert target_intent(event, 0.2) == 1
    assert event.warnings == ("SUSPICIOUS",)


def test_unsupported_market_has_explicit_reason():
    with pytest.raises(SimulationError) as caught:
        target_intent(signal(market_type="unknown"), 0.2)
    assert caught.value.code == "MARKET_MODE_UNSUPPORTED"


@pytest.mark.parametrize(
    "changes",
    [
        dict(cadence_minutes=0),
        dict(cadence_minutes=1.5),
        dict(execution_delay_minutes=-1),
        dict(round_trip_cost_bps=float("nan")),
        dict(threshold_grid=(0.3, 0.2)),
        dict(universe=("BTC", "BTC")),
        dict(universe=()),
    ],
)
def test_malformed_config_rejected(changes):
    with pytest.raises(ValidationError):
        SimulationConfig(**(dict(horizon_minutes=5, universe=("BTC",)) | changes))


def test_domain_is_frozen_and_naive_time_rejected():
    event = signal()
    with pytest.raises(ValidationError):
        event.status = "NO_PREDICTION"
    with pytest.raises(ValidationError):
        signal(decision_time=datetime(2026, 1, 1))


def test_nan_score_and_threshold_rejected():
    with pytest.raises(SimulationError) as caught:
        target_intent(signal(fused_score=float("nan")), 0.2)
    assert caught.value.code == "BUNDLE_MANIFEST_MISMATCH"
    with pytest.raises((ValueError, SimulationError)):
        target_intent(signal(), float("nan"))


def test_unknown_status_is_a_contract_violation():
    with pytest.raises(SimulationError) as caught:
        target_intent(signal(status="UNKNOWN"), 0.2)
    assert caught.value.code == "BUNDLE_MANIFEST_MISMATCH"


def test_policy_uses_declared_grid_and_default_support():
    from predict_engine.simulation.contracts import PolicyConfig

    config = SimulationConfig(horizon_minutes=5, universe=("BTC",))
    policy = PolicyConfig(config=config, threshold=0.2)
    assert policy.config.min_folds == 5
    assert policy.config.min_predictions_per_instrument == 100
    assert policy.config.threshold_grid == (0.1, 0.2, 0.3, 0.4, 0.5)
    with pytest.raises(ValidationError):
        PolicyConfig(config=config, threshold=0.25)


def test_canonical_usd_m_perpetual_market_can_short():
    assert target_intent(signal(market_type="usd_m_perpetual", fused_score=-0.2), 0.2) == -1
