from datetime import timedelta

import pytest

from predict_engine.runtime.config import LateRequestAction, RuntimePolicy
from predict_engine.runtime.contracts import HealthState, ModelRole, PredictionStatus
from predict_engine.runtime.features import HorizonInputAssessor
from predict_engine.runtime.health import evaluate_advisory_health, evaluate_request_time
from predict_engine.runtime.routing import route_model
from tests.support.runtime import NOW, FixtureBundle, health_rows


@pytest.mark.parametrize(
    ("seconds", "policy", "allowed", "effective", "reason", "warnings"),
    [
        (
            -1800,
            RuntimePolicy(maximum_request_delay_seconds=60),
            True,
            -1800,
            None,
            ("REQUEST_LATE",),
        ),
        (
            -1800,
            RuntimePolicy(
                maximum_request_delay_seconds=60, late_request_action=LateRequestAction.BLOCK
            ),
            False,
            -1800,
            "REQUEST_DELAY_EXCEEDED",
            (),
        ),
        (
            2,
            RuntimePolicy(maximum_future_skew_seconds=5),
            True,
            0,
            None,
            ("AS_OF_CLOCK_SKEW_CLAMPED",),
        ),
        (6, RuntimePolicy(maximum_future_skew_seconds=5), False, 0, "AS_OF_IN_FUTURE", ()),
    ],
)
def test_request_time_policy_never_relaxes_pit_cutoff(
    seconds, policy, allowed, effective, reason, warnings
):
    result = evaluate_request_time(
        as_of=NOW + timedelta(seconds=seconds), received_at=NOW, policy=policy
    )
    assert (result.allowed, result.effective_as_of, result.reason, result.warnings) == (
        allowed,
        NOW + timedelta(seconds=effective),
        reason,
        warnings,
    )


def test_unsafe_health_blocks_and_unknown_is_configurable():
    assert not evaluate_advisory_health(HealthState.UNSAFE, RuntimePolicy()).allowed
    assert evaluate_advisory_health(HealthState.UNKNOWN, RuntimePolicy()).warnings == (
        "HEALTH_UNKNOWN",
    )
    assert not evaluate_advisory_health(
        HealthState.UNKNOWN, RuntimePolicy(block_unknown_health=True)
    ).allowed


@pytest.mark.parametrize(
    ("partial", "delay", "role"),
    [
        (False, False, ModelRole.PRIMARY),
        (True, False, ModelRole.FALLBACK),
        (False, True, ModelRole.FALLBACK),
        (True, True, ModelRole.FALLBACK),
    ],
)
def test_router_uses_validated_intersection_for_single_and_combined_classes(partial, delay, role):
    c = FixtureBundle().capabilities
    result = route_model(
        HorizonInputAssessor().assess(health_rows(c, partial=partial, delay=delay), c), c
    )
    assert (result.status, result.role) == (PredictionStatus.PREDICTED, role)


def test_primary_only_degradation_abstains():
    c = FixtureBundle(primary_only=True).capabilities
    result = route_model(HorizonInputAssessor().assess(health_rows(c, partial=True), c), c)
    assert result.status == PredictionStatus.NO_PREDICTION
    assert result.reason == "FALLBACK_NOT_VALIDATED"


def test_schema_corruption_never_routes_fallback():
    c = FixtureBundle().capabilities
    rows = health_rows(c)
    key = next(iter(rows))
    rows[key] = rows[key].model_copy(update={"feature_coverage": {}})
    result = route_model(HorizonInputAssessor().assess(rows, c), c)
    assert result.status == PredictionStatus.FAILED
    assert result.role is None


def test_unvalidated_condition_or_failed_fallback_abstains():
    c = FixtureBundle().capabilities
    a = HorizonInputAssessor().assess(health_rows(c, partial=True), c)
    unsupported = route_model(a.model_copy(update={"material_classes": ("unknown",)}), c)
    failed = route_model(a.model_copy(update={"all_fallback_passed": False}), c)
    assert unsupported.reason == "UNSUPPORTED_INPUT_CONDITION"
    assert failed.reason == "FALLBACK_CONTRACT_FAILED"
