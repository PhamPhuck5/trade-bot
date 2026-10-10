from math import nan

import pytest

from predict_engine.features.contracts import FeatureSourceQuality
from predict_engine.runtime.features import (
    ContractEvaluator,
    ContractFailureKind,
    HorizonInputAssessor,
    PredictorProjector,
    RuntimeFeatureAssembler,
    pipeline_key,
)
from tests.support.phase3 import BTC, feature_row
from tests.support.runtime import NOW, FixtureBundle, batches, contract, health_rows


@pytest.mark.parametrize(
    "mutation",
    [
        {"ages_seconds": {"return_1m": -1.0}},
        {"ages_seconds": {"return_1m": nan}},
        {"ages_seconds": {"return_1m": float("inf")}},
        {"ages_seconds": {"return_1m": None}},
        {"feature_coverage": {"return_1m": nan}},
        {"feature_coverage": {"return_1m": 1.1}},
        {"feature_coverage": {}},
        {"missing": {"return_1m": None}},
        {"missing": {"return_1m": True}},
        {"values": {"return_1m": float("inf")}},
        {"feature_source_quality": {"return_1m": FeatureSourceQuality.MISSING}},
    ],
)
def test_malformed_health_is_invalid_never_data_degradation(mutation):
    row = feature_row(NOW).model_copy(update=mutation)
    assessment = ContractEvaluator().evaluate(row, contract(names=("return_1m",)))
    assert not assessment.passed
    assert assessment.failure_kind == ContractFailureKind.INVALID


def test_missing_feature_map_key_is_invalid():
    assessment = ContractEvaluator().evaluate(feature_row(NOW), contract())
    assert assessment.failure_kind == ContractFailureKind.INVALID


def test_projector_preserves_frozen_order_and_nan_mask_pair():
    row = feature_row(NOW)
    values = PredictorProjector().project(row, ("m__return_1m", "f__return_1m", "a__return_1m"))
    assert values == (0.0, 0.01, 0.0)
    with pytest.raises(ValueError, match="MODEL_INPUT_CONTRACT_MISMATCH"):
        PredictorProjector().project(row, ("f__unknown",))


def test_real_pit_build_caches_only_identical_pipeline_specs():
    c = FixtureBundle().capabilities
    spec = c.bindings["direction"]["PRIMARY"].pipeline
    other = spec.model_copy(
        update={"config": {"version": "market_v1", "return_windows_minutes": [1, 5]}}
    )
    rows = RuntimeFeatureAssembler().build_required(
        batches=batches(), instrument=BTC, as_of=NOW, pipelines=(spec, spec, other)
    )
    assert len(rows) == 2
    assert "return_60m" in rows[pipeline_key(spec)].values
    assert "return_60m" not in rows[pipeline_key(other)].values
    assert rows[pipeline_key(spec)].as_of == NOW


def test_global_missing_unused_funding_keeps_all_primary_tasks_eligible():
    c = FixtureBundle().capabilities
    rows = RuntimeFeatureAssembler().build_required(
        batches=batches(),
        instrument=BTC,
        as_of=NOW,
        pipelines=tuple(b.pipeline for roles in c.bindings.values() for b in roles.values()),
    )
    result = HorizonInputAssessor().assess(rows, c)
    assert result.all_primary_passed
    assert rows[next(iter(rows))].missing["funding_rate"]


def test_primary_only_degradation_never_accesses_absent_fallback():
    c = FixtureBundle(primary_only=True).capabilities
    spec = c.bindings["direction"]["PRIMARY"].pipeline
    row = feature_row(NOW)
    result = HorizonInputAssessor().assess({pipeline_key(spec): row}, c)
    assert result.primary_failure_kind == ContractFailureKind.INVALID
    assert result.fallback_by_task == {}


@pytest.mark.parametrize(
    ("partial", "delay", "conditions"),
    [
        (True, False, ("partial_core_window",)),
        (False, True, ("bounded_delay",)),
        (True, True, ("bounded_delay", "partial_core_window")),
    ],
)
def test_contract_relative_degradation_preserves_material_classes(partial, delay, conditions):
    c = FixtureBundle().capabilities
    result = HorizonInputAssessor().assess(health_rows(c, partial=partial, delay=delay), c)
    assert result.primary_failure_kind == ContractFailureKind.DEGRADATION
    assert result.all_fallback_passed
    assert result.material_classes == conditions


def test_primary_only_valid_degradation_returns_no_fallback_assessment():
    c = FixtureBundle(primary_only=True).capabilities
    result = HorizonInputAssessor().assess(health_rows(c, partial=True), c)
    assert result.primary_failure_kind == ContractFailureKind.DEGRADATION
    assert not result.all_fallback_passed
    assert result.reasons[-1] == "fallback_not_present"


def test_condition_serialization_is_canonical_for_process_replay():
    from predict_engine.runtime.features import ContractAssessment

    result = ContractAssessment(
        passed=False,
        failure_kind=ContractFailureKind.DEGRADATION,
        conditions=frozenset({"bounded_delay", "partial_core_window", "a_custom", "z_custom"}),
    )
    assert result.model_dump(mode="json")["conditions"] == [
        "a_custom",
        "bounded_delay",
        "partial_core_window",
        "z_custom",
    ]
