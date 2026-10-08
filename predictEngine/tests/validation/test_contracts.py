import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from predict_engine.validation.contracts import (
    ArtifactRef,
    EvaluationError,
    SliceConfig,
    StressConfig,
    ValidationGateConfig,
    evaluation_id,
)


def gates():
    return json.loads(Path("config/phase06_2026_v1.json").read_text())["gates"]


def test_gate_config_has_no_hidden_defaults():
    payload = gates()
    payload.pop("bootstrap_block_days")
    with pytest.raises(EvaluationError, match="VALIDATION_GATE_CONFIG_INCOMPLETE"):
        ValidationGateConfig.from_payload(payload)


@pytest.mark.parametrize(
    "field,value",
    [
        ("min_calendar_days", 0),
        ("bootstrap_confidence", 1),
        ("max_drawdown", float("nan")),
        ("bootstrap_seed", -1),
    ],
)
def test_invalid_gates_fail_closed(field, value):
    payload = gates()
    payload[field] = value
    with pytest.raises(EvaluationError):
        ValidationGateConfig.from_payload(payload)


@pytest.mark.parametrize("value", ["C:/secret/model", "../model", "https://host/model"])
def test_artifact_refs_are_opaque(value):
    with pytest.raises(ValidationError):
        ArtifactRef(artifact_id=value, sha256="a" * 64, kind="dataset", schema_version=1)


def test_identity_is_order_independent_and_excludes_own_id():
    assert evaluation_id({"a": 1, "b": 2}) == evaluation_id(
        {"b": 2, "a": 1, "evaluation_id": "old"}
    )
    assert evaluation_id({"a": 1}) != evaluation_id({"a": 2})


def test_mandatory_class_cannot_be_empty():
    payload = json.loads(Path("config/phase06_2026_v1.json").read_text())["slices"]
    payload["mandatory_classes"] = []
    with pytest.raises(ValidationError):
        SliceConfig.model_validate(payload)


def test_stress_grid_uses_manifest_horizons():
    payload = json.loads(Path("config/phase06_2026_v1.json").read_text())["stress"]
    stress = StressConfig.model_validate(payload)
    assert stress.burst_grid((7, 30)) == (1, 5, 15, 60)
    assert stress.burst_grid((7, 90)) == (1, 5, 15, 60, 180)


def test_naive_time_is_rejected():
    from predict_engine.validation.contracts import TemporalSlice

    with pytest.raises(ValidationError):
        TemporalSlice(period_id="oos", start="2026-01-01T00:00:00", end="2026-02-01T00:00:00Z")


def test_checked_roots_are_not_serialized(tmp_path):
    from predict_engine.validation.contracts import CheckedEvaluation

    from .support import fixture_request

    checked = CheckedEvaluation(
        request=fixture_request(),
        verified_refs=(),
        metadata={},
        roots={"private": tmp_path},
        status="SOURCES_READY",
    )
    assert "roots" not in checked.model_dump(mode="json")
    assert str(tmp_path) not in checked.model_dump_json()


def test_request_can_represent_blocked_generation():
    from .support import fixture_request

    request = fixture_request()
    assert request.phase05.artifact_id == "phase05"
    assert request.candidate_bundles == ()
    assert request.horizons is None


def test_gate_config_is_frozen():
    config = ValidationGateConfig.from_payload(gates())
    with pytest.raises(ValidationError):
        config.min_calendar_days = 1


def test_manifest_identity_binds_config():
    from .support import fixture_manifest

    first = fixture_manifest()
    changed = fixture_manifest(simulator_version="phase055_v2")
    assert first.evaluation_id != changed.evaluation_id
    payload = first.model_dump(mode="json")
    payload["simulator_version"] = "tampered"
    from predict_engine.validation.contracts import EvaluationManifest

    with pytest.raises(EvaluationError, match="EVALUATION_MANIFEST_INVALID"):
        EvaluationManifest.from_payload(payload)


def test_unavailable_never_contains_prediction():
    from .support import fixture_prediction

    with pytest.raises(ValidationError):
        fixture_prediction(role="UNAVAILABLE", prediction_status="NO_PREDICTION")
    prediction = fixture_prediction(
        role="UNAVAILABLE",
        prediction_status="NO_PREDICTION",
        raw_probabilities=None,
        calibrated_probabilities=None,
        fused_score=None,
    )
    assert prediction.fused_score is None


def test_anomaly_hold_keeps_native_evidence_separate():
    from .support import fixture_prediction

    prediction = fixture_prediction(signal_status="ANOMALY_GATE_BLOCKED", anomaly_state="UNSAFE")
    assert prediction.raw_probabilities is not None
    assert prediction.prediction_status == "AVAILABLE"


@pytest.mark.parametrize(
    "enabled,deferred",
    [
        (("RiskPersistence",), ("RiskPersistence",)),
        (("candidate",), ("RiskPersistence", "candidate")),
    ],
)
def test_frozen_comparators_reject_enabled_deferred_conflicts(enabled, deferred):
    from predict_engine.validation.contracts import FrozenComparatorSet

    with pytest.raises(ValidationError):
        FrozenComparatorSet(comparators=(), enabled=enabled, deferred=deferred)
