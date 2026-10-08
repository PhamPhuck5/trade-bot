"""Explicit controlled fixture factories; they make no economic evidence claim."""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from predict_engine.validation.contracts import (
    ArtifactRef,
    EvaluationRequest,
    SliceConfig,
    StressConfig,
    ValidationGateConfig,
)

ENV_SHA = "e" * 64
REVISION = "fixture_revision"


def artifact_ref(artifact_id: str, kind: str = "fixture") -> ArtifactRef:
    return ArtifactRef(artifact_id=artifact_id, sha256="a" * 64, kind=kind, schema_version=1)


def explicit_config() -> dict[str, Any]:
    return json.loads(Path("config/phase06_2026_v1.json").read_text())


def fixture_request(**changes: Any) -> EvaluationRequest:
    config = explicit_config()
    gates = dict(config["gates"])
    gates.update(
        min_calendar_days=1,
        min_paired_examples=1,
        min_executed_trades=1,
        min_slice_examples=1,
        bootstrap_block_days=1,
    )
    payload = dict(
        dataset=artifact_ref("dataset"),
        fold_manifest=artifact_ref("fold"),
        phase04=artifact_ref("phase04"),
        phase05=artifact_ref("phase05"),
        policy_source=artifact_ref("policy_source"),
        candidate_bundles=(),
        strategy_policies=(),
        horizons=None,
        universe=None,
        code_revision=REVISION,
        environment_checksum=ENV_SHA,
        gates=ValidationGateConfig.from_payload(gates),
        slices=SliceConfig.model_validate(config["slices"]),
        stress=StressConfig.model_validate(config["stress"]),
        raw_snapshot=None,
        funding_artifact=None,
        comparator_selections=(),
        enabled_comparators=("candidate",),
        deferred_comparators=("RiskPersistence",),
        candidate_experiment_count=1,
        policy_experiment_count=1,
        metric_config_version="phase06_v1",
        output_namespace="fixture",
    )
    payload.update(changes)
    return EvaluationRequest.model_validate(payload)


def utc(day: int = 1) -> datetime:
    return datetime(2026, 1, day, tzinfo=UTC)


def fixture_manifest(**changes: Any):
    from predict_engine.validation.contracts import EvaluationManifest, evaluation_id

    request = fixture_request(horizons=(7,), universe=("BTC",))
    payload = dict(
        schema_version=1,
        request=request.model_dump(mode="json"),
        locked_oos=dict(
            period_id="locked",
            start=utc(2).isoformat().replace("+00:00", "Z"),
            end=utc(3).isoformat().replace("+00:00", "Z"),
        ),
        source_snapshots=[artifact_ref("snapshot").model_dump(mode="json")],
        universe=["BTC"],
        horizons=[7],
        horizon_evidence=[],
        comparators=dict(comparators=[], enabled=["candidate"], deferred=["RiskPersistence"]),
        stress_burst_minutes=list(request.stress.burst_grid((7,))),
        simulator_version="phase055_v1",
        accounting_version="constant_notional_v1",
        execution_assumptions={"funding_required": True, "cost_version": "research_cost_v1"},
        required_predictive_metrics=["log_loss", "mae"],
        required_trading_metrics=["daily_net"],
        degradation_comparators=["fallback", "diagnostic_primary", "baseline", "NO_PREDICTION"],
        artifact_schema_versions={"evaluation": 1},
    )
    payload.update(changes)
    payload["evaluation_id"] = evaluation_id(payload)
    return EvaluationManifest.from_payload(payload)


def fixture_prediction(**changes: Any):
    from predict_engine.validation.contracts import EvaluationPrediction

    payload = dict(
        base_example_id="base",
        feature_variant_id="natural",
        variant_kind="natural",
        instrument="BTC",
        exchange="fixture",
        market_type="spot",
        symbol="BTC",
        decision_time=utc(2),
        available_time=utc(2),
        label_end_time=utc(3),
        horizon_minutes=7,
        task="direction",
        comparator_id="candidate",
        path_id="natural",
        role="PRIMARY",
        contract_id="primary",
        condition=(),
        material_class="clean",
        quality_tier="FULL",
        gap_profile="none",
        period_id="locked",
        market_bucket="fixture",
        target_direction="flat",
        target_value=None,
        sample_weight=1,
        raw_probabilities=(0.2, 0.5, 0.3),
        calibrated_probabilities=(0.2, 0.5, 0.3),
        raw_regression=None,
        inverse_regression=None,
        evaluated_regression=None,
        fused_score=0.1,
        anomaly_state="SAFE",
        prediction_status="AVAILABLE",
        signal_status="AVAILABLE",
        reasons=(),
        latency_ms=None,
    )
    payload.update(changes)
    return EvaluationPrediction.model_validate(payload)
