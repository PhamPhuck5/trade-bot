from datetime import timedelta

import pytest

from predict_engine.runtime.bundles import BundleCatalog
from predict_engine.runtime.config import RuntimePolicy
from predict_engine.runtime.contracts import (
    AnomalyState,
    ModelRole,
    PredictionRequest,
    PredictionStatus,
)
from predict_engine.runtime.service import InferenceRuntime
from tests.support.phase3 import BTC
from tests.support.runtime import NOW, FixtureBundle, batches


def request(*, payload=None, horizons=(5,), as_of=NOW):
    return PredictionRequest(
        instrument=BTC,
        as_of=as_of,
        horizons_minutes=horizons,
        batches=batches() if payload is None else payload,
    )


def runtime(bundle=None, policy=None):
    bundle = bundle or FixtureBundle()
    policy = policy or RuntimePolicy()
    return InferenceRuntime(
        BundleCatalog.from_loaded(
            (bundle,), allow_primary_only_diagnostics=policy.allow_primary_only_diagnostics
        ),
        policy=policy,
    ), bundle


def replay(envelope):
    payload = envelope.model_dump(mode="json")
    payload.pop("generated_at")
    payload.pop("audit_status")
    for result in payload["results"]:
        result.pop("latency_ms")
    return payload


def test_runtime_calls_three_tasks_with_ordered_vectors_then_records_lineage():
    engine, bundle = runtime()
    result = engine.predict_without_audit(request(), received_at=NOW).results[0]
    assert result.status == PredictionStatus.PREDICTED
    assert result.selected_model_role == ModelRole.PRIMARY
    assert len(bundle.calls) == 3
    assert all(role == ModelRole.PRIMARY for _, role, _ in bundle.calls)
    assert result.predictions.fused_score == 0.25
    assert len(result.task_lineage) == 3
    assert all(line.contract_id and line.processing_id for line in result.task_lineage)


def test_supported_delay_runs_only_fallback_and_next_healthy_request_recovers():
    engine, bundle = runtime()
    batch = batches()[0]
    delayed = batch.model_copy(update={"records": batch.records[:-3]})
    result = engine.predict_without_audit(request(payload=(delayed,)), received_at=NOW).results[0]
    assert result.status == PredictionStatus.PREDICTED
    assert result.selected_model_role == ModelRole.FALLBACK
    assert all(role == ModelRole.FALLBACK for _, role, _ in bundle.calls)
    bundle.calls.clear()
    recovered = engine.predict_without_audit(request(), received_at=NOW).results[0]
    assert recovered.selected_model_role == ModelRole.PRIMARY
    assert all(role == ModelRole.PRIMARY for _, role, _ in bundle.calls)


@pytest.mark.parametrize("delayed", [False, True])
def test_model_exception_never_executes_other_role(delayed):
    engine, bundle = runtime()
    bundle.throw_task = "direction"
    batch = batches()[0]
    if delayed:
        batch = batch.model_copy(update={"records": batch.records[:-3]})
    result = engine.predict_without_audit(request(payload=(batch,)), received_at=NOW).results[0]
    assert result.status == PredictionStatus.FAILED
    role = ModelRole.FALLBACK if delayed else ModelRole.PRIMARY
    assert result.reason == f"{role}_INFERENCE_ERROR"
    assert len(bundle.calls) == 1
    assert bundle.calls[0][1] == role


@pytest.mark.parametrize("state", [AnomalyState.SUSPICIOUS, AnomalyState.UNSAFE])
def test_anomaly_gates_before_models(state):
    engine, bundle = runtime()
    bundle.anomaly_state = state
    result = engine.predict_without_audit(request(), received_at=NOW).results[0]
    if state == AnomalyState.UNSAFE:
        assert result.status == PredictionStatus.NO_PREDICTION
        assert result.reason == "ANOMALY_GATE_BLOCKED"
        assert bundle.calls == []
    else:
        assert result.status == PredictionStatus.PREDICTED
        assert "ANOMALY_SUSPICIOUS" in result.warnings


def test_missing_horizon_preserves_successful_horizon():
    engine, _ = runtime()
    result = engine.predict_without_audit(request(horizons=(5, 60)), received_at=NOW)
    assert result.results[0].status == PredictionStatus.PREDICTED
    assert result.results[1].reason == "HORIZON_BUNDLE_NOT_ACTIVE"


def test_future_skew_clamps_and_excludes_later_available_observations():
    engine, _ = runtime(policy=RuntimePolicy(maximum_future_skew_seconds=5))
    batch = batches()[0]
    late = batch.records[-1].model_copy(update={"received_time": NOW + timedelta(seconds=1)})
    payload = batch.model_copy(update={"records": (*batch.records[:-1], late)})
    future = engine.predict_without_audit(
        request(payload=(payload,), as_of=NOW + timedelta(seconds=2)), received_at=NOW
    )
    without = engine.predict_without_audit(
        request(
            payload=(batch.model_copy(update={"records": batch.records[:-1]}),),
            as_of=NOW + timedelta(seconds=2),
        ),
        received_at=NOW,
    )
    assert future.effective_as_of == NOW
    assert future.results[0].predictions == without.results[0].predictions
    assert future.results[0].selected_model_role == without.results[0].selected_model_role


def test_replay_and_input_fingerprint_bind_canonical_payload():
    engine, _ = runtime()
    first = engine.predict_without_audit(request(), received_at=NOW)
    second = engine.predict_without_audit(request(), received_at=NOW)
    assert replay(first) == replay(second)
    batch = batches()[0]
    changed = batch.model_copy(update={"records": batch.records[:-1]})
    altered = engine.predict_without_audit(request(payload=(changed,)), received_at=NOW)
    assert altered.input_fingerprint != first.input_fingerprint


def test_primary_only_degradation_is_restricted_and_never_executes_models():
    engine, bundle = runtime(
        FixtureBundle(primary_only=True), RuntimePolicy(allow_primary_only_diagnostics=True)
    )
    batch = batches()[0].model_copy(update={"records": batches()[0].records[:-3]})
    result = engine.predict_without_audit(request(payload=(batch,)), received_at=NOW).results[0]
    assert result.status == PredictionStatus.NO_PREDICTION
    assert result.reason == "FALLBACK_NOT_VALIDATED"
    assert result.restricted_diagnostics
    assert bundle.calls == []


def test_programming_error_is_explicit_and_does_not_drop_other_horizon():
    class BrokenBundle(FixtureBundle):
        def predict_task(self, task, role, predictors):
            raise KeyError("controlled programming bug")

    first, broken = FixtureBundle(), BrokenBundle(horizon=60)
    engine = InferenceRuntime(BundleCatalog.from_loaded((first, broken)))
    results = engine.predict_without_audit(request(horizons=(5, 60)), received_at=NOW).results
    assert results[0].status == PredictionStatus.PREDICTED
    assert results[1].status == PredictionStatus.FAILED
    assert results[1].reason == "INTERNAL_RUNTIME_ERROR"


def test_anomaly_has_own_projection_and_tasks_can_have_different_order():
    from predict_engine.runtime.bundles import AnomalyBinding, HorizonBundleCapabilities
    from tests.support.runtime import binding, contract

    bundle = FixtureBundle()
    payload = bundle.capabilities.model_dump(mode="json")
    returns = contract(task="forward_return", names=("range_1m", "return_1m"))
    fallback = contract(task="forward_return", role="FALLBACK", names=("range_1m",))
    fallback = fallback.model_copy(update={"paired_primary_id": binding(returns).contract_id})
    payload["bindings"]["forward_return"] = {
        "PRIMARY": binding(returns).model_dump(mode="json"),
        "FALLBACK": binding(fallback).model_dump(mode="json"),
    }
    gate = AnomalyBinding(
        contract=contract(names=("range_1m",)),
        pipeline=bundle.capabilities.anomaly_bindings[ModelRole.PRIMARY].pipeline,
        detector_version="own-range-detector",
    )
    payload["anomaly_bindings"]["PRIMARY"] = gate.model_dump(mode="json")
    bundle.capabilities = HorizonBundleCapabilities.model_validate(payload)
    engine, _ = runtime(bundle)
    result = engine.predict_without_audit(request(), received_at=NOW).results[0]
    assert result.status == PredictionStatus.PREDICTED
    assert len(bundle.anomaly_calls[0][1]) == 1
    assert bundle.calls[0][2] == tuple(reversed(bundle.calls[1][2]))
    assert bundle.anomaly_calls[0][1][0] == bundle.calls[1][2][0]


def test_malformed_task_output_fails_closed_before_fusion():
    from predict_engine.runtime.contracts import DirectionTaskOutput

    class BadOutput(FixtureBundle):
        def predict_task(self, task, role, predictors):
            return DirectionTaskOutput(probabilities=(0.2, 0.3, 0.5)).model_copy(
                update={"probabilities": (0.0, float("nan"), 1.0)}
            )

    engine, bundle = runtime(BadOutput())
    result = engine.predict_without_audit(request(), received_at=NOW).results[0]
    assert result.reason == "FUSION_UNAVAILABLE"
    assert result.predictions is None


def test_role_and_task_specific_pipeline_versions_are_executable():
    from predict_engine.features import FeaturePipeline, FeatureSetConfig
    from predict_engine.runtime.bundles import HorizonBundleCapabilities
    from predict_engine.runtime.contracts import PipelineSpec
    from predict_engine.runtime.features import FeaturePipelineRegistry
    from tests.support.runtime import binding, contract

    bundle = FixtureBundle()
    payload = bundle.capabilities.model_dump(mode="json")
    spec = PipelineSpec(
        implementation_id="fixture",
        version="test_market_v2",
        config={"version": "test_market_v2", "return_windows_minutes": [1, 5]},
    )
    primary = contract(task="forward_return", names=("range_1m",)).model_copy(
        update={"feature_version": "test_market_v2"}
    )
    fallback = contract(task="forward_return", role="FALLBACK", names=("range_1m",)).model_copy(
        update={
            "feature_version": "test_market_v2",
            "paired_primary_id": binding(primary, spec).contract_id,
        }
    )
    payload["bindings"]["forward_return"] = {
        "PRIMARY": binding(primary, spec).model_dump(mode="json"),
        "FALLBACK": binding(fallback, spec).model_dump(mode="json"),
    }
    bundle.capabilities = HorizonBundleCapabilities.model_validate(payload)
    registry = FeaturePipelineRegistry(
        {
            ("market", "market_v1"): lambda cfg: FeaturePipeline(
                FeatureSetConfig.model_validate(cfg)
            ),
            ("fixture", "test_market_v2"): lambda cfg: FeaturePipeline(
                FeatureSetConfig.model_validate(cfg)
            ),
        }
    )
    catalog = BundleCatalog.from_loaded((bundle,), registry=registry)
    engine = InferenceRuntime(catalog, registry=registry)
    result = engine.predict_without_audit(request(), received_at=NOW).results[0]
    assert result.status == PredictionStatus.PREDICTED
    assert [len(v) for _, _, v in bundle.calls] == [2, 1, 2]
    assert result.task_lineage[1].pipeline_version == "test_market_v2"
    assert len(result.feature_diagnostics) == 2
