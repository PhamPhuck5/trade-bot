from datetime import UTC, datetime, timedelta

from predict_engine.experiments.contracts import FeatureRule, ModelInputContract, canonical_id
from predict_engine.models.bundles import identity_transform, processing_manifest
from predict_engine.runtime.bundles import (
    AnomalyBinding,
    AnomalyDecision,
    HorizonBundleCapabilities,
    ModelInferenceError,
    ProcessingBinding,
)
from predict_engine.runtime.contracts import (
    AnomalyState,
    DirectionTaskOutput,
    ModelRole,
    PipelineSpec,
    ReturnTaskOutput,
    RiskTaskOutput,
    TaskName,
    ValidationStatus,
)
from tests.unit.features.test_quality_pipeline import trade_batch

NOW = datetime(2026, 1, 2, tzinfo=UTC)


def contract(task=TaskName.DIRECTION, role=ModelRole.PRIMARY, horizon=5, names=None):
    names = names or ("return_1m", "range_1m")
    primary = None if role == ModelRole.PRIMARY else canonical_id(contract(task, horizon=horizon))
    return ModelInputContract(
        task=task,
        horizon_minutes=horizon,
        model_family="lightgbm",
        role=role,
        feature_version="market_v1",
        implementation_revision="fixture-v1",
        source_time_policy="point_in_time_v1",
        proposal_id="controlled",
        predictor_columns=tuple(f"f__{name}" for name in names),
        rules=tuple(
            FeatureRule(
                name=name, allow_missing=False, minimum_coverage=0.95, maximum_age_seconds=300
            )
            for name in names
        ),
        maximum_anchor_age_seconds=120 if role == ModelRole.PRIMARY else 300,
        paired_primary_id=primary,
        supported_conditions=() if primary is None else ("partial_core_window", "bounded_delay"),
        mandatory_classes=("partial_core_window", "bounded_delay"),
    )


def binding(c, pipeline=None):
    return ProcessingBinding(
        contract=c,
        pipeline=pipeline
        or PipelineSpec(
            implementation_id="market", version="market_v1", config={"version": "market_v1"}
        ),
        model_version=f"model-{c.task}-{c.role}",
        processing=processing_manifest(c),
        transform=identity_transform(c),
        calibration={"status": "CALIBRATED", "temperature": 1.0},
        uncertainty={"method": "fixture"},
    )


class FixtureBundle:
    def __init__(self, *, horizon=5, primary_only=False):
        roles = (ModelRole.PRIMARY,) if primary_only else tuple(ModelRole)
        bindings = {
            task: {
                role: binding(
                    contract(
                        task,
                        role,
                        horizon,
                        names=("range_1m",) if role == ModelRole.FALLBACK else None,
                    )
                )
                for role in roles
            }
            for task in TaskName
        }
        # Canonical pairing must refer to that task's exact primary contract.
        self.capabilities = HorizonBundleCapabilities(
            bundle_id=f"fixture-{horizon}",
            horizon_minutes=horizon,
            validation_status=ValidationStatus.PRIMARY_ONLY_VALIDATED
            if primary_only
            else ValidationStatus.OOS_VALIDATED_CANDIDATE,
            evaluation_id="a" * 64,
            bindings=bindings,
            anomaly_bindings={
                r: AnomalyBinding(
                    contract=contract(
                        role=r,
                        horizon=horizon,
                        names=("range_1m",) if r == ModelRole.FALLBACK else None,
                    ),
                    pipeline=bindings[TaskName.DIRECTION][r].pipeline,
                    detector_version=f"anomaly-{r}",
                )
                for r in roles
            },
            supported_fallback_conditions=frozenset()
            if primary_only
            else frozenset({"partial_core_window", "bounded_delay"}),
            fusion_versions={r: f"fusion-{r}" for r in roles},
        )
        self.calls = []
        self.anomaly_calls = []
        self.anomaly_state = AnomalyState.NORMAL
        self.throw_task = None

    def predict_task(self, task, role, predictors):
        self.calls.append((task, role, predictors))
        if self.throw_task == task:
            raise ModelInferenceError("controlled model exception")
        if task == TaskName.DIRECTION:
            return DirectionTaskOutput(probabilities=(0.2, 0.3, 0.5))
        if task == TaskName.FORWARD_RETURN:
            return ReturnTaskOutput(expected_forward_return=predictors[0])
        return RiskTaskOutput(predicted_realized_risk=abs(predictors[0]))

    def score_anomaly(self, role, row, predictors):
        self.anomaly_calls.append((role, predictors))
        return AnomalyDecision(state=self.anomaly_state, score=0.5)

    def fuse(self, role, outputs):
        return 0.25 if role == ModelRole.PRIMARY else 0.1


def batches():
    return (trade_batch(NOW - timedelta(minutes=65), 65),)


def health_rows(capabilities, *, partial=False, delay=False):
    from math import nan

    from predict_engine.features.contracts import (
        FeatureQualityTier,
        FeatureSourceQuality,
        GapProfile,
    )
    from predict_engine.runtime.features import pipeline_key
    from tests.support.phase3 import feature_row

    row = feature_row(NOW).model_copy(
        update={
            "values": {"return_1m": nan if partial else 0.01, "range_1m": 0.02},
            "missing": {"return_1m": partial, "range_1m": False},
            "ages_seconds": {"return_1m": None if partial else 0.0, "range_1m": 0.0},
            "feature_coverage": {"return_1m": 0.0 if partial else 1.0, "range_1m": 1.0},
            "feature_source_quality": {
                "return_1m": FeatureSourceQuality.MISSING
                if partial
                else FeatureSourceQuality.OBSERVED,
                "range_1m": FeatureSourceQuality.OBSERVED,
            },
            "anchor_time": NOW - timedelta(seconds=180) if delay else NOW,
            "quality_tier": FeatureQualityTier.DEGRADED
            if partial or delay
            else FeatureQualityTier.FULL,
            "gap_profile": GapProfile.PARTIAL_CORE_WINDOW if partial or delay else GapProfile.NONE,
        }
    )
    return {
        pipeline_key(b.pipeline): row
        for roles in capabilities.bindings.values()
        for b in roles.values()
    }


def metadata_activation(tmp_path, case, status="OOS_VALIDATED_CANDIDATE"):
    """Controlled admission metadata, never evidence for real candidate acceptance."""
    from predict_engine.datasets.artifacts import _json_bytes, _sha256
    from predict_engine.features.contracts import FeatureSetConfig
    from predict_engine.runtime.loading import ActivationDescriptor
    from predict_engine.validation.contracts import LockedOOSReceipt, evaluation_id
    from predict_engine.validation.lifecycle import _digest, _scopes

    tmp_path.mkdir(parents=True, exist_ok=True)
    raw = tmp_path / "feature-manifest.json"
    raw.write_bytes(
        _json_bytes(
            {
                "feature_config": FeatureSetConfig().model_dump(mode="json"),
                "dataset_id": case.loaded.manifest["dataset_id"],
                "dataset_sha256": case.loaded.manifest["parquet_sha256"],
            }
        )
    )
    payload = case.manifest.model_dump(mode="json")
    payload["request"]["raw_snapshot"] = {
        "artifact_id": "controlled-runtime-feature-manifest",
        "sha256": _sha256(raw),
        "kind": "raw",
        "schema_version": 1,
    }
    payload["evaluation_id"] = evaluation_id(payload)
    manifest = type(case.manifest).model_validate(payload)
    receipt_payload = dict(
        evaluation_id=manifest.evaluation_id,
        manifest_sha256=_digest(manifest.model_dump(mode="json")),
        locked_oos=manifest.locked_oos.model_dump(mode="json"),
        source_checksums=[r.model_dump(mode="json") for r in manifest.source_snapshots],
        timestamp=NOW.isoformat().replace("+00:00", "Z"),
        prior_state="SEALED/NOT_EVALUATED",
        new_state="CONSUMED",
        consumed_scopes=[s.model_dump(mode="json") for s in _scopes(manifest)],
    )
    receipt = LockedOOSReceipt.model_validate(
        {"receipt_id": _digest(receipt_payload), **receipt_payload}
    )
    root = tmp_path / "controlled-evaluation"
    root.mkdir()
    for name, value in (
        ("evaluation_manifest.json", manifest.model_dump(mode="json")),
        ("locked_oos_receipt.json", receipt.model_dump(mode="json")),
        (
            "gate_decisions.json",
            {
                "original_receipt_id": receipt.receipt_id,
                "provenance": "FIRST_LOCKED_OOS",
                "decisions": {
                    "horizons": [
                        {
                            "horizon_minutes": 5,
                            "status": status,
                            "primary_status": "PASS",
                            "fallback_status": "PASS"
                            if status == "OOS_VALIDATED_CANDIDATE"
                            else "FAIL",
                        }
                    ]
                },
            },
        ),
    ):
        (root / name).write_bytes(_json_bytes(value))
    sums = root / "checksums.json"
    sums.write_bytes(
        _json_bytes(
            {
                "evaluation_id": manifest.evaluation_id,
                "files": {p.name: _sha256(p) for p in root.iterdir()},
            }
        )
    )
    descriptor = ActivationDescriptor(
        bundle_root=case.root,
        evaluation_root=root,
        evaluation_checksums_sha256=_sha256(sums),
        feature_manifest_path=raw,
    )
    path = tmp_path / "activation.json"
    path.write_bytes(_json_bytes(descriptor.model_dump(mode="json")))
    return path
