"""Trusted local artifact admission; never opens market data or prediction tables."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
from pydantic import Field

from predict_engine.data.contracts import FrozenModel
from predict_engine.datasets.artifacts import _sha256
from predict_engine.experiments.contracts import ModelInputContract
from predict_engine.experiments.reporting import verify_publication
from predict_engine.features.contracts import FeatureRow, FeatureSetConfig
from predict_engine.models import adapters, anomaly, calibration, fusion
from predict_engine.models.artifacts import resolve_file
from predict_engine.runtime.bundles import (
    AnomalyBinding,
    AnomalyDecision,
    ArtifactRuntimeError,
    HorizonBundleCapabilities,
    ModelInferenceError,
    ProcessingBinding,
    payload_checksum,
)
from predict_engine.runtime.contracts import (
    AnomalyState,
    DirectionTaskOutput,
    ModelRole,
    PipelineSpec,
    ReturnTaskOutput,
    RiskTaskOutput,
    TaskName,
    TaskOutput,
    ValidationStatus,
)
from predict_engine.validation.contracts import EvaluationManifest, LockedOOSReceipt
from predict_engine.validation.lifecycle import _matches, _safe, _validate_receipt


class ActivationDescriptor(FrozenModel):
    schema_version: int = Field(default=1, ge=1, le=1)
    bundle_root: Path
    evaluation_root: Path
    evaluation_checksums_sha256: str = Field(pattern="^[0-9a-f]{64}$")
    feature_manifest_path: Path


def _json(path: Path) -> Any:
    _safe(path)
    return json.loads(path.read_bytes())


def feature_table(row: FeatureRow) -> Any:
    values: dict[str, Any] = {
        **{f"f__{k}": [v] for k, v in row.values.items()},
        **{f"m__{k}": [v] for k, v in row.missing.items()},
        **{f"a__{k}": [v] for k, v in row.ages_seconds.items()},
        **{f"c__{k}": [v] for k, v in row.feature_coverage.items()},
        **{f"fc__{k.value}": [v] for k, v in row.family_coverage.items()},
        **{f"sq__{k}": [v.value] for k, v in row.feature_source_quality.items()},
        "decision_time": [row.as_of],
        "anchor_time": [row.anchor_time],
    }
    return pa.table(values)


def _admit(
    descriptor: ActivationDescriptor, manifest: dict[str, Any]
) -> tuple[EvaluationManifest, ValidationStatus, FeatureSetConfig]:
    root = descriptor.evaluation_root
    sums = root / "checksums.json"
    _safe(sums)
    if _sha256(sums) != descriptor.evaluation_checksums_sha256:
        raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
    checksums = _json(sums)
    values = {}
    for name in ("evaluation_manifest.json", "locked_oos_receipt.json", "gate_decisions.json"):
        values[name] = _json(resolve_file(root, name, checksums["files"][name]))
    evaluation = EvaluationManifest.from_payload(values["evaluation_manifest.json"])
    receipt = LockedOOSReceipt.model_validate(values["locked_oos_receipt.json"])
    _validate_receipt(receipt)
    decisions = values["gate_decisions.json"]
    if (
        not _matches(evaluation, receipt)
        or checksums["evaluation_id"] != evaluation.evaluation_id
        or decisions["original_receipt_id"] != receipt.receipt_id
        or decisions["provenance"] not in ("FIRST_LOCKED_OOS", "EXACT_REPLAY")
    ):
        raise ValueError("RUNTIME_BUNDLE_NOT_VALIDATED")
    h = manifest["horizon_minutes"]
    evidence = [e for e in evaluation.horizon_evidence if e.horizon_minutes == h]
    gates = [g for g in decisions["decisions"]["horizons"] if g["horizon_minutes"] == h]
    if (
        len(evidence) != 1
        or len(gates) != 1
        or gates[0]["primary_status"] != "PASS"
        or evidence[0].candidate.sha256 != _sha256(descriptor.bundle_root / "horizon.json")
        or set(evidence[0].supported_conditions) != set(manifest["supported_conditions"])
    ):
        raise ValueError("RUNTIME_BUNDLE_NOT_VALIDATED")
    status = ValidationStatus(gates[0]["status"])
    if status == ValidationStatus.OOS_VALIDATED_CANDIDATE and gates[0]["fallback_status"] != "PASS":
        raise ValueError("RUNTIME_BUNDLE_NOT_VALIDATED")
    ref = evaluation.request.raw_snapshot
    _safe(descriptor.feature_manifest_path)
    if ref is None or _sha256(descriptor.feature_manifest_path) != ref.sha256:
        raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
    feature_manifest = _json(descriptor.feature_manifest_path)
    config = FeatureSetConfig.model_validate(feature_manifest["feature_config"])
    if (
        feature_manifest["dataset_id"] != manifest["dataset_id"]
        or feature_manifest["dataset_sha256"] != manifest["parquet_sha256"]
        or config.version != manifest["feature_version"]
    ):
        raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
    return evaluation, status, config


class LocalHorizonBundle:
    def __init__(
        self,
        root: Path,
        manifest: dict[str, Any],
        capabilities: HorizonBundleCapabilities,
        gates: dict[ModelRole, dict[str, Any]],
    ) -> None:
        self._root, self._manifest = root, manifest
        self._capabilities, self._gates = capabilities, gates
        self._models: dict[tuple[TaskName, ModelRole], adapters.NativeModel] = {}

    @property
    def capabilities(self) -> HorizonBundleCapabilities:
        return self._capabilities

    def _verify_native_identity(self, task: TaskName, role: ModelRole) -> Path:
        """Verify against admission-time references, never a newly edited local checksum file."""
        reference = self._manifest["tasks"][task][role]
        relative = str(reference["path"])
        directory = self._root / relative
        _safe(self._root)
        _safe(directory)
        checksums = reference["checksums"]
        header = _json(
            resolve_file(self._root, f"{relative}/native.json", checksums["native.json"])
        )
        version = self.capabilities.bindings[task][role].model_version
        if header["sha256"] != version or checksums[header["model_file"]] != version:
            raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
        for name, digest in checksums.items():
            resolve_file(self._root, f"{relative}/{name}", digest)
        return directory

    def predict_task(
        self, task: TaskName, role: ModelRole, predictors: tuple[float, ...]
    ) -> TaskOutput:
        binding = self.capabilities.bindings[task][role]
        key = (task, role)
        if key not in self._models:
            try:
                directory = self._verify_native_identity(task, role)
                model = adapters.load_native(directory)
                # An ordinary replacement during loading must not enter the validated cache.
                self._verify_native_identity(task, role)
            except (OSError, ValueError, KeyError) as exc:
                raise ArtifactRuntimeError("MODEL_ARTIFACT_UNAVAILABLE") from exc
            if model.contract != binding.contract:
                raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
            self._models[key] = model
        rows = pa.table(
            {
                name: [value]
                for name, value in zip(binding.contract.predictor_columns, predictors, strict=True)
            }
        )
        try:
            result = adapters.predict(self._models[key], rows)
        except Exception as exc:
            raise ModelInferenceError("native_inference_failed") from exc
        if task == TaskName.DIRECTION:
            result = calibration.apply(result, dict(binding.calibration))
            return DirectionTaskOutput(
                probabilities=tuple(
                    result[col][0].as_py() for col in ("prob_down", "prob_flat", "prob_up")
                )
            )
        value = result["evaluated_prediction"][0].as_py()
        if task == TaskName.FORWARD_RETURN:
            return ReturnTaskOutput(expected_forward_return=value)
        return RiskTaskOutput(predicted_realized_risk=value)

    def score_anomaly(
        self, role: ModelRole, row: FeatureRow, predictors: tuple[float, ...]
    ) -> AnomalyDecision:
        gate = self._gates[role]
        result = anomaly.score_export(gate, feature_table(row))
        return AnomalyDecision(
            state=AnomalyState(result["anomaly_state"][0]), score=float(result["anomaly_score"][0])
        )

    def fuse(self, role: ModelRole, task_outputs: dict[TaskName, TaskOutput]) -> float:
        direction = task_outputs[TaskName.DIRECTION]
        returns = task_outputs[TaskName.FORWARD_RETURN]
        risk = task_outputs[TaskName.REALIZED_RISK]
        if not (
            isinstance(direction, DirectionTaskOutput)
            and isinstance(returns, ReturnTaskOutput)
            and isinstance(risk, RiskTaskOutput)
        ):
            raise ValueError("TASK_OUTPUT_CONTRACT_MISMATCH")
        result = fusion.fuse(
            direction.probabilities,
            returns.expected_forward_return,
            risk.predicted_realized_risk,
            "NORMAL",
            self._manifest["fusion"][role],
        )
        if result["status"] != "PASS":
            raise ValueError("FUSION_UNAVAILABLE")
        return float(result["score"])


def load_runtime_bundle(
    path: Path, *, allow_primary_only_diagnostics: bool = False
) -> LocalHorizonBundle:
    try:
        descriptor = ActivationDescriptor.model_validate(_json(path))
        # Paths are explicit local artifact locations, relative to the descriptor when needed.
        descriptor = descriptor.model_copy(
            update={
                name: (value if value.is_absolute() else path.parent / value)
                for name, value in (
                    ("bundle_root", descriptor.bundle_root),
                    ("evaluation_root", descriptor.evaluation_root),
                    ("feature_manifest_path", descriptor.feature_manifest_path),
                )
            }
        )
        root = descriptor.bundle_root
        _safe(root)
        manifest = _json(root / "horizon.json")
        evaluation, status, config = _admit(descriptor, manifest)
        if status == ValidationStatus.PRIMARY_ONLY_VALIDATED and not allow_primary_only_diagnostics:
            raise ValueError("PRIMARY_ONLY_DIAGNOSTICS_REQUIRED")
        verify_publication(root)
        if manifest["status"] != "PRODUCTION_CANDIDATE":
            raise ValueError("RUNTIME_BUNDLE_NOT_VALIDATED")
        roles = (
            (ModelRole.PRIMARY,)
            if status == ValidationStatus.PRIMARY_ONLY_VALIDATED
            else (ModelRole.PRIMARY, ModelRole.FALLBACK)
        )
        pipeline = PipelineSpec(
            implementation_id="market",
            version=config.version,
            config=config.model_dump(mode="json"),
        )
        bindings: dict[TaskName, dict[ModelRole, ProcessingBinding]] = {}
        for task in TaskName:
            bindings[task] = {}
            for role in roles:
                reference = manifest["tasks"][task][role]
                directory = root / reference["path"]
                for name, digest in reference["checksums"].items():
                    resolve_file(root, f"{reference['path']}/{name}", digest)
                metadata = _json(directory / "task.json")
                native = _json(directory / "native.json")
                c = ModelInputContract.model_validate(native["contract"])
                processing = _json(
                    resolve_file(
                        directory, metadata["processing"]["path"], metadata["processing"]["sha256"]
                    )
                )
                transform = _json(
                    resolve_file(
                        directory, metadata["transform"]["path"], metadata["transform"]["sha256"]
                    )
                )
                binding = ProcessingBinding(
                    contract=c,
                    pipeline=pipeline,
                    model_version=native["sha256"],
                    processing=processing,
                    transform=transform,
                    calibration=metadata["calibration"],
                    uncertainty=metadata.get("uncertainty"),
                )
                if (
                    metadata["contract_id"] != binding.contract_id
                    or metadata["processing_id"] != processing["processing_id"]
                    or _json(directory / "contract.json") != c.model_dump(mode="json")
                    or native["processing"] != "dense_native_nan_identity_v1"
                    or native["class_order"] != ["down", "flat", "up"]
                ):
                    raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
                bindings[task][role] = binding
        gates = {
            r: _json(
                resolve_file(root, manifest["anomaly"][r]["path"], manifest["anomaly"][r]["sha256"])
            )
            for r in roles
        }
        capabilities = HorizonBundleCapabilities(
            bundle_id=manifest["bundle_id"],
            horizon_minutes=manifest["horizon_minutes"],
            validation_status=status,
            evaluation_id=evaluation.evaluation_id,
            bindings=bindings,
            anomaly_bindings={
                r: AnomalyBinding(
                    contract=ModelInputContract.model_validate(gate["contract"]),
                    pipeline=pipeline,
                    detector_version=manifest["anomaly"][r]["sha256"],
                )
                for r, gate in gates.items()
            },
            fusion_versions={r: payload_checksum(manifest["fusion"][r]) for r in roles},
            supported_fallback_conditions=frozenset()
            if len(roles) == 1
            else frozenset(manifest["supported_conditions"]),
        )
        return LocalHorizonBundle(root, manifest, capabilities, gates)
    except (OSError, KeyError, ValueError, TypeError) as exc:
        code = (
            str(exc)
            if str(exc)
            in {
                "PRIMARY_ONLY_DIAGNOSTICS_REQUIRED",
                "RUNTIME_BUNDLE_NOT_VALIDATED",
                "MODEL_INPUT_CONTRACT_MISMATCH",
                "ARTIFACT_CHECKSUM_MISMATCH",
            }
            else "RUNTIME_BUNDLE_NOT_VALIDATED"
        )
        raise ValueError(code) from exc
