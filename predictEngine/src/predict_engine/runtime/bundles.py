from __future__ import annotations

from hashlib import sha256
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from predict_engine.runtime.implementations import FeaturePipelineRegistry

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenJsonObject, FrozenModel
from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.contracts import ModelInputContract, canonical_id
from predict_engine.features.contracts import FeatureRow
from predict_engine.models.bundles import identity_transform, processing_manifest
from predict_engine.runtime.contracts import (
    AnomalyState,
    ModelRole,
    PipelineSpec,
    TaskName,
    TaskOutput,
    ValidationStatus,
)


def payload_checksum(payload: object) -> str:
    return sha256(_json_bytes(payload)).hexdigest()


class BundleRuntimeError(RuntimeError):
    pass


class ModelInferenceError(BundleRuntimeError):
    pass


class ArtifactRuntimeError(BundleRuntimeError):
    pass


class ProcessingBinding(FrozenModel):
    contract: ModelInputContract
    pipeline: PipelineSpec
    model_version: str = Field(min_length=1)
    processing: FrozenJsonObject
    transform: FrozenJsonObject
    calibration: FrozenJsonObject
    uncertainty: FrozenJsonObject | None = None

    @model_validator(mode="after")
    def validate_binding(self) -> ProcessingBinding:
        payload = self.model_dump(mode="json")
        if (
            payload["processing"] != processing_manifest(self.contract)
            or payload["transform"] != identity_transform(self.contract)
            or self.pipeline.version != self.contract.feature_version
        ):
            raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
        return self

    @property
    def contract_id(self) -> str:
        return canonical_id(self.contract)


class AnomalyBinding(FrozenModel):
    contract: ModelInputContract
    pipeline: PipelineSpec
    detector_version: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_version(self) -> AnomalyBinding:
        if self.pipeline.version != self.contract.feature_version:
            raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
        return self


class AnomalyDecision(FrozenModel):
    state: AnomalyState
    score: float | None = Field(default=None, allow_inf_nan=False)
    reasons: tuple[str, ...] = ()


class HorizonBundleCapabilities(FrozenModel):
    bundle_id: str = Field(min_length=1)
    horizon_minutes: int = Field(gt=0)
    validation_status: ValidationStatus
    evaluation_id: str = Field(pattern="^[0-9a-f]{64}$")
    bindings: dict[TaskName, dict[ModelRole, ProcessingBinding]]
    anomaly_bindings: dict[ModelRole, AnomalyBinding]
    fusion_versions: dict[ModelRole, str]
    supported_fallback_conditions: frozenset[str] = frozenset()

    @property
    def restricted_diagnostics(self) -> bool:
        return self.validation_status == ValidationStatus.PRIMARY_ONLY_VALIDATED

    @property
    def contracts(self) -> dict[TaskName, dict[ModelRole, ModelInputContract]]:
        return {t: {r: b.contract for r, b in roles.items()} for t, roles in self.bindings.items()}

    @model_validator(mode="after")
    def validate_topology(self) -> HorizonBundleCapabilities:
        if set(self.bindings) != set(TaskName):
            raise ValueError("required_task_contracts_missing")
        expected = {ModelRole.PRIMARY} if self.restricted_diagnostics else set(ModelRole)
        if set(self.anomaly_bindings) != expected or set(self.fusion_versions) != expected:
            raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
        supports = []
        for task, roles in self.bindings.items():
            if set(roles) != expected:
                raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
            for role, binding in roles.items():
                c = binding.contract
                if (c.task, c.role, c.horizon_minutes) != (task, role, self.horizon_minutes):
                    raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
                for rule in c.rules:
                    if rule.allow_missing and not {f"f__{rule.name}", f"m__{rule.name}"} <= set(
                        c.predictor_columns
                    ):
                        raise ValueError("fallback_missing_mask_contract_invalid")
                if role == ModelRole.FALLBACK:
                    if c.paired_primary_id != roles[ModelRole.PRIMARY].contract_id:
                        raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
                    supports.append(set(c.supported_conditions))
                    if not set(c.mandatory_classes) <= self.supported_fallback_conditions:
                        raise ValueError("mandatory_operating_classes_not_validated")
        for role, gate in self.anomaly_bindings.items():
            if gate.contract.role != role:
                raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
        if self.restricted_diagnostics:
            if self.supported_fallback_conditions:
                raise ValueError("primary_only_bundle_declares_fallback")
        elif not self.supported_fallback_conditions or not (
            self.supported_fallback_conditions <= set.intersection(*supports)
        ):
            raise ValueError("fallback_condition_intersection_invalid")
        return self


class LoadedHorizonBundle(Protocol):
    @property
    def capabilities(self) -> HorizonBundleCapabilities: ...

    def predict_task(
        self, task: TaskName, role: ModelRole, predictors: tuple[float, ...]
    ) -> TaskOutput: ...

    def score_anomaly(
        self, role: ModelRole, row: FeatureRow, predictors: tuple[float, ...]
    ) -> AnomalyDecision: ...

    def fuse(self, role: ModelRole, task_outputs: dict[TaskName, TaskOutput]) -> float: ...


class BundleCatalog:
    def __init__(
        self,
        bundles: dict[int, LoadedHorizonBundle],
        *,
        activation_failures: dict[int, str] | None = None,
        registry: FeaturePipelineRegistry | None = None,
    ) -> None:
        from predict_engine.runtime.implementations import FeaturePipelineRegistry

        self._bundles = dict(bundles)
        self._activation_failures = dict(activation_failures or {})
        self._registry = registry or FeaturePipelineRegistry.default()

    @classmethod
    def from_loaded(
        cls,
        values: tuple[LoadedHorizonBundle, ...],
        *,
        allow_primary_only_diagnostics: bool = False,
        registry: FeaturePipelineRegistry | None = None,
    ) -> BundleCatalog:
        from predict_engine.runtime.implementations import FeaturePipelineRegistry

        registry = registry or FeaturePipelineRegistry.default()
        bundles: dict[int, LoadedHorizonBundle] = {}
        for bundle in values:
            c = HorizonBundleCapabilities.model_validate(bundle.capabilities.model_dump())
            if c.restricted_diagnostics and not allow_primary_only_diagnostics:
                raise ValueError("PRIMARY_ONLY_DIAGNOSTICS_REQUIRED")
            if c.horizon_minutes in bundles:
                raise ValueError("duplicate_active_horizon")
            for roles in c.bindings.values():
                for binding in roles.values():
                    registry.validate(binding.pipeline, binding.contract)
            for gate in c.anomaly_bindings.values():
                registry.validate(gate.pipeline, gate.contract)
            bundles[c.horizon_minutes] = bundle
        return cls(bundles, registry=registry)

    def get_optional(self, horizon_minutes: int) -> LoadedHorizonBundle | None:
        return self._bundles.get(horizon_minutes)

    def activation_failure(self, horizon_minutes: int) -> str | None:
        return self._activation_failures.get(horizon_minutes)

    @property
    def registry(self) -> FeaturePipelineRegistry:
        return self._registry
