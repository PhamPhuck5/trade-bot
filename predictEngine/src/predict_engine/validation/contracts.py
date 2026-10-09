from __future__ import annotations

import json
from hashlib import sha256
from pathlib import Path
from typing import Annotated, Any, Literal, Self

from pydantic import (
    Field,
    PrivateAttr,
    StrictInt,
    ValidationError,
    field_validator,
    model_validator,
)

from predict_engine.data.contracts import FrozenJsonObject, FrozenModel, UtcDateTime
from predict_engine.experiments.baselines import BaselineConfig
from predict_engine.simulation.contracts import OpaqueRef, Sha256

PositiveInt = Annotated[StrictInt, Field(gt=0)]
NonNegativeInt = Annotated[StrictInt, Field(ge=0)]
NonNegative = Annotated[float, Field(ge=0, allow_inf_nan=False)]
Finite = Annotated[float, Field(allow_inf_nan=False)]
Fraction = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]
NonemptyRefs = Annotated[tuple[OpaqueRef, ...], Field(min_length=1)]
Task = Literal["direction", "forward_return", "realized_risk"]
Role = Literal["PRIMARY", "FALLBACK"]


class EvaluationError(ValueError):
    """Stable public-boundary failure code."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class ArtifactRef(FrozenModel):
    artifact_id: OpaqueRef
    sha256: Sha256
    kind: OpaqueRef
    schema_version: PositiveInt


class ValidationGateConfig(FrozenModel):
    version: OpaqueRef
    min_calendar_days: PositiveInt
    min_paired_examples: PositiveInt
    min_executed_trades: PositiveInt
    min_slice_examples: PositiveInt
    min_predictive_lift: Fraction
    min_net_delta: Finite
    max_drawdown: Fraction
    max_turnover: NonNegative
    max_worst_slice_degradation: NonNegative
    max_calibration_degradation: NonNegative
    replay_tolerance: Annotated[float, Field(gt=0, allow_inf_nan=False)]
    max_stress_degradation: NonNegative
    bootstrap_confidence: Annotated[float, Field(gt=0, lt=1, allow_inf_nan=False)]
    bootstrap_block_days: PositiveInt
    bootstrap_replicates: PositiveInt
    bootstrap_seed: NonNegativeInt
    annualization_days: PositiveInt

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> Self:
        try:
            return cls.model_validate(payload)
        except ValidationError as exc:
            raise EvaluationError("VALIDATION_GATE_CONFIG_INCOMPLETE") from exc


class TemporalSlice(FrozenModel):
    period_id: OpaqueRef
    start: UtcDateTime
    end: UtcDateTime

    @model_validator(mode="after")
    def ordered(self) -> Self:
        if self.start >= self.end:
            raise ValueError("invalid_time_interval")
        return self


class MarketBucket(FrozenModel):
    bucket_id: OpaqueRef
    feature: OpaqueRef
    lower: Finite | None
    upper: Finite | None
    boundary_source: ArtifactRef

    @model_validator(mode="after")
    def ordered(self) -> Self:
        if self.lower is not None and self.upper is not None and self.lower >= self.upper:
            raise ValueError("invalid_bucket_interval")
        return self


class SliceConfig(FrozenModel):
    version: OpaqueRef
    dimensions: NonemptyRefs
    mandatory_classes: NonemptyRefs
    periods: tuple[TemporalSlice, ...]
    market_buckets: tuple[MarketBucket, ...]

    @field_validator("dimensions")
    @classmethod
    def required_dimensions(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        required = {
            "horizon",
            "instrument",
            "role",
            "contract",
            "condition",
            "class",
            "period",
            "market_bucket",
            "quality_tier",
            "gap_profile",
            "variant_kind",
        }
        if not required.issubset(value) or len(set(value)) != len(value):
            raise ValueError("mandatory_slice_dimensions_missing")
        return value

    @field_validator("mandatory_classes")
    @classmethod
    def required_classes(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not {"bounded_delay", "partial_core_window"}.issubset(value):
            raise ValueError("mandatory_operating_classes_missing")
        return value


class StressScenario(FrozenModel):
    scenario_id: OpaqueRef
    kind: Literal["hide", "stale", "partial", "burst", "cost", "delay", "funding", "failure"]
    families: tuple[OpaqueRef, ...]
    raw_kinds: tuple[OpaqueRef, ...]
    collateral_families: tuple[OpaqueRef, ...]
    burst_minutes: PositiveInt | None
    cost_multiplier: NonNegative | None
    delay_minutes: NonNegativeInt | None
    funding_mode: Literal["present", "required_missing"] | None
    failure_code: OpaqueRef | None


class StressConfig(FrozenModel):
    version: OpaqueRef
    family_raw_kinds: FrozenJsonObject
    scenarios: tuple[StressScenario, ...]
    burst_base_minutes: tuple[PositiveInt, ...]
    burst_max_horizon_multiplier: Literal[2]
    cost_multipliers: tuple[NonNegative, ...]
    delay_minutes: tuple[NonNegativeInt, ...]
    funding_modes: tuple[Literal["present", "required_missing"], ...]
    failure_codes: NonemptyRefs
    require_raw_snapshot: bool

    @model_validator(mode="after")
    def declared_grids(self) -> Self:
        if self.burst_base_minutes != (1, 5, 15, 60):
            raise ValueError("burst_base_grid_invalid")
        if self.cost_multipliers != (0, 1, 1.5, 2) or self.delay_minutes != (0, 1, 2):
            raise ValueError("execution_stress_grid_invalid")
        if len({s.scenario_id for s in self.scenarios}) != len(self.scenarios):
            raise ValueError("duplicate_scenario_id")
        return self

    def burst_grid(self, horizons: tuple[int, ...]) -> tuple[int, ...]:
        if not horizons or any(h <= 0 for h in horizons):
            raise EvaluationError("EVALUATION_MANIFEST_INVALID")
        return tuple(
            sorted({*self.burst_base_minutes, self.burst_max_horizon_multiplier * max(horizons)})
        )


class ComparatorSelection(FrozenModel):
    horizon_minutes: PositiveInt
    task: Task
    role: Role
    config: BaselineConfig
    contract: ArtifactRef
    selection_ref: ArtifactRef


class FrozenComparator(FrozenModel):
    selection: ComparatorSelection
    comparator_id: OpaqueRef
    artifact: ArtifactRef
    processing: ArtifactRef
    training_cutoff: UtcDateTime
    available_classes: tuple[OpaqueRef, ...]
    dropped_columns: tuple[OpaqueRef, ...]


class FrozenComparatorSet(FrozenModel):
    comparators: tuple[FrozenComparator, ...]
    enabled: NonemptyRefs
    deferred: tuple[OpaqueRef, ...]

    @field_validator("deferred")
    @classmethod
    def persistence_deferred(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if "RiskPersistence" not in value:
            raise ValueError("risk_persistence_must_remain_deferred")
        return value

    @model_validator(mode="after")
    def deferred_only(self) -> Self:
        if "RiskPersistence" in self.enabled:
            raise ValueError("risk_persistence_must_remain_deferred")
        if set(self.enabled).intersection(self.deferred):
            raise ValueError("enabled_deferred_comparators_overlap")
        return self


class EvaluationRequest(FrozenModel):
    dataset: ArtifactRef
    fold_manifest: ArtifactRef
    phase04: ArtifactRef
    phase05: ArtifactRef
    policy_source: ArtifactRef
    candidate_bundles: tuple[ArtifactRef, ...]
    strategy_policies: tuple[ArtifactRef, ...]
    horizons: tuple[PositiveInt, ...] | None
    universe: tuple[OpaqueRef, ...] | None
    code_revision: OpaqueRef
    environment_checksum: Sha256
    gates: ValidationGateConfig
    slices: SliceConfig
    stress: StressConfig
    raw_snapshot: ArtifactRef | None
    funding_artifact: ArtifactRef | None
    comparator_selections: tuple[ComparatorSelection, ...]
    enabled_comparators: NonemptyRefs
    deferred_comparators: tuple[OpaqueRef, ...]
    candidate_experiment_count: PositiveInt
    policy_experiment_count: PositiveInt
    metric_config_version: OpaqueRef
    output_namespace: OpaqueRef


class HorizonEvidence(FrozenModel):
    horizon_minutes: PositiveInt
    candidate: ArtifactRef
    policy: ArtifactRef
    contracts: tuple[ArtifactRef, ...]
    generated_interface: ArtifactRef
    processing: tuple[ArtifactRef, ...]
    transforms: tuple[ArtifactRef, ...]
    calibrations: tuple[ArtifactRef, ...]
    anomaly: ArtifactRef
    fusion: tuple[ArtifactRef, ...]
    supported_conditions: NonemptyRefs
    mandatory_classes: NonemptyRefs


class EvaluationManifest(FrozenModel):
    _provenance: Any = PrivateAttr(default=None)
    evaluation_id: Sha256
    schema_version: Literal[1]
    request: EvaluationRequest
    locked_oos: TemporalSlice
    source_snapshots: tuple[ArtifactRef, ...]
    universe: NonemptyRefs
    horizons: tuple[PositiveInt, ...]
    horizon_evidence: tuple[HorizonEvidence, ...]
    comparators: FrozenComparatorSet
    stress_burst_minutes: tuple[PositiveInt, ...]
    simulator_version: OpaqueRef
    accounting_version: OpaqueRef
    execution_assumptions: FrozenJsonObject
    required_predictive_metrics: NonemptyRefs
    required_trading_metrics: NonemptyRefs
    degradation_comparators: NonemptyRefs
    artifact_schema_versions: FrozenJsonObject

    @model_validator(mode="after")
    def canonical_identity(self) -> Self:
        if self.evaluation_id != evaluation_id(self.model_dump(mode="json")):
            raise ValueError("evaluation_identity_mismatch")
        if not self.horizons or self.stress_burst_minutes != self.request.stress.burst_grid(
            self.horizons
        ):
            raise ValueError("manifest_horizons_or_stress_invalid")
        return self

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> Self:
        try:
            return cls.model_validate(payload)
        except ValidationError as exc:
            raise EvaluationError("EVALUATION_MANIFEST_INVALID") from exc


class ConsumedScope(FrozenModel):
    source: ArtifactRef
    universe: NonemptyRefs
    start: UtcDateTime
    end: UtcDateTime


class LockedOOSReceipt(FrozenModel):
    receipt_id: Sha256
    evaluation_id: Sha256
    manifest_sha256: Sha256
    locked_oos: TemporalSlice
    source_checksums: tuple[ArtifactRef, ...]
    timestamp: UtcDateTime
    prior_state: Literal["SEALED/NOT_EVALUATED"]
    new_state: Literal["CONSUMED"]
    consumed_scopes: Annotated[tuple[ConsumedScope, ...], Field(min_length=1)]


class CheckedEvaluation(FrozenModel):
    request: EvaluationRequest
    verified_refs: tuple[ArtifactRef, ...]
    metadata: FrozenJsonObject
    roots: dict[str, Path] = Field(exclude=True, repr=False)
    status: Literal["SOURCES_READY", "FROZEN_READY"]


class PreflightIssue(FrozenModel):
    code: OpaqueRef
    artifact_id: OpaqueRef | None
    detail: str


class PreflightResult(FrozenModel):
    status: Literal["BLOCKED", "SOURCES_READY", "FROZEN_READY"]
    issues: tuple[PreflightIssue, ...]
    checked_refs: tuple[ArtifactRef, ...]
    locked_oos_state: Literal["SEALED/NOT_EVALUATED"]
    checked: CheckedEvaluation | None


class EvaluationPrediction(FrozenModel):
    base_example_id: OpaqueRef
    feature_variant_id: OpaqueRef
    variant_kind: OpaqueRef
    instrument: OpaqueRef
    exchange: OpaqueRef
    market_type: OpaqueRef
    symbol: OpaqueRef
    decision_time: UtcDateTime
    available_time: UtcDateTime
    label_end_time: UtcDateTime
    horizon_minutes: PositiveInt
    task: Task
    comparator_id: OpaqueRef
    path_id: OpaqueRef
    role: Literal["PRIMARY", "FALLBACK", "UNAVAILABLE", "DIAGNOSTIC_PRIMARY"]
    contract_id: OpaqueRef | None
    condition: tuple[OpaqueRef, ...]
    material_class: OpaqueRef
    quality_tier: OpaqueRef | None
    gap_profile: OpaqueRef | None
    period_id: OpaqueRef
    market_bucket: OpaqueRef
    target_direction: Literal["down", "flat", "up"] | None
    target_value: Finite | None
    sample_weight: Annotated[float, Field(gt=0, allow_inf_nan=False)]
    raw_probabilities: tuple[Fraction, Fraction, Fraction] | None
    calibrated_probabilities: tuple[Fraction, Fraction, Fraction] | None
    raw_regression: Finite | None
    inverse_regression: Finite | None
    evaluated_regression: Finite | None
    fused_score: Finite | None
    anomaly_state: OpaqueRef | None
    prediction_status: OpaqueRef
    signal_status: OpaqueRef
    reasons: tuple[OpaqueRef, ...]
    latency_ms: NonNegative | None
    processing_ref: ArtifactRef | None = None
    transform_ref: ArtifactRef | None = None
    interface_ref: ArtifactRef | None = None
    calibration_ref: ArtifactRef | None = None
    fusion_ref: ArtifactRef | None = None
    anomaly_ref: ArtifactRef | None = None
    interval_lower: Finite | None = None
    interval_upper: Finite | None = None
    uncertainty_method: OpaqueRef | None = None

    @model_validator(mode="after")
    def no_fabricated_prediction(self) -> Self:
        values = (
            self.raw_probabilities,
            self.calibrated_probabilities,
            self.raw_regression,
            self.inverse_regression,
            self.evaluated_regression,
            self.fused_score,
            self.interval_lower,
            self.interval_upper,
        )
        if (self.role == "UNAVAILABLE" or self.prediction_status == "NO_PREDICTION") and any(
            value is not None for value in values
        ):
            raise ValueError("unavailable_prediction_must_be_null")
        for probabilities in (self.raw_probabilities, self.calibrated_probabilities):
            if probabilities is not None and abs(sum(probabilities) - 1) > 1e-10:
                raise ValueError("probabilities_must_sum_to_one")
        if (self.interval_lower is None) != (self.interval_upper is None) or (
            self.interval_lower is not None
            and (
                self.interval_upper is None
                or self.interval_lower > self.interval_upper
                or self.uncertainty_method is None
            )
        ):
            raise ValueError("uncertainty_interval_invalid")
        return self


class RawOOSAuthorization(FrozenModel):
    _proof: Any = PrivateAttr(default=None)
    evaluation_id: Sha256
    receipt_id: Sha256


class EvaluationResult(FrozenModel):
    manifest: EvaluationManifest
    receipt: LockedOOSReceipt
    tables: dict[str, Any]
    decisions: FrozenJsonObject
    omissions: tuple[FrozenJsonObject, ...]
    provenance: Literal["FIRST_LOCKED_OOS", "EXACT_REPLAY", "POST_SELECTION_HISTORICAL"]
    original_receipt_id: Sha256


def evaluation_id(payload: dict[str, Any]) -> str:
    identity = {key: value for key, value in payload.items() if key != "evaluation_id"}
    return sha256(
        json.dumps(
            identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
    ).hexdigest()
