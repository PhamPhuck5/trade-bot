from __future__ import annotations

from enum import StrEnum
from math import isclose, isfinite

from pydantic import Field, field_validator, model_validator

from predict_engine.data.contracts import (
    FrozenJsonObject,
    FrozenModel,
    InstrumentKey,
    MarketDataBatch,
    UtcDateTime,
)
from predict_engine.experiments.contracts import ModelInputContract as ModelInputContract
from predict_engine.features.contracts import FeatureQualityTier, GapProfile


class TaskName(StrEnum):
    DIRECTION = "direction"
    FORWARD_RETURN = "forward_return"
    REALIZED_RISK = "realized_risk"


class ModelRole(StrEnum):
    PRIMARY = "PRIMARY"
    FALLBACK = "FALLBACK"


class ValidationStatus(StrEnum):
    OOS_VALIDATED_CANDIDATE = "OOS_VALIDATED_CANDIDATE"
    PRIMARY_ONLY_VALIDATED = "PRIMARY_ONLY_VALIDATED"


class PredictionStatus(StrEnum):
    PREDICTED = "predicted"
    NO_PREDICTION = "no_prediction"
    FAILED = "failed"


class HealthState(StrEnum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNKNOWN = "unknown"
    UNSAFE = "unsafe"


class AnomalyState(StrEnum):
    NORMAL = "NORMAL"
    SUSPICIOUS = "SUSPICIOUS"
    UNSAFE = "UNSAFE"


class PipelineSpec(FrozenModel):
    implementation_id: str = Field(min_length=1)
    version: str = Field(min_length=1)
    config: FrozenJsonObject


class InputRequirementSpec(FrozenModel):
    requirement_id: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    schema_version: str = Field(min_length=1)
    parameters: FrozenJsonObject


class OpaqueSourceRef(FrozenModel):
    artifact_id: str = Field(min_length=1)
    schema_version: str = Field(min_length=1)
    checksum: str = Field(pattern="^[0-9a-f]{64}$")


def validate_horizons(value: tuple[int, ...]) -> tuple[int, ...]:
    if not value or value != tuple(sorted(set(value))) or any(item <= 0 for item in value):
        raise ValueError("horizons_must_be_positive_sorted_unique")
    return value


class PredictionRequest(FrozenModel):
    request_id: str | None = Field(default=None, min_length=1)
    instrument: InstrumentKey
    as_of: UtcDateTime
    horizons_minutes: tuple[int, ...]
    batches: tuple[MarketDataBatch, ...]
    source_refs: tuple[OpaqueSourceRef, ...] = ()
    health_state: HealthState = HealthState.UNKNOWN
    expected_bundle_ids: dict[int, str] = Field(default_factory=dict)

    _horizons = field_validator("horizons_minutes")(validate_horizons)


class DirectionTaskOutput(FrozenModel):
    probabilities: tuple[float, float, float]

    @model_validator(mode="after")
    def validate_probabilities(self) -> DirectionTaskOutput:
        if not all(isfinite(x) and 0 <= x <= 1 for x in self.probabilities):
            raise ValueError("direction_probability_invalid")
        if not isclose(sum(self.probabilities), 1.0, abs_tol=1e-6, rel_tol=0):
            raise ValueError("direction_probability_sum_invalid")
        return self


class ReturnTaskOutput(FrozenModel):
    expected_forward_return: float = Field(allow_inf_nan=False)


class RiskTaskOutput(FrozenModel):
    predicted_realized_risk: float = Field(ge=0, allow_inf_nan=False)


type TaskOutput = DirectionTaskOutput | ReturnTaskOutput | RiskTaskOutput


class TaskPredictions(FrozenModel):
    direction_class_order: tuple[str, str, str] = ("DOWN", "FLAT", "UP")
    direction_probabilities: tuple[float, float, float]
    expected_forward_return: float = Field(allow_inf_nan=False)
    predicted_realized_risk: float = Field(ge=0, allow_inf_nan=False)
    fused_score: float = Field(ge=-1, le=1, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_outputs(self) -> TaskPredictions:
        if self.direction_class_order != ("DOWN", "FLAT", "UP"):
            raise ValueError("direction_class_order_invalid")
        DirectionTaskOutput(probabilities=self.direction_probabilities)
        return self


class TaskModelLineage(FrozenModel):
    task: TaskName
    role: ModelRole
    model_version: str
    contract_id: str
    contract_checksum: str
    processing_id: str
    processing_checksum: str
    transform_checksum: str
    calibration_checksum: str
    uncertainty_checksum: str
    pipeline_implementation_id: str
    pipeline_version: str
    pipeline_checksum: str


class FeatureDiagnostics(FrozenModel):
    pipeline_implementation_id: str
    pipeline_version: str
    pipeline_checksum: str
    quality_tier: FeatureQualityTier
    gap_profile: GapProfile
    anchor_time: UtcDateTime | None
    reasons: tuple[str, ...]


class HorizonPredictionResult(FrozenModel):
    horizon_minutes: int = Field(gt=0)
    status: PredictionStatus
    bundle_id: str | None = None
    latency_ms: float = Field(ge=0, allow_inf_nan=False)
    reason: str | None = None
    selected_model_role: ModelRole | None = None
    selected_condition: str | None = None
    material_classes: tuple[str, ...] = ()
    task_lineage: tuple[TaskModelLineage, ...] = ()
    feature_diagnostics: tuple[FeatureDiagnostics, ...] = ()
    contract_assessments: FrozenJsonObject = Field(default_factory=dict)
    validation_status: ValidationStatus | None = None
    evaluation_id: str | None = None
    restricted_diagnostics: bool = False
    anomaly_state: AnomalyState | None = None
    anomaly_version: str | None = None
    fusion_version: str | None = None
    predictions: TaskPredictions | None = None
    warnings: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_result(self) -> HorizonPredictionResult:
        predicted = self.status == PredictionStatus.PREDICTED
        if predicted != (self.predictions is not None):
            raise ValueError("prediction_status_payload_mismatch")
        if predicted and (self.selected_model_role is None or len(self.task_lineage) != 3):
            raise ValueError("prediction_lineage_missing")
        return self


class PredictionEnvelope(FrozenModel):
    request_id: str
    instrument: InstrumentKey
    requested_as_of: UtcDateTime
    effective_as_of: UtcDateTime
    generated_at: UtcDateTime
    health_state: HealthState
    input_fingerprint: str = Field(pattern="^[0-9a-f]{64}$")
    source_refs: tuple[OpaqueSourceRef, ...]
    results: tuple[HorizonPredictionResult, ...]
    audit_status: str
    warnings: tuple[str, ...] = ()
