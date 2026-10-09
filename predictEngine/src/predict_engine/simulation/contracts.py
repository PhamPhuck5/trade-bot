from __future__ import annotations

from math import isfinite
from typing import Annotated, Any, Literal, Self

from pydantic import Field, PrivateAttr, StrictInt, field_validator, model_validator

from predict_engine.data.contracts import FrozenModel, UtcDateTime

PositiveInt = Annotated[StrictInt, Field(gt=0)]
NonNegativeInt = Annotated[StrictInt, Field(ge=0)]
FiniteNonNegative = Annotated[float, Field(ge=0, allow_inf_nan=False)]
OpaqueRef = Annotated[str, Field(min_length=1, pattern=r"^[A-Za-z0-9_.-]+$")]
Sha256 = Annotated[str, Field(pattern=r"^[a-fA-F0-9]{64}$")]
THRESHOLD_GRID = (0.10, 0.20, 0.30, 0.40, 0.50)
HOLD_STATUSES = frozenset(
    {
        "NO_PREDICTION",
        "ANOMALY_GATE_BLOCKED",
        "FUSION_UNAVAILABLE",
        "POLICY_GATE_FAILED",
        "MARKET_MODE_UNSUPPORTED",
        "MODEL_FAILURE",
        "SCHEMA_FAILURE",
        "ARTIFACT_FAILURE",
        "UNSUPPORTED_CONDITION",
    }
)


class SimulationError(ValueError):
    """Stable contract failure or explicit expected research outcome."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class SimulationConfig(FrozenModel):
    horizon_minutes: PositiveInt
    universe: tuple[OpaqueRef, ...]
    threshold_grid: tuple[float, ...] = THRESHOLD_GRID
    cadence_minutes: PositiveInt = 1
    execution_delay_minutes: NonNegativeInt = 0
    round_trip_cost_bps: FiniteNonNegative = 10
    funding_required: bool = True
    min_folds: PositiveInt = 5
    min_calendar_days_per_fold: PositiveInt = 5
    min_predictions_per_fold: PositiveInt = 100
    min_completed_trades_per_fold: PositiveInt = 10
    min_coverage: Annotated[float, Field(gt=0, le=1, allow_inf_nan=False)] = 0.05
    min_predictions_per_instrument: PositiveInt = 100
    min_predictions_per_condition: PositiveInt = 100
    mandatory_conditions: tuple[str, ...] = ()
    require_role_transitions: bool = True
    equivalence_tolerance: FiniteNonNegative = 1e-12
    accounting_atol: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 1e-10
    schema_version: Literal[1] = 1
    policy_candidate_set_version: Literal["score_grid_v1"] = "score_grid_v1"
    execution_accounting_version: Literal["constant_notional_v1"] = "constant_notional_v1"
    cost_scenario_version: Literal["research_cost_v1"] = "research_cost_v1"
    simulator_version: Literal["phase055_v1"] = "phase055_v1"
    execution_policy_version: Literal["next_minute_vwap_v1"] = "next_minute_vwap_v1"

    @field_validator("universe", "mandatory_conditions")
    @classmethod
    def unique_values(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if len(set(value)) != len(value) or any(not item for item in value):
            raise ValueError("values_must_be_nonempty_and_unique")
        return value

    @field_validator("universe")
    @classmethod
    def nonempty_universe(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value:
            raise ValueError("universe_must_be_nonempty")
        return value

    @field_validator("threshold_grid")
    @classmethod
    def declared_grid(cls, value: tuple[float, ...]) -> tuple[float, ...]:
        if value != THRESHOLD_GRID:
            raise ValueError("threshold_grid_must_be_predeclared")
        return value


class PolicyConfig(FrozenModel):
    config: SimulationConfig
    threshold: Annotated[float, Field(allow_inf_nan=False)]

    @model_validator(mode="after")
    def declared_threshold(self) -> Self:
        if self.threshold not in self.config.threshold_grid:
            raise ValueError("threshold_not_in_declared_grid")
        return self


class PredictionEvent(FrozenModel):
    decision_time: UtcDateTime
    available_time: UtcDateTime
    fold_id: str
    instrument: str
    market_type: str
    horizon_minutes: PositiveInt
    path_id: str
    role: str
    status: str
    fused_score: float | None = None
    condition: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    base_example_id: str
    variant_id: str
    quality_tier: str | None = None
    gap_profile: str | None = None
    market_bucket: str | None = None


class ExecutionBar(FrozenModel):
    instrument: str
    bar_start: UtcDateTime
    available_time: UtcDateTime
    vwap: float | None = None
    duration_minutes: Literal[1] = 1

    @field_validator("vwap")
    @classmethod
    def unavailable_nonfinite_price(cls, value: float | None) -> float | None:
        """Canonicalize missing execution evidence; preserve structural price guards."""
        return value if value is None or isfinite(value) else None


class FundingEvent(FrozenModel):
    instrument: str
    event_time: UtcDateTime
    available_time: UtcDateTime
    rate: float
    source_ref: OpaqueRef


class FundingCoverage(FrozenModel):
    instrument: str
    start: UtcDateTime
    end: UtcDateTime
    complete: bool
    source_ref: OpaqueRef


class DevelopmentFold(FrozenModel):
    fold_id: str
    train_end: UtcDateTime
    validation_start: UtcDateTime
    validation_end: UtcDateTime
    sealed_start: UtcDateTime


class InputLineage(FrozenModel):
    dataset_id: OpaqueRef
    dataset_sha256: Sha256
    fold_manifest_id: OpaqueRef
    fold_manifest_sha256: Sha256
    bundle_id: OpaqueRef
    bundle_sha256: Sha256
    source_status: OpaqueRef
    oos_status: Literal["SEALED/NOT_EVALUATED"] = "SEALED/NOT_EVALUATED"
    schema_version: Literal[1] = 1
    primary_bundle_ref: OpaqueRef | None = None
    fallback_bundle_ref: OpaqueRef | None = None
    prediction_source_ref: OpaqueRef | None = None
    processing_ref: OpaqueRef | None = None
    calibration_ref: OpaqueRef | None = None
    interface_ref: OpaqueRef | None = None
    funding_artifact_id: OpaqueRef | None = None
    funding_artifact_sha256: Sha256 | None = None

    @model_validator(mode="after")
    def paired_funding_identity(self) -> Self:
        if (self.funding_artifact_id is None) != (self.funding_artifact_sha256 is None):
            raise ValueError("funding_identity_must_include_id_and_sha256")
        return self


class LockedReplayWindow(FrozenModel):
    kind: Literal["locked_oos"] = "locked_oos"
    fold_id: str
    evaluation_id: Sha256
    start: UtcDateTime
    end: UtcDateTime

    @property
    def validation_start(self) -> Any:
        return self.start

    @property
    def validation_end(self) -> Any:
        return self.end


class EvaluationLineage(FrozenModel):
    kind: Literal["locked_oos"] = "locked_oos"
    evaluation_id: Sha256
    dataset_id: OpaqueRef
    dataset_sha256: Sha256
    receipt_id: Sha256
    policy_sha256: Sha256
    oos_status: Literal["CONSUMED"] = "CONSUMED"
    scenario_id: OpaqueRef | None = None
    funding_status: Literal[
        "OBSERVED", "MISSING_REQUIRED", "ABSENT_OPTIONAL", "INTENTIONALLY_SUPPRESSED_REQUIRED"
    ] = "MISSING_REQUIRED"
    funding_artifact_id: OpaqueRef | None = None
    funding_artifact_sha256: Sha256 | None = None


class ReplayAuthorization(FrozenModel):
    """Public identity alone grants no access; a freshly verified private proof is required."""

    _proof: Any = PrivateAttr(default=None)
    evaluation_id: Sha256
    receipt_id: Sha256


class ReplayInputs(FrozenModel):
    _source_proof: Any = PrivateAttr(default=None)
    fold: DevelopmentFold | LockedReplayWindow
    horizon_minutes: PositiveInt
    path_id: str
    universe: tuple[OpaqueRef, ...]
    predictions: tuple[PredictionEvent, ...] = ()
    bars: tuple[ExecutionBar, ...] = ()
    funding: tuple[FundingEvent, ...] = ()
    funding_coverage: tuple[FundingCoverage, ...] = ()
    lineage: InputLineage | EvaluationLineage
