from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.datasets.artifacts import DatasetManifest, _json_bytes
from predict_engine.labels.contracts import CostModelConfig

type Task = Literal["direction", "forward_return", "realized_risk"]
type Role = Literal["PRIMARY", "FALLBACK"]


class ExperimentError(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def canonical_id(value: FrozenModel) -> str:
    return sha256(_json_bytes(value.model_dump(mode="json"))).hexdigest()


class FeatureRule(FrozenModel):
    name: str = Field(min_length=1)
    allow_missing: bool
    minimum_coverage: float = Field(ge=0, le=1)
    maximum_age_seconds: float = Field(gt=0)


class ModelInputContract(FrozenModel):
    task: Task
    horizon_minutes: int = Field(gt=0)
    model_family: str = Field(min_length=1)
    role: Role
    feature_version: str = Field(min_length=1)
    implementation_revision: str = Field(min_length=1)
    source_time_policy: str = Field(min_length=1)
    proposal_id: str = Field(min_length=1)
    predictor_columns: tuple[str, ...] = Field(min_length=1)
    rules: tuple[FeatureRule, ...] = Field(min_length=1)
    maximum_anchor_age_seconds: float = Field(gt=0)
    paired_primary_id: str | None
    supported_conditions: tuple[str, ...]
    mandatory_classes: tuple[str, ...]

    @model_validator(mode="after")
    def validate_inputs(self) -> ModelInputContract:
        predictors = self.predictor_columns
        names = [rule.name for rule in self.rules]
        if len(set(predictors)) != len(predictors) or len(set(names)) != len(names):
            raise ValueError("MODEL_INPUT_CONTRACT_INVALID")
        if any(not col.startswith(("f__", "m__", "a__", "c__", "fc__")) for col in predictors):
            raise ValueError("MODEL_INPUT_CONTRACT_INVALID")
        if any(col.split("__", 1)[1] not in names for col in predictors):
            raise ValueError("MODEL_INPUT_CONTRACT_INVALID")
        if self.role == "PRIMARY" and any(r.allow_missing for r in self.rules):
            raise ValueError("MODEL_INPUT_CONTRACT_INVALID")
        if self.role == "FALLBACK" and not self.paired_primary_id:
            raise ValueError("MODEL_INPUT_CONTRACT_INVALID")
        return self

    @property
    def assessor_columns(self) -> tuple[str, ...]:
        return tuple(
            f"{prefix}__{rule.name}" for rule in self.rules for prefix in ("f", "m", "a", "c")
        )


class ProcessingSpec(FrozenModel):
    role: Role
    input_contract_id: str
    predictor_columns: tuple[str, ...]
    implementation_revision: str
    source_time_policy: str
    preprocessing: Literal["median_standardize_masks_v1"] = "median_standardize_masks_v1"


class WalkForwardConfig(FrozenModel):
    minimum_train_days: int = Field(gt=0)
    validation_days: int = Field(gt=0)
    step_days: int = Field(gt=0)
    minimum_evaluable_folds: int = Field(ge=8)
    locked_oos_start: UtcDateTime
    locked_oos_end: UtcDateTime
    minimum_train_rows: int = Field(gt=0)
    minimum_eval_rows: int = Field(gt=0)
    minimum_slice_rows: int = Field(gt=0)
    minimum_condition_train_rows: int = Field(gt=0)
    minimum_condition_eval_rows: int = Field(gt=0)

    @model_validator(mode="after")
    def validate_windows(self) -> WalkForwardConfig:
        if self.step_days < self.validation_days or self.locked_oos_start >= self.locked_oos_end:
            raise ValueError("FOLD_LEAKAGE_DETECTED")
        return self


class AnomalyConfig(FrozenModel):
    robust_warning: float = Field(gt=0)
    robust_unsafe: float = Field(gt=0)
    warning_quantile: float = Field(gt=0, lt=1)
    unsafe_quantile: float = Field(gt=0, lt=1)
    seed: int

    @model_validator(mode="after")
    def validate_thresholds(self) -> AnomalyConfig:
        if (
            self.robust_warning >= self.robust_unsafe
            or self.warning_quantile >= self.unsafe_quantile
        ):
            raise ValueError("ANOMALY_BENCHMARK_INVALID")
        return self


class ExperimentConfig(FrozenModel):
    protocol_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    folds: WalkForwardConfig
    anomaly: AnomalyConfig
    costs: CostModelConfig
    contracts: tuple[ModelInputContract, ...] = Field(min_length=1)
    seed: int
    risk_persistence_mapping: dict[int, str]
    risk_persistence_units_confirmed: bool
    deferred_comparators: tuple[str, ...]
    balanced_logistic_diagnostic: bool
    max_output_bytes: int = Field(gt=0)
    max_allocated_output_bytes: int = Field(default=6_000_000_000, gt=0)
    operator_scope_bytes: int = Field(gt=0)

    @model_validator(mode="after")
    def validate_experiment(self) -> ExperimentConfig:
        if "RiskPersistence" not in self.deferred_comparators and (
            not self.risk_persistence_mapping or not self.risk_persistence_units_confirmed
        ):
            raise ValueError("RISK_PERSISTENCE_FEATURE_INVALID")
        ids = [canonical_id(c) for c in self.contracts]
        if len(ids) != len(set(ids)):
            raise ValueError("MODEL_INPUT_CONTRACT_INVALID")
        return self


@dataclass(frozen=True, slots=True)
class DatasetRef:
    root: Path
    manifest: DatasetManifest


class FoldSpec(FrozenModel):
    fold_id: str
    train_start: UtcDateTime
    train_end: UtcDateTime
    validation_start: UtcDateTime
    validation_end: UtcDateTime
    effective_lookahead_minutes: int = Field(gt=0)
    embargo_end: UtcDateTime
    prior_embargo_windows: tuple[tuple[UtcDateTime, UtcDateTime], ...] = ()

    @model_validator(mode="after")
    def validate_boundaries(self) -> FoldSpec:
        if not self.train_start < self.train_end < self.validation_start < self.validation_end:
            raise ValueError("FOLD_LEAKAGE_DETECTED")
        return self
