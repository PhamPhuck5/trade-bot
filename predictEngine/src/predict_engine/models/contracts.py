from __future__ import annotations

from typing import Literal

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenModel
from predict_engine.models.selection import GateConfig


class ResourceConfig(FrozenModel):
    trial_timeout_seconds: float = Field(default=600.0, gt=0)
    study_timeout_seconds: float = Field(default=7200.0, gt=0)
    max_process_bytes: int = Field(default=3_221_225_472, gt=0)
    max_output_bytes: int = Field(default=2_000_000_000, gt=0)
    max_allocated_output_bytes: int = Field(default=6_000_000_000, gt=0)
    operator_scope_bytes: int = Field(default=30_000_000_000, gt=0)
    single_latency_p95_ms: float = Field(default=50.0, gt=0)
    batch_latency_p95_ms: float = Field(default=250.0, gt=0)
    max_horizon_bundle_bytes: int = Field(default=268_435_456, gt=0)
    batch_size: int = Field(default=256, gt=0)
    threads: Literal[1] = 1


class CandidateConfig(FrozenModel):
    protocol_version: str = "phase05_core_gbdt_v1"
    search_space_version: str = "bounded_cpu_dense_v1"
    training_policy_version: str = "nested_purged_tail_v1"
    lightgbm_trials: int = Field(default=20, ge=1, le=20)
    xgboost_trials: int = Field(default=10, ge=1, le=15)
    maximum_attempt_multiplier: int = Field(default=2, ge=1, le=4)
    maximum_rounds: int = Field(default=300, gt=0)
    early_stop_patience: int = Field(default=30, gt=0)
    inner_tail_days: int = Field(default=14, gt=0)
    seeds: tuple[int, int, int] = (42, 43, 44)
    calibration_minimum_prior_folds: int = Field(default=2, gt=0)
    calibration_minimum_folds: int = Field(default=5, gt=0)
    calibration_minimum_weight: int = Field(default=1000, gt=0)
    native_atol: float = Field(default=1e-10, gt=0)
    native_rtol: float = Field(default=1e-8, gt=0)
    return_scale_floor: float = Field(default=1e-6, gt=0)
    risk_epsilon: float = Field(default=1e-8, gt=0)
    risk_lower_quantile: float = Field(default=0.05, gt=0, lt=1)
    minimum_risk_multiplier: float = Field(default=0.1, gt=0, le=1)
    explanation_sample_rows: int = Field(default=256, gt=0)
    gates: GateConfig = GateConfig()
    resources: ResourceConfig = ResourceConfig()

    @model_validator(mode="after")
    def unique_seeds(self) -> CandidateConfig:
        if len(set(self.seeds)) != 3:
            raise ValueError("SEED_POLICY_INVALID")
        return self
