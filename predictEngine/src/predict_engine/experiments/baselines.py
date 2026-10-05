from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
from sklearn.base import BaseEstimator  # type: ignore[import-untyped]
from sklearn.linear_model import (  # type: ignore[import-untyped]
    ElasticNet,
    LogisticRegression,
    Ridge,
)
from threadpoolctl import threadpool_limits  # type: ignore[import-untyped]

from predict_engine.data.contracts import FrozenModel
from predict_engine.experiments.contracts import ExperimentError, ModelInputContract, Task
from predict_engine.experiments.preprocessing import make_pipeline

CLASSES = ("down", "flat", "up")
PROB_COLUMNS = ("prob_down", "prob_flat", "prob_up")
PREDICTION_METADATA = (
    "base_example_id",
    "feature_variant_id",
    "variant_kind",
    "exchange",
    "market_type",
    "symbol",
    "decision_time",
    "horizon_minutes",
    "quality_tier",
    "gap_profile",
    "target_direction",
    "target_forward_return",
    "target_realized_risk",
    "label_end_time",
    "condition",
    "partial_core_window",
    "bounded_delay",
    "sample_weight",
)


class BaselineConfig(FrozenModel):
    task: Task
    name: str
    seed: int = 42
    minimum_train_rows: int = 1
    minimum_eval_rows: int = 1
    persistence_column: str | None = None
    persistence_units_confirmed: bool = False

    @property
    def diagnostic(self) -> bool:
        return self.name == "LogisticBalanced"


@dataclass(frozen=True)
class BaselineResult:
    status: str
    predictions: Any
    pipeline: Any = None
    reason: str | None = None
    available_classes: tuple[str, ...] = ()


def baseline_configs(task: str) -> tuple[BaselineConfig, ...]:
    names = {
        "direction": ("AlwaysFlat", "TrainPrior", "LogisticRegression", "LogisticBalanced"),
        "forward_return": ("ZeroReturn", "TrainMedianReturn", "Ridge", "ElasticNet"),
        "realized_risk": ("TrainMedianRisk", "Ridge", "ElasticNet"),
    }
    return tuple(BaselineConfig(task=task, name=name) for name in names[task])  # type: ignore[arg-type]


def weighted_median(values: Any, weights: Any) -> float:
    order = np.argsort(values, kind="stable")
    ordered, w = np.asarray(values)[order], np.asarray(weights)[order]
    cumulative = np.cumsum(w)
    midpoint = w.sum() / 2
    i = int(np.searchsorted(cumulative, midpoint, side="left"))
    if cumulative[i] == midpoint and i + 1 < len(ordered):
        return float((ordered[i] + ordered[i + 1]) / 2)
    return float(ordered[i])


class NaiveEstimator(BaseEstimator):  # type: ignore[misc]
    def __init__(self, name: str) -> None:
        self.name = name

    def fit(self, X: Any, y: Any, sample_weight: Any = None) -> NaiveEstimator:
        weights = np.ones(len(y)) if sample_weight is None else np.asarray(sample_weight)
        self.classes_ = np.asarray(CLASSES)
        counts = np.asarray([weights[np.asarray(y) == name].sum() + 1 for name in CLASSES])
        self.prior_ = counts / counts.sum()
        self.constant_ = (
            0.0
            if self.name == "ZeroReturn"
            else (weighted_median(y, weights) if self.name.startswith("TrainMedian") else 0.0)
        )
        return self

    def predict(self, X: Any) -> Any:
        return np.full(len(X), self.constant_, dtype=float)

    def predict_proba(self, X: Any) -> Any:
        values = np.asarray([0.0, 1.0, 0.0]) if self.name == "AlwaysFlat" else self.prior_
        return np.tile(values, (len(X), 1))


def fit_predict_baseline(
    train: Any, validation: Any, contract: ModelInputContract, config: BaselineConfig
) -> BaselineResult:
    if config.task != contract.task:
        raise ExperimentError("MODEL_INPUT_CONTRACT_INVALID")
    empty = validation.slice(0, 0)
    if train.num_rows < config.minimum_train_rows:
        return BaselineResult("INSUFFICIENT_TRAIN_SUPPORT", empty)
    if validation.num_rows < config.minimum_eval_rows:
        return BaselineResult("INSUFFICIENT_EVAL_SUPPORT", empty)
    target = {
        "direction": "target_direction",
        "forward_return": "target_forward_return",
        "realized_risk": "target_realized_risk",
    }[config.task]
    y = np.asarray(train[target].to_pylist())
    weights = np.asarray(train["sample_weight"].to_numpy(), dtype=float)
    if np.any(~np.isfinite(weights) | (weights <= 0)):
        raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION")
    if config.task == "direction" and not set(y).issubset(CLASSES):
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    if config.name.startswith("Logistic") and len(np.unique(y)) < 2:
        return BaselineResult("INSUFFICIENT_TRAIN_SUPPORT", empty)
    naive = config.name in (
        "AlwaysFlat",
        "TrainPrior",
        "ZeroReturn",
        "TrainMedianReturn",
        "TrainMedianRisk",
    )
    if naive:
        estimator = NaiveEstimator(config.name)
    elif config.name.startswith("Logistic"):
        estimator = LogisticRegression(
            C=1.0,
            fit_intercept=True,
            solver="lbfgs",
            max_iter=2000,
            tol=1e-6,
            class_weight="balanced" if config.diagnostic else None,
            random_state=config.seed,
        )
    elif config.name == "Ridge":
        estimator = Ridge(alpha=1.0, fit_intercept=True, tol=1e-6, solver="svd")
    elif config.name == "ElasticNet":
        estimator = ElasticNet(
            alpha=0.0001,
            l1_ratio=0.5,
            fit_intercept=True,
            max_iter=5000,
            tol=1e-6,
            selection="cyclic",
            random_state=config.seed,
        )
    elif config.name == "RiskPersistence":
        if (
            not config.persistence_units_confirmed
            or config.persistence_column not in contract.predictor_columns
        ):
            raise ExperimentError("RISK_PERSISTENCE_FEATURE_INVALID")
        raise ExperimentError("RISK_PERSISTENCE_FEATURE_INVALID")
    else:
        raise ExperimentError("MODEL_FIT_FAILED")
    pipeline = make_pipeline(contract, estimator, allow_empty=naive)
    try:
        with threadpool_limits(limits=1):
            pipeline.fit(train, y, estimator__sample_weight=weights)
            if config.task == "direction":
                probabilities = pipeline.predict_proba(validation)
            else:
                prediction = pipeline.predict(validation)
    except ExperimentError as error:
        if error.code == "INSUFFICIENT_TRAIN_SUPPORT":
            return BaselineResult(error.code, empty)
        raise
    except (ValueError, RuntimeError, np.linalg.LinAlgError) as error:
        return BaselineResult("MODEL_FIT_FAILED", empty, reason=str(error))
    result = validation.select(
        [name for name in PREDICTION_METADATA if name in validation.column_names]
    )
    available: tuple[str, ...] = ()
    if config.task == "direction":
        classes = pipeline.named_steps["estimator"].classes_
        available = tuple(str(name) for name in classes)
        for name, column in zip(CLASSES, PROB_COLUMNS, strict=True):
            # An absent estimator class is explicitly unobserved, never smoothed by this adapter.
            values = (
                probabilities[:, list(classes).index(name)]
                if name in classes
                else np.zeros(validation.num_rows)
            )
            result = result.append_column(column, pa.array(values, type=pa.float64()))
    else:
        if not np.all(np.isfinite(prediction)):
            return BaselineResult("MODEL_FIT_FAILED", empty, reason="nonfinite prediction")
        result = result.append_column("raw_prediction", pa.array(prediction, type=pa.float64()))
        evaluated = np.maximum(0.0, prediction) if config.task == "realized_risk" else prediction
        result = result.append_column(
            "evaluated_prediction", pa.array(evaluated, type=pa.float64())
        )
    return BaselineResult("PASS", result, pipeline, available_classes=available)
