"""Fixed estimators and purged inner-only calibration."""

from dataclasses import dataclass
from typing import Any

import lightgbm as lgb
import numpy as np
from numpy.typing import NDArray
from sklearn.ensemble import HistGradientBoostingRegressor  # type: ignore[import-untyped]
from sklearn.impute import SimpleImputer  # type: ignore[import-untyped]
from sklearn.linear_model import Ridge  # type: ignore[import-untyped]
from sklearn.pipeline import Pipeline  # type: ignore[import-untyped]
from sklearn.preprocessing import StandardScaler  # type: ignore[import-untyped]
from threadpoolctl import threadpool_limits  # type: ignore[import-untyped]

from .data import Training

HGB = {
    "loss": "squared_error",
    "max_iter": 80,
    "learning_rate": 0.05,
    "max_leaf_nodes": 15,
    "min_samples_leaf": 100,
    "l2_regularization": 10.0,
    "max_bins": 63,
    "early_stopping": False,
    "random_state": 42,
}
LIGHTGBM = {
    "n_estimators": 100,
    "learning_rate": 0.05,
    "num_leaves": 15,
    "max_depth": 5,
    "min_child_samples": 100,
    "reg_lambda": 10.0,
    "n_jobs": 1,
    "random_state": 42,
    "deterministic": True,
    "force_col_wise": True,
    "verbosity": -1,
}  # type: dict[str, Any]
PARAMETERS = {
    "ridge": {"alpha": 100, "random_state": 42},
    "hgb": HGB,
    "lightgbm": {**LIGHTGBM, "objectives": {"mean": "regression", "quantiles": [0.1, 0.9]}},
}
FAMILIES = tuple(PARAMETERS)


@dataclass(frozen=True)
class Predicted:
    mean: NDArray[np.float64]
    risk: NDArray[np.float64]
    lower: NDArray[np.float64] | None
    upper: NDArray[np.float64] | None
    metadata: dict[str, Any]


def fit_mean(family: str, features: NDArray[np.float64], targets: NDArray[np.float64]) -> Any:
    if family == "ridge":
        estimator = Pipeline(
            [
                (
                    "imputer",
                    SimpleImputer(strategy="median", add_indicator=True, keep_empty_features=True),
                ),
                ("scaler", StandardScaler()),
                ("ridge", Ridge(alpha=100, random_state=42)),
            ]
        )
    elif family == "hgb":
        estimator = HistGradientBoostingRegressor(**HGB)
    elif family == "lightgbm":
        estimator = _lightgbm(features, targets)
        return estimator
    else:
        raise ValueError(f"unsupported family {family}")
    with threadpool_limits(limits=1):
        return estimator.fit(features, targets)


def _lightgbm(
    features: NDArray[np.float64], targets: NDArray[np.float64], quantile: float | None = None
) -> Any:
    params: dict[str, Any] = (
        {"objective": "regression"}
        if quantile is None
        else {
            "objective": "quantile",
            "alpha": quantile,
        }
    )
    with threadpool_limits(limits=1):
        return lgb.LGBMRegressor(**LIGHTGBM, **params).fit(features, targets).booster_


def fit_risk(training: Training, validation_features: NDArray[np.float64]) -> NDArray[np.float64]:
    log_risk = np.log(np.maximum(training.outer.realized_risk, 1e-8))
    estimator = fit_mean("hgb", training.outer.features, log_risk)
    with threadpool_limits(limits=1):
        return np.asarray(np.exp(estimator.predict(validation_features)), dtype=np.float64)


def _calibrate(
    prediction: NDArray[np.float64], targets: NDArray[np.float64]
) -> tuple[float, float, float]:
    center = float(prediction.mean())
    target_center = float(targets.mean())
    centered = prediction - center
    denominator = float(centered @ centered)
    slope = (
        float(np.clip(centered @ (targets - target_center) / denominator, 0, 1))
        if denominator
        else 0.0
    )
    residual = targets - (target_center + slope * centered)
    return slope, target_center - slope * center, float(np.sqrt(np.mean(residual**2)))


def fit_predict(
    family: str,
    training: Training,
    validation_features: NDArray[np.float64],
    learned_risk: NDArray[np.float64],
) -> Predicted:
    """Fit using training only. Validation supplies an unlabeled prediction matrix."""
    fit, tail, outer = training.fit, training.tail, training.outer
    with threadpool_limits(limits=1):
        inner = fit_mean(family, fit.features, fit.returns)
        slope, intercept, floor = _calibrate(inner.predict(tail.features), tail.returns)
        final = fit_mean(family, outer.features, outer.returns)
        mean = np.asarray(intercept + slope * final.predict(validation_features), dtype=np.float64)
        risk = np.maximum(learned_risk, floor)
        metadata: dict[str, Any] = {
            "mean_slope": slope,
            "mean_intercept": intercept,
            "inner_residual_rmse_floor": floor,
        }
        if family != "lightgbm":
            return Predicted(mean, risk, None, None, metadata)
        bands = []
        for quantile in (0.1, 0.9):
            shape = _lightgbm(fit.features, fit.returns, quantile)
            offset = float(np.quantile(tail.returns - shape.predict(tail.features), quantile))
            model = _lightgbm(outer.features, outer.returns, quantile)
            bands.append(np.asarray(offset + model.predict(validation_features), dtype=np.float64))
            metadata[f"quantile_{quantile}_offset"] = offset
        lower, upper = np.minimum(*bands), np.maximum(*bands)
        metadata["interval_crossings_corrected"] = int(np.count_nonzero(bands[0] > bands[1]))
        # Convert 10–90% width to a normal-equivalent scale; report empirical coverage.
        risk = np.maximum(risk, (upper - lower) / 2.5631031310892007)
        return Predicted(mean, risk, lower, upper, metadata)
