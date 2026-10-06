from __future__ import annotations

from typing import Any

import numpy as np
import pyarrow.compute as pc  # type: ignore[import-untyped]

from predict_engine.experiments.baselines import weighted_median
from predict_engine.experiments.contracts import ExperimentError
from predict_engine.experiments.metrics import weighted_quantile


def fit_policy(
    training: Any,
    role: str,
    *,
    return_floor: float = 1e-6,
    risk_epsilon: float = 1e-8,
    risk_quantile: float = 0.05,
    minimum_risk_multiplier: float = 0.1,
) -> dict[str, Any]:
    w = training["sample_weight"].to_numpy()
    risk = training["target_realized_risk"].to_numpy()
    returns = training["target_forward_return"].to_numpy()
    return {
        "version": "fixed_half_weights_v1",
        "role": role,
        "return_scale": max(weighted_median(np.abs(returns), w), return_floor),
        "risk_reference": weighted_median(risk, w),
        "risk_floor": max(risk_epsilon, weighted_quantile(risk, w, risk_quantile)),
        "minimum_risk_multiplier": minimum_risk_multiplier,
        "direction_weight": 0.5,
        "return_weight": 0.5,
    }


def fuse(
    direction: Any,
    return_prediction: float | None,
    risk_prediction: float | None,
    anomaly_state: str,
    policy: dict[str, Any],
) -> dict[str, Any]:
    if anomaly_state == "UNSAFE":
        return {"status": "ANOMALY_GATE_BLOCKED", "score": None}
    if direction is None or return_prediction is None or risk_prediction is None:
        return {"status": "FUSION_UNAVAILABLE", "score": None}
    p = np.asarray(direction, dtype=float)
    if (
        p.shape != (3,)
        or (p < 0).any()
        or not np.isfinite(p).all()
        or not np.isclose(p.sum(), 1)
        or not np.isfinite([return_prediction, risk_prediction]).all()
        or risk_prediction < 0
    ):
        raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
    if anomaly_state not in ("NORMAL", "SUSPICIOUS"):
        raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
    multiplier = float(
        np.clip(
            policy["risk_reference"] / max(risk_prediction, policy["risk_floor"]),
            policy["minimum_risk_multiplier"],
            1.0,
        )
    )
    score = float(
        np.clip(
            (0.5 * (p[2] - p[0]) + 0.5 * np.tanh(return_prediction / policy["return_scale"]))
            * multiplier,
            -1,
            1,
        )
    )
    return {
        "status": "PASS",
        "score": score,
        "risk_multiplier": multiplier,
        "warnings": ["SUSPICIOUS_ANOMALY"] if anomaly_state == "SUSPICIOUS" else [],
    }


def residuals(oof: Any, task: str, *, grouped: bool = True) -> dict[str, Any]:
    w = oof["sample_weight"].to_numpy()
    errors = oof["evaluated_prediction"].to_numpy() - oof[f"target_{task}"].to_numpy()
    low, high = weighted_quantile(errors, w, 0.05), weighted_quantile(errors, w, 0.95)
    groups = {}
    if grouped:
        for name in ("role", "quality_tier", "gap_profile", "symbol", "condition"):
            if name in oof.column_names:
                for value in sorted(set(oof[name].to_pylist())):
                    groups[f"{name}={value}"] = residuals(
                        oof.filter(pc.equal(oof[name], value)), task, grouped=False
                    )
    return {
        "groups": groups,
        "method": "development_oof_descriptive_v1",
        "signed_quantiles": {str(q): weighted_quantile(errors, w, q) for q in (0.05, 0.5, 0.95)},
        "absolute_quantiles": {
            str(q): weighted_quantile(np.abs(errors), w, q) for q in (0.5, 0.9, 0.95)
        },
        "median_bias": weighted_median(errors, w),
        "empirical_interval_coverage": float(
            np.average((errors >= low) & (errors <= high), weights=w)
        ),
        "formal_calibrator": False,
    }
