from __future__ import annotations

from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
from scipy.optimize import minimize_scalar  # type: ignore[import-untyped]
from scipy.special import logsumexp, softmax  # type: ignore[import-untyped]

from predict_engine.experiments.baselines import CLASSES, PROB_COLUMNS
from predict_engine.experiments.contracts import ExperimentError

LOGITS = tuple(f"logit_{name}" for name in CLASSES)


def probabilities(logits: Any, temperature: float) -> Any:
    values = np.asarray(logits, dtype=float)
    if (
        values.ndim != 2
        or values.shape[1] != 3
        or not np.isfinite(values).all()
        or not 0.05 <= temperature <= 20
    ):
        raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
    return softmax(values / temperature, axis=1)


def fit_temperature(logits: Any, labels: Any, weights: Any) -> float:
    z, y, w = np.asarray(logits), np.asarray(labels, dtype=int), np.asarray(weights)
    probabilities(z, 1.0)
    if set(y) != {0, 1, 2} or not np.isfinite(w).all() or (w <= 0).any():
        raise ExperimentError("INSUFFICIENT_TRAIN_SUPPORT")

    def loss(log_t: float) -> float:
        scaled = z / np.exp(log_t)
        return float(
            np.average(logsumexp(scaled, axis=1) - scaled[np.arange(len(y)), y], weights=w)
        )

    result = minimize_scalar(loss, bounds=(np.log(0.05), np.log(20.0)), method="bounded")
    if not result.success:
        raise ExperimentError("TRIAL_FAILED")
    return float(np.exp(result.x))


def scores(probs: Any, labels: Any, weights: Any) -> dict[str, float]:
    p, y, w = np.asarray(probs), np.asarray(labels, dtype=int), np.asarray(weights)
    loss = float(np.average(-np.log(np.clip(p[np.arange(len(y)), y], 1e-15, 1)), weights=w))
    brier = float(np.average(((p - np.eye(3)[y]) ** 2).sum(1), weights=w))
    confidence, correct = p.max(1), p.argmax(1) == y
    ece = 0.0
    for index in range(10):
        mask = (confidence >= index / 10) & (
            confidence < (index + 1) / 10 if index < 9 else confidence <= 1
        )
        if mask.any():
            ece += float(
                w[mask].sum()
                / w.sum()
                * abs(
                    np.average(correct[mask], weights=w[mask])
                    - np.average(confidence[mask], weights=w[mask])
                )
            )
    return {"log_loss": loss, "brier": brier, "ece": ece}


def cross_calibrate(
    oof: Any,
    fold_ids: tuple[str, ...],
    *,
    min_rows: int = 1000,
    minimum_prior_folds: int = 2,
    minimum_evaluable_folds: int = 5,
    ece_tolerance: float = 0.0,
    fold_starts: dict[str, Any] | None = None,
    required_conditions: tuple[str, ...] = (),
    minimum_slice_weight: float = 500,
) -> dict[str, Any]:
    folds: list[dict[str, Any]] = []
    previous: list[Any] = []
    raw_values: list[Any] = []
    calibrated: list[Any] = []
    labels: list[Any] = []
    weights: list[Any] = []
    evaluated_tables: list[Any] = []
    for fold_id in fold_ids:
        current = oof.filter(pc.equal(oof["fold_id"], fold_id))
        if not current.num_rows:
            folds.append({"fold_id": fold_id, "status": "INSUFFICIENT_EVAL_SUPPORT"})
            continue
        prior = pa.concat_tables(previous) if previous else current.slice(0, 0)
        if fold_starts is not None and prior.num_rows:
            prior = prior.filter(pc.less(prior["label_end_time"], fold_starts[fold_id]))
        support = float(pc.sum(prior["sample_weight"]).as_py() or 0)
        if (
            len(previous) < minimum_prior_folds
            or support < min_rows
            or set(prior["target_direction"].to_pylist()) != set(CLASSES)
        ):
            folds.append(
                {"fold_id": fold_id, "status": "CALIBRATION_WARMUP", "prior_weight": support}
            )
        else:
            z = np.column_stack([prior[c].to_numpy() for c in LOGITS])
            y = np.asarray([CLASSES.index(v) for v in prior["target_direction"].to_pylist()])
            t = fit_temperature(z, y, prior["sample_weight"].to_numpy())
            logits = np.column_stack([current[c].to_numpy() for c in LOGITS])
            evaluated_tables.append(current)
            raw_values.append(probabilities(logits, 1.0))
            calibrated.append(probabilities(logits, t))
            labels.append(
                np.asarray([CLASSES.index(v) for v in current["target_direction"].to_pylist()])
            )
            weights.append(current["sample_weight"].to_numpy())
            folds.append(
                {"fold_id": fold_id, "status": "PASS", "temperature": t, "prior_weight": support}
            )
        previous.append(current)
    accepted, raw_metrics, calibrated_metrics = False, {}, {}
    if len(calibrated) >= minimum_evaluable_folds:
        y, w = np.concatenate(labels), np.concatenate(weights)
        raw_metrics = scores(np.concatenate(raw_values), y, w)
        calibrated_metrics = scores(np.concatenate(calibrated), y, w)
        accepted = (
            calibrated_metrics["log_loss"] <= raw_metrics["log_loss"]
            and calibrated_metrics["brier"] <= raw_metrics["brier"]
            and calibrated_metrics["ece"] <= raw_metrics["ece"] + ece_tolerance
        )
    slice_evidence = {}
    if evaluated_tables:
        evaluated = pa.concat_tables(evaluated_tables)
        raw_p, calibrated_p = np.concatenate(raw_values), np.concatenate(calibrated)
        y, w = np.concatenate(labels), np.concatenate(weights)
        masks = {}
        for name in required_conditions:
            masks[name] = np.asarray(evaluated[name].to_pylist(), dtype=bool)
        for column in ("quality_tier", "gap_profile", "exchange", "market_type", "symbol"):
            if column in evaluated.column_names:
                values = np.asarray(evaluated[column].to_pylist())
                for value in sorted(set(values)):
                    masks[f"{column}={value}"] = values == value
        for name, mask in masks.items():
            mass = float(w[mask].sum())
            folds_with_support = len(set(evaluated.filter(mask)["fold_id"].to_pylist()))
            adequate = (
                mass >= minimum_slice_weight and folds_with_support >= minimum_evaluable_folds
            )
            raw_slice = scores(raw_p[mask], y[mask], w[mask]) if mask.any() else {}
            calibrated_slice = scores(calibrated_p[mask], y[mask], w[mask]) if mask.any() else {}
            passes = adequate and all(
                calibrated_slice[metric]
                <= raw_slice[metric] + (ece_tolerance if metric == "ece" else 0)
                for metric in ("log_loss", "brier", "ece")
            )
            slice_evidence[name] = {
                "status": "PASS"
                if passes
                else "CALIBRATION_GATE_FAILED"
                if adequate
                else "INSUFFICIENT_EVAL_SUPPORT",
                "weighted_support": mass,
                "evaluable_folds": folds_with_support,
                "raw": raw_slice,
                "calibrated": calibrated_slice,
            }
            if name in required_conditions and not passes:
                accepted = False
    temperature = 1.0
    if accepted:
        temperature = fit_temperature(
            np.column_stack([oof[c].to_numpy() for c in LOGITS]),
            [CLASSES.index(v) for v in oof["target_direction"].to_pylist()],
            oof["sample_weight"].to_numpy(),
        )
    return {
        "method": "temperature_v1",
        "status": "CALIBRATED" if accepted else "UNCALIBRATED",
        "temperature": temperature,
        "folds": folds,
        "slices": slice_evidence,
        "probability_diagnostics": {
            "raw": probability_diagnostics(
                np.concatenate(raw_values), np.concatenate(labels), np.concatenate(weights)
            ),
            "cross_calibrated": probability_diagnostics(
                np.concatenate(calibrated), np.concatenate(labels), np.concatenate(weights)
            ),
        }
        if calibrated
        else {},
        "evaluable_folds": len(calibrated),
        "raw_metrics": raw_metrics,
        "calibrated_metrics": calibrated_metrics,
        "sizing_confidence_eligible": accepted,
    }


def apply(table: Any, artifact: dict[str, Any]) -> Any:
    p = probabilities(
        np.column_stack([table[c].to_numpy() for c in LOGITS]), artifact["temperature"]
    )
    for index, column in enumerate(PROB_COLUMNS):
        table = table.set_column(
            table.schema.get_field_index(column), column, pa.array(p[:, index])
        )
    return table


def probability_diagnostics(p: Any, y: Any, w: Any) -> dict[str, Any]:
    confidence, correct = p.max(1), p.argmax(1) == y
    buckets = []
    for index in range(10):
        mask = (confidence >= index / 10) & (
            confidence < (index + 1) / 10 if index < 9 else confidence <= 1
        )
        if mask.any():
            buckets.append(
                {
                    "lower": index / 10,
                    "upper": (index + 1) / 10,
                    "weighted_support": float(w[mask].sum()),
                    "confidence": float(np.average(confidence[mask], weights=w[mask])),
                    "accuracy": float(np.average(correct[mask], weights=w[mask])),
                }
            )
    return {
        "reliability_buckets": buckets,
        "probability_distribution": {
            name: {
                "weighted_mean": float(np.average(p[:, i], weights=w)),
                "quantiles": np.quantile(p[:, i], [0, 0.1, 0.5, 0.9, 1]).tolist(),
            }
            for i, name in enumerate(CLASSES)
        },
    }
