from __future__ import annotations

from collections import defaultdict
from typing import Any

import numpy as np
from scipy.stats import rankdata  # type: ignore[import-untyped]
from sklearn.metrics import (  # type: ignore[import-untyped]
    average_precision_score,
    confusion_matrix,
    f1_score,
)

from predict_engine.data.contracts import FrozenModel
from predict_engine.experiments.baselines import CLASSES, PROB_COLUMNS, weighted_median
from predict_engine.experiments.contracts import ExperimentConfig, ExperimentError

UNIT = ("task", "horizon_minutes", "role", "contract_id", "baseline", "fold_id", "diagnostic")


class MetricReport(FrozenModel):
    unit: dict[str, Any]
    records: tuple[dict[str, Any], ...]
    diagnostics: tuple[dict[str, Any], ...]


class ReferenceBaseline(FrozenModel):
    unit: dict[str, Any]
    baseline: str | None
    status: str
    evaluable_folds: int
    median: float | None = None
    worst: float | None = None
    dispersion: float | None = None


def evaluate_predictions(predictions: Any, config: ExperimentConfig) -> MetricReport:
    if not predictions.num_rows:
        raise ExperimentError("INSUFFICIENT_EVAL_SUPPORT")
    unit = {}
    for name in UNIT:
        unit_values = set(predictions[name].to_pylist())
        if len(unit_values) != 1:
            raise ExperimentError("METRIC_UNIT_INVALID")
        unit[name] = next(iter(unit_values))
    masks: list[tuple[str, Any]] = [("combined", np.ones(predictions.num_rows, dtype=bool))]
    for name in ("condition", "quality_tier", "gap_profile", "exchange", "market_type", "symbol"):
        if name in predictions.column_names:
            slice_values = np.asarray(predictions[name].to_pylist())
            masks.extend((f"{name}={v}", slice_values == v) for v in np.unique(slice_values))
    if "variant_kind" in predictions.column_names:
        variant_values = np.asarray(predictions["variant_kind"].to_pylist())
        natural = np.isin(variant_values, ["original", "natural_gap"])
        masks.extend((("natural", natural), ("simulated", ~natural)))
    for name in ("partial_core_window", "bounded_delay"):
        if name in predictions.column_names:
            masks.append((name, np.asarray(predictions[name].to_pylist(), dtype=bool)))
    records, diagnostics = [], []
    for label, mask in masks:
        data = predictions.filter(mask)
        n = data.num_rows
        weights = np.asarray(data["sample_weight"].to_numpy(), dtype=float)
        total = float(weights.sum())
        if np.any(~np.isfinite(weights) | (weights <= 0)):
            raise ExperimentError("METRIC_INPUT_INVALID")
        values: dict[str, float | None] = {}
        primary = "log_loss" if unit["task"] == "direction" else "mae"
        supported = n >= config.folds.minimum_slice_rows and total > 0
        if supported:

            def avg(x: Any, w: Any = weights) -> float:
                return float(np.average(x, weights=w))

            if unit["task"] == "direction":
                raw = np.column_stack([data[c].to_numpy() for c in PROB_COLUMNS])
                if np.any(~np.isfinite(raw)) or np.any(raw < 0) or not np.allclose(raw.sum(1), 1):
                    raise ExperimentError("METRIC_INPUT_INVALID")
                probabilities = np.clip(raw, 1e-15, 1 - 1e-15)
                probabilities /= probabilities.sum(1, keepdims=True)
                labels = data["target_direction"].to_pylist()
                if not set(labels).issubset(CLASSES):
                    raise ExperimentError("METRIC_INPUT_INVALID")
                y = np.asarray([CLASSES.index(v) for v in labels])
                pred = probabilities.argmax(1)
                one_hot = np.eye(3)[y]
                values["log_loss"] = avg(-np.log(probabilities[np.arange(n), y]))
                values["brier"] = avg(((probabilities - one_hot) ** 2).sum(1))
                values["macro_f1"] = float(
                    f1_score(
                        y,
                        pred,
                        labels=[0, 1, 2],
                        average="macro",
                        sample_weight=weights,
                        zero_division=0,
                    )
                )
                recalls = [avg_class(y, pred, weights, k) for k in range(3)]
                values["balanced_accuracy"] = (
                    float(np.mean([v for v in recalls if v is not None]))
                    if all(v is not None for v in recalls)
                    else None
                )
                for k, name in enumerate(CLASSES):
                    present = len(np.unique(y == k)) == 2
                    values[f"pr_auc_{name}"] = (
                        float(
                            average_precision_score(
                                y == k, probabilities[:, k], sample_weight=weights
                            )
                        )
                        if present
                        else None
                    )
                confidence = probabilities.max(1)
                ece = 0.0
                for b in range(10):
                    bucket = (confidence >= b / 10) & (
                        confidence < (b + 1) / 10 if b < 9 else confidence <= 1
                    )
                    count = int(bucket.sum())
                    mass = float(weights[bucket].sum())
                    acc = (
                        float(np.average((y == pred)[bucket], weights=weights[bucket]))
                        if count
                        else None
                    )
                    conf = (
                        float(np.average(confidence[bucket], weights=weights[bucket]))
                        if count
                        else None
                    )
                    if acc is not None and conf is not None:
                        ece += mass / total * abs(acc - conf)
                    diagnostics.append(
                        {
                            "slice": label,
                            "kind": "reliability",
                            "bucket": b,
                            "n": count,
                            "weighted_support": mass,
                            "accuracy": acc,
                            "confidence": conf,
                        }
                    )
                values["ece"] = ece
                action = np.asarray([-1, 0, 1])[pred]
                returns = np.asarray(data["target_forward_return"].to_numpy(), dtype=float)
                gross = action * returns
                values["gross_signed_return"] = avg(gross)
                values["net_signed_return"] = avg(
                    gross - float(config.costs.round_trip_cost_bps) / 10000 * (action != 0)
                )
                values["prediction_coverage"] = avg(action != 0)
                active = action != 0
                values["cost_threshold_hit_rate"] = (
                    float(
                        np.average(
                            gross[active] > float(config.costs.direction_threshold_return),
                            weights=weights[active],
                        )
                    )
                    if active.any()
                    else None
                )
                diagnostics.append(
                    {
                        "slice": label,
                        "kind": "confusion",
                        "class_order": CLASSES,
                        "weighted": confusion_matrix(
                            y, pred, labels=[0, 1, 2], sample_weight=weights
                        ).tolist(),
                        "raw": confusion_matrix(y, pred, labels=[0, 1, 2]).tolist(),
                        "support": [int((y == k).sum()) for k in range(3)],
                        "probability_quantiles": {
                            name: np.quantile(raw[:, k], [0.01, 0.5, 0.99]).tolist()
                            for k, name in enumerate(CLASSES)
                        },
                    }
                )
            else:
                target = (
                    "target_forward_return"
                    if unit["task"] == "forward_return"
                    else "target_realized_risk"
                )
                y = np.asarray(data[target].to_numpy(), dtype=float)
                p = np.asarray(data["evaluated_prediction"].to_numpy(), dtype=float)
                if not np.all(np.isfinite(y)) or not np.all(np.isfinite(p)):
                    raise ExperimentError("METRIC_INPUT_INVALID")
                errors = np.abs(y - p)
                values.update(
                    mae=avg(errors),
                    rmse=float(np.sqrt(avg(errors**2))),
                    median_absolute_error=weighted_median(errors, weights),
                    spearman=weighted_correlation(rankdata(y), rankdata(p), weights),
                )
                if unit["task"] == "realized_risk":
                    values["underprediction_rate"] = avg(p < y)
                    values["negative_clip_rate"] = avg(
                        np.asarray(data["raw_prediction"].to_numpy()) < 0
                    )
                    high = y >= weighted_quantile(y, weights, 0.9)
                    predicted_high = p >= weighted_quantile(p, weights, 0.9)
                    values["top_risk_recall"] = (
                        float(np.average(predicted_high[high], weights=weights[high]))
                        if high.any()
                        else None
                    )
                # Conditional outcomes only, never a market-regime input or trading action.
                edges = np.unique(np.quantile(p, np.linspace(0, 1, 6)))
                buckets = np.searchsorted(edges[1:-1], p, side="right")
                for bucket in np.unique(buckets):
                    selected = buckets == bucket
                    diagnostics.append(
                        {
                            "slice": label,
                            "kind": "prediction_bucket",
                            "bucket": int(bucket),
                            "n": int(selected.sum()),
                            "weighted_support": float(weights[selected].sum()),
                            "observed_mean": float(
                                np.average(y[selected], weights=weights[selected])
                            ),
                            "prediction_mean": float(
                                np.average(p[selected], weights=weights[selected])
                            ),
                        }
                    )
        else:
            values[primary] = None
        for metric, value in values.items():
            records.append(
                {
                    "slice": label,
                    "metric": metric,
                    "value": value,
                    "n": n,
                    "weighted_support": total,
                    "evaluable_folds": int(supported and value is not None),
                    "status": "PASS" if supported and value is not None else "INSUFFICIENT_SUPPORT",
                }
            )
    return MetricReport(unit=unit, records=tuple(records), diagnostics=tuple(diagnostics))


def avg_class(y: Any, p: Any, weights: Any, k: int) -> float | None:
    selected = y == k
    return (
        float(np.average(p[selected] == k, weights=weights[selected])) if selected.any() else None
    )


def weighted_correlation(y: Any, p: Any, weights: Any) -> float | None:
    a = y - np.average(y, weights=weights)
    b = p - np.average(p, weights=weights)
    denominator = np.sqrt(np.average(a * a, weights=weights) * np.average(b * b, weights=weights))
    return float(np.average(a * b, weights=weights) / denominator) if denominator > 0 else None


def weighted_quantile(values: Any, weights: Any, q: float) -> float:
    order = np.argsort(values, kind="stable")
    index = min(len(order) - 1, int(np.searchsorted(np.cumsum(weights[order]), q * weights.sum())))
    return float(values[order[index]])


def select_references(
    reports: tuple[MetricReport, ...], config: ExperimentConfig
) -> tuple[ReferenceBaseline, ...]:
    groups: dict[tuple[Any, ...], dict[str, dict[str, float]]] = defaultdict(
        lambda: defaultdict(dict)
    )
    for report in reports:
        if report.unit["diagnostic"]:
            continue
        key = tuple(report.unit[name] for name in UNIT[:4])
        baseline = report.unit["baseline"]
        values = groups[key][baseline]
        metric = "log_loss" if key[0] == "direction" else "mae"
        for record in report.records:
            if (
                record["slice"] == "combined"
                and record["metric"] == metric
                and record["status"] == "PASS"
            ):
                fold = report.unit["fold_id"]
                if fold in values:
                    raise ExperimentError("OOF_ASSIGNMENT_DUPLICATE")
                values[fold] = record["value"]
    selected = []
    for key, baselines in sorted(groups.items()):
        candidates = []
        for name, folds in baselines.items():
            fold_values = list(folds.values())
            if len(fold_values) >= config.folds.minimum_evaluable_folds:
                candidates.append(
                    (
                        float(np.median(fold_values)),
                        max(fold_values),
                        float(np.std(fold_values)),
                        name,
                        len(fold_values),
                    )
                )
        unit = dict(zip(UNIT[:4], key, strict=True))
        if candidates:
            median, worst, dispersion, name, count = min(candidates)
            selected.append(
                ReferenceBaseline(
                    unit=unit,
                    baseline=name,
                    status="REFERENCE_ONLY",
                    evaluable_folds=count,
                    median=median,
                    worst=worst,
                    dispersion=dispersion,
                )
            )
        else:
            selected.append(
                ReferenceBaseline(
                    unit=unit,
                    baseline=None,
                    status="INSUFFICIENT_FOLD_COUNT",
                    evaluable_folds=max((len(f) for f in baselines.values()), default=0),
                )
            )
    return tuple(selected)
