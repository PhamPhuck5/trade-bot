from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import timedelta
from hashlib import sha256
from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
from sklearn.ensemble import IsolationForest  # type: ignore[import-untyped]
from threadpoolctl import threadpool_limits  # type: ignore[import-untyped]

from predict_engine.data.contracts import FrozenModel
from predict_engine.experiments.assessment import _role_health
from predict_engine.experiments.contracts import AnomalyConfig, ExperimentError, ModelInputContract
from predict_engine.experiments.metrics import weighted_quantile
from predict_engine.experiments.preprocessing import ContractPreprocessor


@dataclass(frozen=True)
class AnomalyArtifact:
    contract: ModelInputContract
    config: AnomalyConfig
    preprocessor: ContractPreprocessor
    detector: Any
    centers: Any
    scales: Any
    warning_score: float
    unsafe_score: float
    training_rows: int
    sampled_key_digest: str
    sampled_multiplicities: tuple[int, ...]


class AnomalyReport(FrozenModel):
    clean_alert_rate: float
    clean_score_quantiles: tuple[float, ...]
    scenarios: tuple[dict[str, Any], ...]
    slices: tuple[dict[str, Any], ...]
    benchmark_version: str = "corruption_v2"
    interpretation: str = "Evaluation-only injected corruption, not real-market precision/recall"


def anomaly_view(rows: Any, assessment: Any, role: str) -> Any:
    if (
        rows.num_rows != assessment.num_rows
        or rows["feature_variant_id"] != assessment["feature_variant_id"]
    ):
        raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION")
    selected = rows.filter(pc.equal(assessment["role"], role))
    keys = list(
        zip(
            list(
                zip(
                    selected["exchange"].to_pylist(),
                    selected["market_type"].to_pylist(),
                    selected["symbol"].to_pylist(),
                    strict=True,
                )
            ),
            selected["decision_time"].to_pylist(),
            selected["feature_variant_id"].to_pylist(),
            strict=True,
        )
    )
    first: dict[Any, int] = {}
    representatives = []
    for i, key in enumerate(keys):
        first.setdefault(key, i)
        representatives.append(first[key])
    if selected.num_rows:
        canonical = selected.take(pa.array(representatives))
        for name in selected.column_names:
            if not name.startswith(("f__", "m__", "a__", "c__", "fc__", "sq__")) and name not in (
                "anchor_time",
                "variant_kind",
            ):
                continue
            # Arrow equality preserves null and exact scalar semantics, unlike nan comparisons.
            if not selected[name].equals(canonical[name]):
                raise ExperimentError("ANOMALY_VIEW_HORIZON_MISMATCH")
    unique = selected.take(pa.array(list(first.values()), type=pa.int64()))
    counts = Counter((key[0], key[1]) for key in first)
    weights = [1.0 / counts[(key[0], key[1])] if role == "FALLBACK" else 1.0 for key in first]
    if "sample_weight" in unique.column_names:
        unique = unique.drop(["sample_weight"])
    if "role" in unique.column_names:
        unique = unique.drop(["role"])
    return unique.append_column(
        "sample_weight", pa.array(weights, type=pa.float64())
    ).append_column("role", pa.array([role] * len(weights), type=pa.string()))


def fit_anomaly(train: Any, contract: ModelInputContract, config: AnomalyConfig) -> AnomalyArtifact:
    if not train.num_rows:
        raise ExperimentError("INSUFFICIENT_TRAIN_SUPPORT")
    if "role" in train.column_names and set(train["role"].to_pylist()) != {contract.role}:
        raise ExperimentError("ANOMALY_INPUT_UNAVAILABLE")
    if not _role_health(train, contract)[0].all():
        raise ExperimentError("ANOMALY_BENCHMARK_INVALID")
    preprocessor = ContractPreprocessor(contract).fit(train)
    matrix = preprocessor.transform(train)
    weights = np.asarray(train["sample_weight"].to_numpy(), dtype=float)
    if np.any(~np.isfinite(weights) | (weights <= 0)):
        raise ExperimentError("ANOMALY_BENCHMARK_INVALID")
    indices = np.random.default_rng(config.seed).choice(
        train.num_rows, size=train.num_rows, replace=True, p=weights / weights.sum()
    )
    detector = IsolationForest(
        n_estimators=200,
        max_samples=min(4096, train.num_rows),
        max_features=1.0,
        bootstrap=False,
        contamination="auto",
        random_state=config.seed,
        n_jobs=1,
    )
    with threadpool_limits(limits=1):
        detector.fit(matrix[indices])
        scores = -detector.score_samples(matrix)
    centers = np.asarray(
        [weighted_quantile(matrix[:, i], weights, 0.5) for i in range(matrix.shape[1])]
    )
    scales = np.asarray(
        [
            1.4826 * weighted_quantile(np.abs(matrix[:, i] - centers[i]), weights, 0.5)
            for i in range(matrix.shape[1])
        ]
    )
    identities = train["feature_variant_id"].to_pylist()
    digest = sha256("\n".join(str(identities[i]) for i in indices).encode()).hexdigest()
    return AnomalyArtifact(
        contract,
        config,
        preprocessor,
        detector,
        centers,
        scales,
        weighted_quantile(scores, weights, config.warning_quantile),
        weighted_quantile(scores, weights, config.unsafe_quantile),
        train.num_rows,
        digest,
        tuple(int(v) for v in np.bincount(indices, minlength=train.num_rows)),
    )


def score_anomaly(artifact: AnomalyArtifact, validation: Any) -> Any:
    if "role" in validation.column_names and set(validation["role"].to_pylist()) - {
        artifact.contract.role
    }:
        raise ExperimentError("ANOMALY_INPUT_UNAVAILABLE")
    n = validation.num_rows
    if not n:
        raise ExperimentError("INSUFFICIENT_EVAL_SUPPORT")
    hard = np.zeros(n, bool)
    reasons: list[list[str]] = [[] for _ in range(n)]
    # A structural contradiction on one row does not turn unrelated rows unsafe.
    try:
        health = _role_health(validation, artifact.contract)[0]
        hard |= ~health
    except ExperimentError:
        for i in range(n):
            try:
                hard[i] = not bool(_role_health(validation.slice(i, 1), artifact.contract)[0][0])
            except ExperimentError:
                hard[i] = True
    for name in validation.column_names:
        if name.startswith("sq__") and name.split("__", 1)[1] in {
            r.name for r in artifact.contract.rules
        }:
            invalid = np.asarray(
                [
                    v in ("invalid", "unavailable", "contradiction")
                    for v in validation[name].to_pylist()
                ]
            )
            hard |= invalid
    if all(c in validation.column_names for c in ("open", "high", "low", "close", "volume")):
        o, h, low, close, volume = (
            np.asarray(validation[c].to_numpy(), dtype=float)
            for c in ("open", "high", "low", "close", "volume")
        )
        hard |= (
            (low <= 0)
            | (volume < 0)
            | (h < np.maximum(o, close))
            | (low > np.minimum(o, close))
            | (low > h)
        )
    # Sanitization only provides a detector matrix for hard-invalid evaluation copies;
    # it never changes source features or bypasses the hard-rule result.
    safe = validation
    for name in artifact.contract.predictor_columns:
        numeric = np.asarray(validation[name].to_numpy(zero_copy_only=False), dtype=float)
        safe = safe.set_column(
            safe.schema.get_field_index(name),
            name,
            pa.array(np.where(np.isfinite(numeric), numeric, np.nan)),
        )
    matrix = artifact.preprocessor.transform(safe)
    continuous = np.asarray(
        [not c.startswith("m__") for c in artifact.preprocessor.output_columns_], dtype=bool
    )
    delta = np.abs(matrix - artifact.centers)
    z = np.divide(delta, artifact.scales, out=np.zeros_like(delta), where=artifact.scales > 0)
    z[:, ~continuous] = 0.0
    # Zero training MAD: identical values => 0; changed values => deterministic unsafe sentinel.
    z[(artifact.scales == 0) & (delta > 0) & continuous] = artifact.config.robust_unsafe + 1
    with threadpool_limits(limits=1):
        scores = -artifact.detector.score_samples(matrix)
    maximum = z.max(1)
    unsafe = hard | (scores > artifact.unsafe_score) | (maximum > artifact.config.robust_unsafe)
    warning = (scores > artifact.warning_score) | (maximum > artifact.config.robust_warning)
    states = np.where(unsafe, "UNSAFE", np.where(warning, "SUSPICIOUS", "NORMAL"))
    top = z.argmax(1)
    for i in range(n):
        if hard[i]:
            reasons[i].append("HARD_DATA_CONTRACT_VIOLATION")
        if maximum[i] > artifact.config.robust_warning:
            reasons[i].append("ROBUST_FEATURE_EXTREME")
        if scores[i] > artifact.warning_score:
            reasons[i].append("ISOLATION_SCORE_EXTREME")
    result = validation.select(
        [
            name
            for name in (
                "exchange",
                "market_type",
                "symbol",
                "decision_time",
                "feature_variant_id",
                "quality_tier",
                "gap_profile",
                "role",
                "sample_weight",
            )
            if name in validation.column_names
        ]
    )
    for name, values in {
        "anomaly_score": scores,
        "maximum_robust_z": maximum,
        "warning_columns": (z > artifact.config.robust_warning).sum(1),
        "unsafe_columns": (z > artifact.config.robust_unsafe).sum(1),
        "top_feature": [artifact.preprocessor.output_columns_[i] for i in top],
        "anomaly_state": states.tolist(),
        "reasons": reasons,
    }.items():
        result = result.append_column(name, pa.array(values))
    return result


def inject_corruption(artifact: AnomalyArtifact, rows: Any, scenario: str) -> tuple[Any, Any]:
    """Version-2 evaluation-only mutations; mask identifies actually changed examples.

    Bad-tick uses a scale/offset jump in the range proxy (or first declared feature).
    Single-family uses an additive extreme; multi-family requires two finite families.
    Coverage loss remains in [0, 1]; malformed coverage is a separate hard-rule test.
    """
    copy = rows
    rules = artifact.contract.rules
    first = rules[0].name
    affected = np.zeros(rows.num_rows, bool)
    if scenario == "stale_anchor_age":
        values = rows["anchor_time"].to_pylist()
        affected = np.asarray([v is not None for v in values])
        shifted_anchors = [
            v - timedelta(seconds=artifact.contract.maximum_anchor_age_seconds + 1)
            if v is not None
            else None
            for v in values
        ]
        copy = copy.set_column(
            copy.schema.get_field_index("anchor_time"),
            "anchor_time",
            pa.array(shifted_anchors, type=rows["anchor_time"].type),
        )
    elif scenario == "coverage_collapse":
        rule = max(rules, key=lambda r: r.minimum_coverage)
        name = f"c__{rule.name}"
        values = np.asarray(rows[name].to_numpy(zero_copy_only=False), dtype=float)
        reduced = rule.minimum_coverage / 2
        affected = np.isfinite(values) & (values > reduced) & (rule.minimum_coverage > 0)
        copy = copy.set_column(
            copy.schema.get_field_index(name), name, pa.array(np.where(affected, reduced, values))
        )
    elif scenario in ("bad_tick_scale_jump", "single_family_extreme", "multi_family_extreme"):
        chosen = "range_1m" if any(r.name == "range_1m" for r in rules) else first
        names = (
            [r.name for r in rules]
            if scenario == "multi_family_extreme"
            else [chosen if scenario == "bad_tick_scale_jump" else first]
        )
        numbers = {
            name: np.asarray(rows[f"f__{name}"].to_numpy(zero_copy_only=False), dtype=float)
            for name in names
        }
        if scenario == "multi_family_extreme":
            families: dict[str, Any] = {}
            for name, values in numbers.items():
                family = name.split("_", 1)[0]
                families[family] = families.get(
                    family, np.zeros(rows.num_rows, bool)
                ) | np.isfinite(values)
            affected = np.sum(list(families.values()), axis=0) >= 2
        else:
            affected = np.isfinite(numbers[names[0]])
        for name, values in numbers.items():
            applicable = affected & np.isfinite(values)
            changed = values * 1e6 + 1e6 if scenario == "bad_tick_scale_jump" else values + 1e3
            column = f"f__{name}"
            copy = copy.set_column(
                copy.schema.get_field_index(column),
                column,
                pa.array(np.where(applicable, changed, values)),
            )
    else:
        raise ExperimentError("ANOMALY_BENCHMARK_INVALID")
    return copy, affected


def benchmark_corruptions(artifact: AnomalyArtifact, validation: Any) -> AnomalyReport:
    clean = score_anomaly(artifact, validation)
    weights = np.asarray(validation["sample_weight"].to_numpy(), dtype=float)
    alerts = np.asarray(clean["anomaly_state"].to_pylist()) != "NORMAL"
    scenarios = []
    for scenario in (
        "bad_tick_scale_jump",
        "stale_anchor_age",
        "coverage_collapse",
        "single_family_extreme",
        "multi_family_extreme",
    ):
        copy, affected = inject_corruption(artifact, validation, scenario)
        n = int(affected.sum())
        detection_rate = None
        if n:
            scored = score_anomaly(artifact, copy.filter(pa.array(affected)))
            detected = np.asarray(scored["anomaly_state"].to_pylist()) != "NORMAL"
            detection_rate = float(np.average(detected, weights=weights[affected]))
        scenarios.append(
            {
                "scenario_id": scenario,
                "benchmark_version": "corruption_v2",
                "n": n,
                "total_rows": validation.num_rows,
                "unsupported_rows": validation.num_rows - n,
                "weighted_support": float(weights[affected].sum()),
                "detection_rate": detection_rate,
                "status": "PASS" if n else "INSUFFICIENT_INJECTION_SUPPORT",
            }
        )
    slices = []
    for name in ("role", "quality_tier", "gap_profile", "exchange", "market_type", "symbol"):
        if name in validation.column_names:
            values = np.asarray(validation[name].to_pylist())
            for value in np.unique(values):
                selected = values == value
                slices.append(
                    {
                        "slice": f"{name}={value}",
                        "n": int(selected.sum()),
                        "weighted_support": float(weights[selected].sum()),
                        "alert_rate": float(
                            np.average(alerts[selected], weights=weights[selected])
                        ),
                    }
                )
    scores = np.asarray(clean["anomaly_score"].to_numpy())
    return AnomalyReport(
        clean_alert_rate=float(np.average(alerts, weights=weights)),
        clean_score_quantiles=tuple(
            weighted_quantile(scores, weights, q) for q in (0.01, 0.5, 0.99, 0.999)
        ),
        scenarios=tuple(scenarios),
        slices=tuple(slices),
    )
