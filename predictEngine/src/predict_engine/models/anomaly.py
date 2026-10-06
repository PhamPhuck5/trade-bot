from __future__ import annotations

from typing import Any

import numpy as np

from predict_engine.experiments.anomaly import AnomalyArtifact
from predict_engine.experiments.assessment import _role_health
from predict_engine.experiments.contracts import ExperimentError, ModelInputContract
from predict_engine.models.inputs import project


def export(artifact: AnomalyArtifact) -> dict[str, Any]:
    processor = artifact.preprocessor
    return {
        "schema_version": 1,
        "source_policy": "frozen_phase04_no_retraining",
        "contract": artifact.contract.model_dump(mode="json"),
        "config": artifact.config.model_dump(mode="json"),
        "indices": processor.indices_.tolist(),
        "columns": processor.output_columns_,
        "medians": processor.medians_.tolist(),
        "means": processor.means_.tolist(),
        "preprocessor_scales": processor.scales_.tolist(),
        "centers": artifact.centers.tolist(),
        "scales": artifact.scales.tolist(),
        "warning_score": artifact.warning_score,
        "unsafe_score": artifact.unsafe_score,
        "max_samples": artifact.detector.max_samples_,
        "trees": [
            {
                "features": features.tolist(),
                "left": tree.tree_.children_left.tolist(),
                "right": tree.tree_.children_right.tolist(),
                "feature": tree.tree_.feature.tolist(),
                "threshold": tree.tree_.threshold.tolist(),
                "samples": tree.tree_.n_node_samples.tolist(),
            }
            for tree, features in zip(
                artifact.detector.estimators_, artifact.detector.estimators_features_, strict=True
            )
        ],
    }


def average_path(n: Any) -> Any:
    samples = np.asarray(n, dtype=float)
    result = np.zeros_like(samples)
    result[samples == 2] = 1.0
    mask = samples > 2
    result[mask] = (
        2 * (np.log(samples[mask] - 1) + np.euler_gamma) - 2 * (samples[mask] - 1) / samples[mask]
    )
    return result


def score_export(artifact: dict[str, Any], rows: Any) -> dict[str, Any]:
    contract = ModelInputContract.model_validate(artifact["contract"])
    hard = np.logical_not(np.asarray(_role_health(rows, contract)[0], dtype=bool))
    if "role" in rows.column_names and set(rows["role"].to_pylist()) - {contract.role}:
        raise ExperimentError("ANOMALY_INPUT_UNAVAILABLE")
    for name in rows.column_names:
        if name.startswith("sq__") and name.split("__", 1)[1] in {r.name for r in contract.rules}:
            hard |= np.isin(rows[name].to_pylist(), ("invalid", "unavailable", "contradiction"))
    x = project(rows, contract.predictor_columns)[:, artifact["indices"]]
    matrix = (np.where(np.isnan(x), artifact["medians"], x) - artifact["means"]) / artifact[
        "preprocessor_scales"
    ]
    continuous = np.asarray([not c.startswith("m__") for c in artifact["columns"]], dtype=bool)
    delta = np.abs(matrix - artifact["centers"])
    scales = np.asarray(artifact["scales"])
    z = np.divide(delta, scales, out=np.zeros_like(delta), where=scales > 0)
    z[:, ~continuous] = 0.0
    z[(scales == 0) & (delta > 0) & continuous] = artifact["config"]["robust_unsafe"] + 1
    depths = np.zeros(rows.num_rows)
    x32 = np.asarray(matrix, dtype=np.float32)
    for tree in artifact["trees"]:
        left, right, features, thresholds = (
            np.asarray(tree[name]) for name in ("left", "right", "feature", "threshold")
        )
        n = len(left)
        if (
            any(len(tree[name]) != n for name in ("right", "feature", "threshold", "samples"))
            or n == 0
        ):
            raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        node, depth = np.zeros(rows.num_rows, dtype=int), np.zeros(rows.num_rows)
        for _ in range(n):
            active = left[node] != -1
            if not active.any():
                break
            current = node[active]
            feature = features[current]
            if (feature < 0).any() or (feature >= len(tree["features"])).any():
                raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
            col = np.asarray(tree["features"])[feature]
            going_left = x32[active, col] <= thresholds[current]
            next_node = np.where(going_left, left[current], right[current])
            if (next_node <= current).any() or (next_node >= n).any():
                raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
            node[active] = next_node
            depth[active] += 1
        else:
            raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        depths += depth + average_path(np.asarray(tree["samples"])[node])
    denominator = len(artifact["trees"]) * float(average_path([artifact["max_samples"]])[0])
    score = 2 ** (-np.divide(depths, denominator, out=np.ones_like(depths), where=denominator != 0))
    maximum = z.max(1)
    unsafe = (
        hard | (score > artifact["unsafe_score"]) | (maximum > artifact["config"]["robust_unsafe"])
    )
    warning = (score > artifact["warning_score"]) | (maximum > artifact["config"]["robust_warning"])
    return {
        "anomaly_score": score,
        "maximum_robust_z": maximum,
        "anomaly_state": np.where(
            unsafe, "UNSAFE", np.where(warning, "SUSPICIOUS", "NORMAL")
        ).tolist(),
    }
