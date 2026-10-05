"""Read-only independent development replay; writes only a separate verification receipt."""

import argparse
import json
from datetime import timedelta
from pathlib import Path

import joblib
import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq

from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.contracts import ExperimentConfig, FoldSpec, canonical_id
from predict_engine.experiments.dataset import DevelopmentReader, verify_dataset
from predict_engine.experiments.populations import contract_pairs, select_population
from predict_engine.experiments.reporting import verify_publication, write_json

parser = argparse.ArgumentParser()
parser.add_argument("--experiment", type=Path, required=True)
parser.add_argument("--dataset", type=Path, required=True)
parser.add_argument("--receipt", type=Path, required=True)
args = parser.parse_args()
verify_publication(args.experiment)
ref = verify_dataset(args.dataset)
config = ExperimentConfig.model_validate_json((args.experiment / "config.json").read_bytes())
support = json.loads((args.experiment / "support.json").read_bytes())
metrics = json.loads((args.experiment / "metrics.json").read_bytes())
baseline_support = json.loads((args.experiment / "baseline-support.json").read_bytes())
assert baseline_support and all(r["status"] == "PASS" for r in baseline_support)
assert all(r["evaluable_folds"] >= config.folds.minimum_evaluable_folds for r in baseline_support)
anomaly = json.loads((args.experiment / "anomaly.json").read_bytes())
assert anomaly and all(r["status"] == "PASS" for r in anomaly)
for anomaly_record in anomaly:
    benchmark = anomaly_record["report"]
    assert benchmark["benchmark_version"] == "corruption_v2"
    for scenario in benchmark["scenarios"]:
        assert scenario["n"] + scenario["unsupported_rows"] == scenario["total_rows"]
        assert (scenario["detection_rate"] is None) == (scenario["n"] == 0)
selected = {}
for record in support:
    if record["status"] == "PASS" and record["baseline"] in (
        "LogisticRegression",
        "Ridge",
        "AlwaysFlat",
        "ZeroReturn",
        "TrainMedianRisk",
    ):
        key = record["task"], record["horizon_minutes"], record["role"], record["baseline"]
        selected.setdefault(key, record)
reader = DevelopmentReader(ref, config.folds.locked_oos_start)
cache = {}
results = []
for key, record in selected.items():
    fold = FoldSpec.model_validate(record["fold"])
    if fold.fold_id not in cache:
        rows = reader.scan(fold.validation_start, fold.validation_end, ref.manifest.columns)
        rows = rows.filter(
            pc.less_equal(
                rows["decision_time"],
                fold.validation_end - timedelta(minutes=fold.effective_lookahead_minutes),
            )
        )
        cache[fold.fold_id] = rows
    raw = cache[fold.fold_id]
    rows = raw.filter(pc.equal(raw["horizon_minutes"], record["horizon_minutes"]))
    pair = next(
        (p, f)
        for p, f in contract_pairs(config)
        if p.task == record["task"] and p.horizon_minutes == record["horizon_minutes"]
    )
    population = select_population(rows, assess_inputs(rows, *pair), record["role"])
    prediction = pq.read_table(args.experiment / record["oof_path"])
    for name in ("base_example_id", "feature_variant_id", "sample_weight"):
        assert population[name].equals(prediction[name]), (key, name)
    pipeline = joblib.load(args.experiment / record["pipeline_path"])
    weights = np.asarray(prediction["sample_weight"].to_numpy(), dtype=float)
    if record["task"] == "direction":
        native = pipeline.predict_proba(population)
        class_order = list(pipeline.named_steps["estimator"].classes_)
        replay = np.column_stack(
            [
                native[:, class_order.index(name)]
                if name in class_order
                else np.zeros(population.num_rows)
                for name in ("down", "flat", "up")
            ]
        )
        actual = np.column_stack(
            [prediction[c].to_numpy() for c in ("prob_down", "prob_flat", "prob_up")]
        )
        np.testing.assert_allclose(replay, actual, rtol=1e-12, atol=1e-12)
        probabilities = np.clip(actual, 1e-15, 1 - 1e-15)
        probabilities /= probabilities.sum(axis=1, keepdims=True)
        labels = np.asarray(
            [("down", "flat", "up").index(v) for v in prediction["target_direction"].to_pylist()]
        )
        independent = float(
            np.sum(-np.log(probabilities[np.arange(len(labels)), labels]) * weights) / weights.sum()
        )
        name = "log_loss"
    else:
        native = pipeline.predict(population)
        np.testing.assert_allclose(
            native, prediction["raw_prediction"].to_numpy(), rtol=1e-12, atol=1e-12
        )
        target = (
            "target_forward_return"
            if record["task"] == "forward_return"
            else "target_realized_risk"
        )
        evaluated = np.maximum(native, 0.0) if record["task"] == "realized_risk" else native
        independent = float(
            np.sum(np.abs(evaluated - prediction[target].to_numpy()) * weights) / weights.sum()
        )
        name = "mae"
    report = next(
        r
        for r in metrics["reports"]
        if r["unit"]["contract_id"] == record["contract_id"]
        and r["unit"]["baseline"] == record["baseline"]
        and r["unit"]["fold_id"] == fold.fold_id
    )
    metric = next(
        r["value"] for r in report["records"] if r["slice"] == "combined" and r["metric"] == name
    )
    assert abs(independent - metric) <= 1e-12, (key, independent, metric)
    results.append(
        {
            "task": key[0],
            "horizon_minutes": key[1],
            "role": key[2],
            "baseline": key[3],
            "fold_id": fold.fold_id,
            "rows": population.num_rows,
            "metric": name,
            "independent_value": independent,
            "reported_value": metric,
            "pipeline_replay": "PASS",
        }
    )
after = verify_dataset(args.dataset)
assert after.manifest == ref.manifest
receipt = {
    "experiment_id": json.loads((args.experiment / "experiment-manifest.json").read_bytes())[
        "experiment_id"
    ],
    "dataset_sha256": after.manifest.parquet_sha256,
    "config_id": canonical_id(config),
    "oos_state": "SEALED/NOT_EVALUATED",
    "verified_units": len(results),
    "canonical_baseline_units": len(baseline_support),
    "corruption_benchmark_version": "corruption_v2",
    "checks": results,
    "status": "PASS",
}
write_json(args.receipt, receipt)
print(json.dumps(receipt, indent=2))
