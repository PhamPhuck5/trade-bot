import json
from datetime import timedelta
from pathlib import Path

import joblib
import pyarrow as pa
import pyarrow.parquet as pq

from predict_engine.experiments.anomaly import fit_anomaly
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.baselines import BaselineConfig, fit_predict_baseline
from predict_engine.experiments.contracts import ExperimentConfig, ModelInputContract, canonical_id
from predict_engine.experiments.dataset import DevelopmentReader, verify_dataset
from predict_engine.experiments.folds import FoldManifest, plan_folds, read_fold
from predict_engine.experiments.metrics import evaluate_predictions, select_references
from predict_engine.experiments.oos import seal_oos
from predict_engine.experiments.populations import (
    contract_pairs,
    freeze_review,
    review_inputs,
    select_population,
)
from predict_engine.experiments.reporting import artifact_checksums, write_json
from tests.experiments.support import START, row_at, write_dataset


def accepted_package(tmp_path):
    """Small accepted external handoff fixture; all fitted baseline predictions are real."""
    config_data = json.loads(
        (Path(__file__).parents[2] / "config/phase04_2026_short_history_v1.json").read_bytes()
    )
    config_data["dataset_id"] = "test-dataset"
    config_data["contracts"] = [c for c in config_data["contracts"] if c["horizon_minutes"] == 5]
    for c in config_data["contracts"]:
        c["implementation_revision"] = "producer-revision"
    primaries = {
        (c["task"], c["horizon_minutes"]): canonical_id(ModelInputContract.model_validate(c))
        for c in config_data["contracts"]
        if c["role"] == "PRIMARY"
    }
    for c in config_data["contracts"]:
        if c["role"] == "FALLBACK":
            c["paired_primary_id"] = primaries[c["task"], c["horizon_minutes"]]
    values = []
    for d in range(248):
        for i in range(3):
            time = START + timedelta(days=d, minutes=i)
            for role in ("PRIMARY", "FALLBACK"):
                row = row_at(
                    time,
                    feature_variant_id=f"{d}-{i}-{role}",
                    target_direction=("down", "flat", "up")[i],
                    target_forward_return=(i - 1) * 0.002,
                    target_realized_risk=(i + 1) * 0.001,
                )
                for name in list(row):
                    if name.startswith("f__"):
                        row[name] = 0.02 + i * 0.01 + (d % 5) * 0.001
                if role == "FALLBACK":
                    row["c__range_1m"] = 0.8
                    row["anchor_time"] = time - timedelta(seconds=180)
                values.append(row)
    dataset = write_dataset(tmp_path / "dataset", values)
    end = max(r["decision_time"] for r in values) + timedelta(minutes=1)
    config_data["folds"].update(
        locked_oos_start=(end - timedelta(days=30)).isoformat(),
        locked_oos_end=end.isoformat(),
        minimum_train_rows=10,
        minimum_eval_rows=10,
        minimum_slice_rows=3,
        minimum_condition_train_rows=10,
        minimum_condition_eval_rows=3,
    )
    config = ExperimentConfig.model_validate(config_data)
    ref = verify_dataset(dataset)
    reader = DevelopmentReader(ref, config.folds.locked_oos_start)
    folds = plan_folds(ref, config.folds)
    package = tmp_path / "baselines"
    package.mkdir()
    write_json(package / "config.json", config)
    write_json(
        package / "fold-manifest.json",
        FoldManifest(dataset_id=config.dataset_id, config_id=canonical_id(config), folds=folds),
    )
    review = review_inputs(reader, config)
    freeze_review(review, config, package / "frozen-review.json")
    seal_oos(
        ref, config.folds.locked_oos_start, config.folds.locked_oos_end, package / "oos-seal.json"
    )
    table = pa.Table.from_pylist(values)
    reports, support, anomaly = [], [], []
    columns = tuple(table.column_names)
    for primary, fallback in contract_pairs(config):
        for fold in folds:
            data = read_fold(reader, fold, columns)
            for c in (primary, fallback):
                train = select_population(
                    data.train, assess_inputs(data.train, primary, fallback), c.role
                )
                valid = select_population(
                    data.validation, assess_inputs(data.validation, primary, fallback), c.role
                )
                name = "LogisticRegression" if c.task == "direction" else "Ridge"
                result = fit_predict_baseline(
                    train, valid, c, BaselineConfig(task=c.task, name=name)
                )
                prediction = result.predictions
                unit = f"{c.task}-{c.role}-{fold.fold_id}"
                folder = package / "units" / unit
                folder.mkdir(parents=True)
                for key, value in {
                    "task": c.task,
                    "role": c.role,
                    "contract_id": canonical_id(c),
                    "baseline": name,
                    "fold_id": fold.fold_id,
                    "diagnostic": False,
                }.items():
                    prediction = prediction.append_column(
                        key, pa.array([value] * prediction.num_rows)
                    )
                pq.write_table(prediction, folder / "oof.parquet")
                reports.append(evaluate_predictions(prediction, config))
                support.append(
                    {
                        "task": c.task,
                        "horizon_minutes": 5,
                        "role": c.role,
                        "contract_id": canonical_id(c),
                        "baseline": name,
                        "fold_id": fold.fold_id,
                        "status": "PASS",
                        "oof_path": f"units/{unit}/oof.parquet",
                    }
                )
                if c.task == "direction" and fold == folds[-1]:
                    fitted = fit_anomaly(train, c, config.anomaly)
                    joblib.dump(fitted, folder / "detector.joblib")
                    anomaly.append(
                        {
                            "role": c.role,
                            "fold_id": fold.fold_id,
                            "status": "PASS",
                            "artifact_path": f"units/{unit}/detector.joblib",
                        }
                    )
    write_json(
        package / "metrics.json",
        {
            "references": [
                r.model_dump(mode="json") for r in select_references(tuple(reports), config)
            ],
            "reports": [r.model_dump(mode="json") for r in reports],
        },
    )
    write_json(package / "support.json", support)
    write_json(package / "anomaly.json", anomaly)
    write_json(
        package / "experiment-manifest.json",
        {
            "status": "PHASE04_ACCEPTANCE_PASS",
            "experiment_id": "accepted-external-fixture",
            "dataset_id": config.dataset_id,
            "parquet_sha256": ref.manifest.parquet_sha256,
            "lineage": {"canonical_code": True, "revision": "accepted-external-fixture"},
        },
    )
    write_json(package / "checksums.json", artifact_checksums(package))
    return dataset, package
