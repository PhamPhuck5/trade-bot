from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
import xgboost as xgb

from predict_engine.datasets.artifacts import _sha256
from predict_engine.experiments.baselines import CLASSES, PROB_COLUMNS
from predict_engine.experiments.contracts import ExperimentError, ModelInputContract
from predict_engine.experiments.reporting import write_json
from predict_engine.models import adapters
from predict_engine.models.inputs import inner_split


def primary_loss(predictions: Any, task: str) -> float:
    weights = predictions["sample_weight"].to_numpy()
    if task == "direction":
        y = np.asarray([CLASSES.index(v) for v in predictions["target_direction"].to_pylist()])
        p = np.column_stack([predictions[c].to_numpy() for c in PROB_COLUMNS])
        values = -np.log(np.clip(p[np.arange(len(y)), y], 1e-15, 1.0))
    else:
        values = np.abs(
            predictions["evaluated_prediction"].to_numpy()
            - predictions[f"target_{task}"].to_numpy()
        )
    return float(np.average(values, weights=weights))


def execute(request: dict[str, Any], output: Path) -> dict[str, Any]:
    from datetime import datetime

    contract = ModelInputContract.model_validate(request["contract"])
    results: list[dict[str, Any]] = []
    for item in request["folds"]:
        for population in ("train", "validation"):
            if (
                item.get(population)
                and _sha256(Path(item[population])) != item[f"{population}_sha256"]
            ):
                raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        train = pq.ParquetFile(item["train"]).read(use_threads=False)
        validation = (
            pq.ParquetFile(item["validation"]).read(use_threads=False)
            if item.get("validation")
            else None
        )
        if train.num_rows < request["minimum_train_rows"] or (
            validation is not None and validation.num_rows < request["minimum_eval_rows"]
        ):
            return {"status": "INSUFFICIENT_TRAIN_SUPPORT", "folds": results}
        if item.get("final"):
            best = request["rounds"]
        else:
            inner_fit, inner_eval = inner_split(
                train,
                datetime.fromisoformat(item["train_end"]),
                request["inner_tail_days"],
                item["lookahead"],
            )
            if not inner_fit.num_rows or not inner_eval.num_rows:
                return {"status": "INSUFFICIENT_TRAIN_SUPPORT", "folds": results}
            early = adapters.fit(
                inner_fit,
                contract,
                request["family"],
                request["params"],
                rounds=request["rounds"],
                seed=request["seed"],
                inner_eval=inner_eval,
                patience=request["patience"],
            )
            best = early.best_iteration
            del early
        model = adapters.fit(
            train, contract, request["family"], request["params"], rounds=best, seed=request["seed"]
        )
        record = {
            "fold_id": item["fold_id"],
            "best_iteration": best,
            "training_seconds": model.training_seconds,
            "train_rows": train.num_rows,
            "validation_rows": validation.num_rows if validation is not None else 0,
            "status": "PASS",
            "support": item.get("support"),
        }
        destination = output / item["fold_id"]
        if request["retain"]:
            adapters.save_native(model, destination)
        if validation is not None:
            prediction = adapters.predict(model, validation)
            record["loss"] = primary_loss(prediction, contract.task)
            if request["retain"]:
                for name, value in {
                    "task": contract.task,
                    "role": contract.role,
                    "contract_id": request["contract_id"],
                    "baseline": request["family"],
                    "fold_id": item["fold_id"],
                    "diagnostic": False,
                }.items():
                    prediction = prediction.append_column(
                        name, pa.array([value] * prediction.num_rows)
                    )
                pq.write_table(prediction, destination / "oof.parquet", compression="zstd")
                sample = validation.slice(0, request["explanation_rows"])
                reloaded = adapters.predict(adapters.load_native(destination), sample)
                original = adapters.predict(model, sample)
                names = PROB_COLUMNS if contract.task == "direction" else ("evaluated_prediction",)
                maximum_error = 0.0
                for name in names:
                    first, second = original[name].to_numpy(), reloaded[name].to_numpy()
                    np.testing.assert_allclose(
                        first, second, atol=request["atol"], rtol=request["rtol"]
                    )
                    maximum_error = max(maximum_error, float(np.max(np.abs(first - second))))
                record["native_replay_max_error"] = maximum_error
                permutation = {}
                base_loss = primary_loss(original, contract.task)
                rng = np.random.default_rng(request["seed"])
                for name in contract.predictor_columns:
                    values = sample[name].to_numpy(zero_copy_only=False)
                    shuffled = sample.set_column(
                        sample.schema.get_field_index(name),
                        name,
                        pa.array(values[rng.permutation(len(values))], type=sample[name].type),
                    )
                    permutation[name] = (
                        primary_loss(adapters.predict(model, shuffled), contract.task) - base_loss
                    )
                np.save(
                    destination / "contributions.npy",
                    adapters.contributions(model, sample),
                    allow_pickle=False,
                )
                write_json(
                    destination / "explanations.json",
                    {
                        "ordered_columns": contract.predictor_columns,
                        "importance": adapters.importance(model),
                        "permutation_validation": permutation,
                        "sample_rows": sample.num_rows,
                        "seed": request["seed"],
                    },
                )
        results.append(record)
        del model, train, validation
    return {"status": "PASS", "folds": results}


def main() -> None:
    request_path, output = Path(sys.argv[1]), Path(sys.argv[2])
    try:
        result = execute(json.loads(request_path.read_bytes()), output)
    except ExperimentError as error:
        if error.code not in ("INSUFFICIENT_TRAIN_SUPPORT", "TRIAL_FAILED"):
            write_json(
                output / "result.json", {"status": "FATAL_CONTRACT_VIOLATION", "reason": error.code}
            )
            raise SystemExit(2) from error
        result = {"status": error.code, "folds": []}
    except (lgb.basic.LightGBMError, xgb.core.XGBoostError) as error:
        result = {"status": "TRIAL_FAILED", "reason": str(error), "folds": []}
    write_json(output / "result.json", result)


if __name__ == "__main__":
    main()
