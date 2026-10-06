from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import xgboost as xgb
from scipy.special import softmax  # type: ignore[import-untyped]
from threadpoolctl import threadpool_limits  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import _sha256
from predict_engine.experiments.baselines import CLASSES, PREDICTION_METADATA, PROB_COLUMNS
from predict_engine.experiments.contracts import ExperimentError, ModelInputContract
from predict_engine.experiments.reporting import write_json
from predict_engine.models.inputs import project


@dataclass(frozen=True)
class NativeModel:
    family: str
    contract: ModelInputContract
    booster: Any
    best_iteration: int
    params: dict[str, Any]
    seed: int
    training_seconds: float


def target(rows: Any, task: str) -> Any:
    if task == "direction":
        labels = rows["target_direction"].to_pylist()
        if set(labels) != set(CLASSES):
            raise ExperimentError("INSUFFICIENT_TRAIN_SUPPORT")
        return np.asarray([CLASSES.index(y) for y in labels])
    y = np.asarray(rows[f"target_{task}"].to_numpy(), dtype=float)
    if not np.isfinite(y).all() or (task == "realized_risk" and (y < 0).any()):
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    return np.log1p(y) if task == "realized_risk" else y


def fit(
    rows: Any,
    contract: ModelInputContract,
    family: str,
    params: dict[str, Any],
    *,
    rounds: int,
    seed: int,
    inner_eval: Any = None,
    patience: int = 30,
) -> NativeModel:
    if family not in ("lightgbm", "xgboost") or rounds < 1:
        raise ExperimentError("MODEL_INPUT_CONTRACT_INVALID")
    x, y = project(rows, contract.predictor_columns), target(rows, contract.task)
    weights = np.asarray(rows["sample_weight"].to_numpy(), dtype=float)
    if not np.isfinite(weights).all() or (weights <= 0).any():
        raise ExperimentError("BASE_WEIGHT_CONTRACT_VIOLATION")
    booster: Any
    data: Any
    callbacks: list[Any]
    started = time.monotonic()
    direction = contract.task == "direction"
    with threadpool_limits(limits=1):
        if family == "lightgbm":
            config = {k: v for k, v in params.items() if k != "min_child_weight"}
            config.update(
                objective="multiclass" if direction else "regression_l1",
                metric="multi_logloss" if direction else "l1",
                num_threads=1,
                verbosity=-1,
                seed=seed,
                deterministic=True,
                force_col_wise=True,
            )
            if direction:
                config["num_class"] = 3
            data = lgb.Dataset(
                x, label=y, weight=weights, feature_name=list(contract.predictor_columns)
            )
            sets, callbacks = [], []
            if inner_eval is not None:
                sets = [
                    lgb.Dataset(
                        project(inner_eval, contract.predictor_columns),
                        label=target(inner_eval, contract.task),
                        weight=inner_eval["sample_weight"].to_numpy(),
                        reference=data,
                    )
                ]
                callbacks = [lgb.early_stopping(patience, verbose=False)]
            booster = lgb.train(
                config, data, num_boost_round=rounds, valid_sets=sets, callbacks=callbacks
            )
            best = booster.best_iteration or rounds
        else:
            config = {
                k: v for k, v in params.items() if k not in ("min_data_in_leaf", "num_leaves")
            }
            config.update(
                objective="multi:softprob" if direction else "reg:absoluteerror",
                eval_metric="mlogloss" if direction else "mae",
                device="cpu",
                tree_method="hist",
                nthread=1,
                seed=seed,
                verbosity=0,
            )
            if direction:
                config["num_class"] = 3
            data = xgb.DMatrix(
                x,
                label=y,
                weight=weights,
                missing=np.nan,
                nthread=1,
                feature_names=list(contract.predictor_columns),
            )
            evals = []
            if inner_eval is not None:
                valid = xgb.DMatrix(
                    project(inner_eval, contract.predictor_columns),
                    label=target(inner_eval, contract.task),
                    missing=np.nan,
                    weight=inner_eval["sample_weight"].to_numpy(),
                    nthread=1,
                    feature_names=list(contract.predictor_columns),
                )
                evals = [(valid, "inner")]
            booster = xgb.train(
                config,
                data,
                num_boost_round=rounds,
                evals=evals,
                early_stopping_rounds=patience if evals else None,
                verbose_eval=False,
            )
            best = booster.best_iteration + 1 if evals else rounds
    return NativeModel(
        family, contract, booster, int(best), params, seed, time.monotonic() - started
    )


def raw(model: NativeModel, rows: Any, *, contribution: bool = False) -> Any:
    matrix = project(rows, model.contract.predictor_columns)
    with threadpool_limits(limits=1):
        if model.family == "lightgbm":
            return np.asarray(
                model.booster.predict(
                    matrix,
                    raw_score=not contribution,
                    pred_contrib=contribution,
                    num_iteration=model.best_iteration,
                    num_threads=1,
                ),
                dtype=float,
            )
        data = xgb.DMatrix(
            matrix, missing=np.nan, nthread=1, feature_names=list(model.contract.predictor_columns)
        )
        return np.asarray(
            model.booster.predict(
                data,
                output_margin=not contribution,
                pred_contribs=contribution,
                iteration_range=(0, model.best_iteration),
            ),
            dtype=float,
        )


def predict(model: NativeModel, rows: Any) -> Any:
    values = raw(model, rows)
    if not np.isfinite(values).all():
        raise ExperimentError("TRIAL_FAILED")
    result = rows.select([name for name in PREDICTION_METADATA if name in rows.column_names])
    if model.contract.task == "direction":
        if values.shape != (rows.num_rows, 3):
            raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
        probabilities = softmax(values, axis=1)
        for i, column in enumerate(PROB_COLUMNS):
            result = result.append_column(column, pa.array(probabilities[:, i]))
            result = result.append_column(f"logit_{CLASSES[i]}", pa.array(values[:, i]))
    else:
        inverse = np.expm1(values) if model.contract.task == "realized_risk" else values
        evaluated = np.maximum(0, inverse) if model.contract.task == "realized_risk" else values
        if not np.isfinite(evaluated).all():
            raise ExperimentError("TRIAL_FAILED")
        result = result.append_column("raw_prediction", pa.array(values))
        result = result.append_column("inverse_prediction", pa.array(inverse))
        result = result.append_column("evaluated_prediction", pa.array(evaluated))
    return result


def contributions(model: NativeModel, rows: Any) -> Any:
    return raw(model, rows, contribution=True)


def importance(model: NativeModel) -> dict[str, Any]:
    if model.family == "lightgbm":
        return {
            kind: model.booster.feature_importance(importance_type=kind).tolist()
            for kind in ("gain", "split")
        }
    return {
        kind: [
            float(model.booster.get_score(importance_type=source).get(name, 0.0))
            for name in model.contract.predictor_columns
        ]
        for kind, source in (("gain", "gain"), ("split", "weight"))
    }


def save_native(model: NativeModel, root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    name = "model.txt" if model.family == "lightgbm" else "model.ubj"
    if (root / name).exists() or (root / "native.json").exists():
        raise ExperimentError("ARTIFACT_ALREADY_EXISTS")
    if model.family == "lightgbm":
        model.booster.save_model(str(root / name), num_iteration=model.best_iteration)
    else:
        model.booster[: model.best_iteration].save_model(root / name)
    write_json(
        root / "native.json",
        {
            "family": model.family,
            "contract": model.contract.model_dump(mode="json"),
            "model_file": name,
            "sha256": _sha256(root / name),
            "best_iteration": model.best_iteration,
            "params": model.params,
            "seed": model.seed,
            "training_seconds": model.training_seconds,
            "class_order": CLASSES,
            "library_version": lgb.__version__ if model.family == "lightgbm" else xgb.__version__,
            "processing": "dense_native_nan_identity_v1",
        },
    )


def load_native(root: Path) -> NativeModel:
    metadata = json.loads((root / "native.json").read_bytes())
    family = metadata["family"]
    if family not in ("lightgbm", "xgboost"):
        raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
    expected_name = "model.txt" if family == "lightgbm" else "model.ubj"
    path = root / metadata["model_file"]
    if (
        metadata["model_file"] != expected_name
        or path.is_symlink()
        or _sha256(path) != metadata["sha256"]
    ):
        raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
    contract = ModelInputContract.model_validate(metadata["contract"])
    booster: Any
    if family == "lightgbm":
        booster = lgb.Booster(model_file=str(path))
    else:
        booster = xgb.Booster(params={"nthread": 1, "device": "cpu"})
        booster.load_model(path)
    names = booster.feature_name() if family == "lightgbm" else booster.feature_names
    if tuple(names) != contract.predictor_columns:
        raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
    return NativeModel(
        family,
        contract,
        booster,
        metadata["best_iteration"],
        metadata["params"],
        metadata["seed"],
        metadata["training_seconds"],
    )
