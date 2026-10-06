from __future__ import annotations

import json
import time
from hashlib import sha256
from pathlib import Path
from typing import Any

import numpy as np
import optuna

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.contracts import ExperimentError
from predict_engine.experiments.reporting import write_json
from predict_engine.models.artifacts import Checkpoints
from predict_engine.models.contracts import CandidateConfig
from predict_engine.models.resources import run_process


def representative_folds(folds: tuple[Any, ...], support: dict[Any, bool]) -> tuple[Any, ...]:
    available = [fold for fold in folds if support.get(getattr(fold, "fold_id", fold), False)]
    if len(available) < 3:
        raise ExperimentError("INSUFFICIENT_HPO_FOLDS")
    return available[0], available[len(available) // 2], available[-1]


def suggest(trial: optuna.Trial, family: str) -> dict[str, Any]:
    params = {
        "learning_rate": trial.suggest_categorical("learning_rate", [0.03, 0.06, 0.1]),
        "max_depth": trial.suggest_categorical("max_depth", [3, 5]),
        "max_bin": 63,
    }
    if family == "lightgbm":
        params.update(
            num_leaves=min(
                trial.suggest_categorical("num_leaves", [7, 15, 31]), 2 ** params["max_depth"]
            ),
            min_data_in_leaf=trial.suggest_categorical("min_data_in_leaf", [50, 200]),
            lambda_l2=trial.suggest_categorical("lambda_l2", [1.0, 10.0]),
        )
    else:
        params.update(
            min_child_weight=trial.suggest_categorical("min_child_weight", [10.0, 50.0]),
            reg_lambda=trial.suggest_categorical("reg_lambda", [1.0, 10.0]),
        )
    return params


def execute_unit(
    request: dict[str, Any], store: Checkpoints, key: str, config: CandidateConfig
) -> tuple[dict[str, Any], Path]:
    existing = store.load(key)
    if existing is not None:
        return existing, store.path(key)
    with store.stage(key) as staged:
        write_json(staged / "request.json", request)
        try:
            resource = run_process(
                ["-m", "predict_engine.models.worker", str(staged / "request.json"), str(staged)],
                staged,
                config.resources,
            )
            result = json.loads((staged / "result.json").read_bytes())
        except ExperimentError as error:
            if error.code not in ("RESOURCE_BUDGET_EXCEEDED", "TRIAL_FAILED"):
                raise
            result, resource = {"status": error.code, "folds": []}, {}
        receipt = {
            "request_id": sha256(_json_bytes(request)).hexdigest(),
            **result,
            "resources": resource,
        }
        published = store.publish(key, staged, receipt)
        return receipt, published


def search(request: dict[str, Any], store: Checkpoints, config: CandidateConfig) -> dict[str, Any]:
    family = request["family"]
    budget = config.lightgbm_trials if family == "lightgbm" else config.xgboost_trials
    request = {**request, "retain": False}
    study_id = sha256(_json_bytes(request)).hexdigest()
    finished = store.load(f"study-{study_id}")
    if finished is not None:
        return finished
    # Recreate seeded ask/tell history from immutable trial receipts; no pickle sampler state.
    study = optuna.create_study(
        direction="minimize", sampler=optuna.samplers.RandomSampler(seed=request["seed"])
    )
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    started = time.monotonic()
    completed, attempts = 0, []
    for _ in range(budget * config.maximum_attempt_multiplier):
        trial = study.ask()
        params = suggest(trial, family)
        fit_request = {**request, "params": params}
        trial_key = f"trial-{study_id}-{trial.number}"
        if (
            store.load(trial_key) is None
            and time.monotonic() - started >= config.resources.study_timeout_seconds
        ):
            break
        result, _ = execute_unit(fit_request, store, trial_key, config)
        losses = [f["loss"] for f in result["folds"] if f["status"] == "PASS"]
        valid = result["status"] == "PASS" and len(losses) == 3 and np.isfinite(losses).all()
        value = float(np.median(losses)) if valid else None
        if valid:
            study.tell(trial, value)
            completed += 1
        else:
            study.tell(trial, state=optuna.trial.TrialState.FAIL)
        attempts.append(
            {
                "number": trial.number,
                "params": params,
                "status": result["status"],
                "value": value,
                "checkpoint": trial_key,
            }
        )
        print(f"{family}: trial {trial.number + 1} {result['status']} loss={value}", flush=True)
        if completed >= budget:
            break
    valid_trials = [t for t in attempts if t["value"] is not None]
    best = (
        min(valid_trials, key=lambda t: (t["value"], sha256(_json_bytes(t["params"])).hexdigest()))
        if valid_trials
        else None
    )
    status = (
        "PASS"
        if completed >= budget
        else "INSUFFICIENT_HPO_FOLDS"
        if not valid_trials
        else "RESOURCE_BUDGET_EXCEEDED"
    )
    result = {
        "study_id": study_id,
        "status": status,
        "completed": completed,
        "attempts": attempts,
        "best_params": best["params"] if best else None,
        "best_value": best["value"] if best else None,
    }
    # Exhausted/time-limited study is a durable research outcome, not a canonical completed study.
    with store.stage(f"study-{study_id}") as staged:
        store.publish(f"study-{study_id}", staged, result)
    return result
