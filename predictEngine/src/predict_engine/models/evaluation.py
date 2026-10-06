from __future__ import annotations

import json
from collections import Counter
from hashlib import sha256
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import _json_bytes, _sha256
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.baselines import PREDICTION_METADATA
from predict_engine.experiments.contracts import ExperimentError, ModelInputContract, canonical_id
from predict_engine.experiments.folds import read_fold
from predict_engine.experiments.metrics import evaluate_predictions
from predict_engine.experiments.populations import select_population
from predict_engine.experiments.reporting import write_json
from predict_engine.models.artifacts import write_cache
from predict_engine.models.contracts import CandidateConfig
from predict_engine.models.handoff import Handoff
from predict_engine.models.selection import paired_gate, supported_set
from predict_engine.models.worker import primary_loss


def filter_conditions(rows: Any, conditions: list[str]) -> Any:
    selected = rows.filter(
        pa.array([set(c.split("+")).issubset(conditions) for c in rows["condition"].to_pylist()])
    )
    counts = Counter(selected["base_example_id"].to_pylist())
    weights = [1.0 / counts[key] for key in selected["base_example_id"].to_pylist()]
    return selected.set_column(
        selected.schema.get_field_index("sample_weight"), "sample_weight", pa.array(weights)
    )


def prepare_cache(
    handoff: Handoff,
    primary: ModelInputContract,
    fallback: ModelInputContract,
    contract: ModelInputContract,
    cache_root: Path,
    *,
    supported: list[str] | None = None,
) -> list[dict[str, Any]]:
    cache_root.mkdir(parents=True, exist_ok=True)
    columns = tuple(
        dict.fromkeys(
            (
                *PREDICTION_METADATA,
                "anchor_time",
                *primary.assessor_columns,
                *fallback.assessor_columns,
                *contract.predictor_columns,
            )
        )
    )
    columns = tuple(
        c
        for c in columns
        if c not in ("condition", "partial_core_window", "bounded_delay", "sample_weight")
    )
    # Do not request derived population columns from source dataset.
    result = []
    for fold in handoff.folds.folds:
        data = read_fold(handoff.reader, fold, columns)
        paths = {}
        support: dict[str, Any] = {}
        for name, rows in (("train", data.train), ("validation", data.validation)):
            rows = rows.filter(pc.equal(rows["horizon_minutes"], contract.horizon_minutes))
            rows = select_population(rows, assess_inputs(rows, primary, fallback), contract.role)
            if supported is not None:
                rows = filter_conditions(rows, supported)
            path = cache_root / f"{fold.fold_id}-{name}.parquet"
            write_cache(path, rows)
            paths[name] = str(path)
            paths[f"{name}_sha256"] = _sha256(path)
            support[name] = {
                "rows": rows.num_rows,
                "weighted_examples": float(pc.sum(rows["sample_weight"]).as_py() or 0),
                "classes": {
                    c: int(pc.sum(rows[c]).as_py() or 0)
                    for c in sorted(
                        set(contract.mandatory_classes) | set(contract.supported_conditions)
                    )
                },
                "direction_classes": sorted(set(rows["target_direction"].to_pylist())),
            }
        result.append(
            {
                **paths,
                "fold_id": fold.fold_id,
                "train_end": fold.train_end.isoformat(),
                "lookahead": fold.effective_lookahead_minutes,
                "support": support,
            }
        )
        del data
    write_json(cache_root / "index.json", result)
    return result


def worker_request(
    handoff: Handoff,
    contract: ModelInputContract,
    family: str,
    config: CandidateConfig,
    generation_id: str,
    folds: list[dict[str, Any]],
    *,
    seed: int | None = None,
) -> dict[str, Any]:
    return {
        "generation_id": generation_id,
        "contract": contract.model_dump(mode="json"),
        "contract_id": canonical_id(contract),
        "family": family,
        "folds": folds,
        "rounds": config.maximum_rounds,
        "seed": config.seeds[0] if seed is None else seed,
        "inner_tail_days": config.inner_tail_days,
        "patience": config.early_stop_patience,
        "minimum_train_rows": handoff.config.folds.minimum_train_rows,
        "minimum_eval_rows": handoff.config.folds.minimum_eval_rows,
        "atol": config.native_atol,
        "rtol": config.native_rtol,
        "explanation_rows": config.explanation_sample_rows,
        "retain": True,
        "params": {},
    }


def key_for(request: dict[str, Any], prefix: str = "fit") -> str:
    return f"{prefix}-{sha256(_json_bytes(request)).hexdigest()}"


def reference_oof(
    handoff: Handoff, contract: ModelInputContract, fold_id: str, prediction: Any
) -> Any:
    reference = next(
        r for r in handoff.references if r["unit"]["contract_id"] == canonical_id(contract)
    )
    if reference["status"] != "REFERENCE_ONLY":
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    records = json.loads(handoff.checked_path("support.json").read_bytes())
    record = next(
        r
        for r in records
        if r["contract_id"] == canonical_id(contract)
        and r["fold_id"] == fold_id
        and r["baseline"] == reference["baseline"]
        and r["status"] == "PASS"
    )
    baseline = pq.ParquetFile(handoff.checked_path(record["oof_path"])).read(use_threads=False)
    keys = list(
        zip(
            baseline["base_example_id"].to_pylist(),
            baseline["feature_variant_id"].to_pylist(),
            strict=True,
        )
    )
    if len(keys) != len(set(keys)):
        raise ExperimentError("BASE_WEIGHT_CONTRACT_VIOLATION")
    positions = {key: i for i, key in enumerate(keys)}
    requested = list(
        zip(
            prediction["base_example_id"].to_pylist(),
            prediction["feature_variant_id"].to_pylist(),
            strict=True,
        )
    )
    if len(requested) != len(set(requested)) or not set(requested).issubset(positions):
        raise ExperimentError("MODEL_INPUT_CONTRACT_MISMATCH")
    matched = baseline.take(pa.array([positions[k] for k in requested]))
    for name in (
        "decision_time",
        "horizon_minutes",
        "target_direction",
        "target_forward_return",
        "target_realized_risk",
        "label_end_time",
    ):
        if not matched[name].equals(prediction[name]):
            raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    return matched.set_column(
        matched.schema.get_field_index("sample_weight"),
        "sample_weight",
        prediction["sample_weight"],
    )


def evaluate(
    handoff: Handoff,
    contract: ModelInputContract,
    fits: list[tuple[dict[str, Any], Path]],
    config: CandidateConfig,
) -> dict[str, Any]:
    predictions, reference, reports, reference_reports, fold_losses, baseline_losses = (
        [],
        [],
        [],
        [],
        [],
        [],
    )
    for receipt, root in fits:
        if receipt["status"] != "PASS":
            continue
        for fold in receipt["folds"]:
            table = pq.ParquetFile(root / fold["fold_id"] / "oof.parquet").read(use_threads=False)
            baseline = reference_oof(handoff, contract, fold["fold_id"], table)
            predictions.append(table)
            reference.append(baseline)
            reports.append(evaluate_predictions(table, handoff.config))
            reference_reports.append(evaluate_predictions(baseline, handoff.config))
            fold_losses.append(primary_loss(table, contract.task))
            baseline_losses.append(primary_loss(baseline, contract.task))
    gate = paired_gate(
        fold_losses, baseline_losses, config.gates, handoff.config.folds.minimum_evaluable_folds
    )
    metric = "log_loss" if contract.task == "direction" else "mae"
    catastrophic = []
    for first, second in zip(reports, reference_reports, strict=True):
        previous = {r["slice"]: r for r in second.records if r["metric"] == metric}
        for record in first.records:
            label = record["slice"]
            if record["metric"] != metric or not (
                label.startswith("symbol=") or label in contract.mandatory_classes
            ):
                continue
            before = previous.get(label)
            if record["status"] == "PASS" and before and before["status"] == "PASS":
                relative = (record["value"] - before["value"]) / max(before["value"], 1e-12)
                if relative > config.gates.maximum_relative_degradation:
                    catastrophic.append(
                        {
                            "fold_id": first.unit["fold_id"],
                            "slice": label,
                            "relative_degradation": relative,
                        }
                    )
    if catastrophic:
        gate["status"] = "CANDIDATE_GATE_FAILED"
    gate["catastrophic_slices"] = catastrophic
    conditions: dict[str, dict[str, Any]] = {}
    if contract.role == "FALLBACK" and predictions:
        table, baseline = pa.concat_tables(predictions), pa.concat_tables(reference)
        for name in contract.supported_conditions:
            mask = np.asarray(table[name].to_pylist(), dtype=bool)
            a, b = table.filter(mask), baseline.filter(mask)
            supported_folds = {
                fold["fold_id"]
                for receipt, _ in fits
                for fold in receipt["folds"]
                if fold.get("support")
                and fold["support"]["train"]["classes"].get(name, 0)
                >= handoff.config.folds.minimum_condition_train_rows
                and fold["support"]["validation"]["classes"].get(name, 0)
                >= handoff.config.folds.minimum_condition_eval_rows
            }
            slices = [
                r
                for report in reports
                for r in report.records
                if report.unit["fold_id"] in supported_folds
                and r["slice"] == name
                and r["metric"] == metric
                and r["status"] == "PASS"
            ]
            count, mass = len(slices), float(pc.sum(a["sample_weight"]).as_py() or 0)
            classes_ok = contract.task != "direction" or set(a["target_direction"].to_pylist()) == {
                "down",
                "flat",
                "up",
            }
            adequate = (
                count >= config.gates.minimum_condition_folds
                and mass >= config.gates.minimum_condition_weighted_examples
                and classes_ok
            )
            loss = primary_loss(a, contract.task) if a.num_rows else None
            baseline_loss = primary_loss(b, contract.task) if b.num_rows else None
            deterioration = (
                (loss - baseline_loss) / max(baseline_loss, 1e-12)
                if loss is not None and baseline_loss is not None
                else None
            )
            conditions[name] = {
                "evaluable_folds": count,
                "weighted_support": mass,
                "all_classes": classes_ok,
                "loss": loss,
                "reference_loss": baseline_loss,
                "passes": bool(
                    adequate
                    and deterioration is not None
                    and deterioration <= config.gates.maximum_relative_degradation
                    and gate["status"] == "PASS"
                ),
            }
        capabilities = supported_set(
            {name: bool(data["passes"]) for name, data in conditions.items()},
            contract.mandatory_classes,
        )
    else:
        capabilities = {"status": "PASS", "supported": [], "missing_mandatory_classes": []}
    return {
        "gate": gate,
        "capabilities": capabilities,
        "conditions": conditions,
        "fold_losses": fold_losses,
        "baseline_losses": baseline_losses,
        "reports": [r.model_dump(mode="json") for r in reports],
        "fits": [
            {
                "checkpoint": root.name,
                "status": receipt["status"],
                "folds": receipt["folds"],
                "resources": receipt["resources"],
            }
            for receipt, root in fits
        ],
    }


def load_oof(evidence: dict[str, Any], checkpoint_root: Path) -> Any:
    tables = [
        pq.ParquetFile(checkpoint_root / fit["checkpoint"] / fold["fold_id"] / "oof.parquet").read(
            use_threads=False
        )
        for fit in evidence["fits"]
        if fit["status"] == "PASS"
        for fold in fit["folds"]
    ]
    if not tables:
        raise ExperimentError("INSUFFICIENT_EVAL_SUPPORT")
    return pa.concat_tables(tables)


def common_population(rows: Any, pairs: tuple[Any, ...], role: str, supported: list[str]) -> Any:
    """Intersect all task-owned health contracts before estimating fusion statistics."""
    if not pairs or (role == "FALLBACK" and not supported):
        raise ExperimentError("FUSION_UNAVAILABLE")
    assessments = [assess_inputs(rows, primary, fallback) for primary, fallback in pairs]
    mask = np.ones(rows.num_rows, dtype=bool)
    for assessment in assessments:
        mask &= np.asarray(assessment["role"].to_pylist()) == role
        if role == "FALLBACK":
            mask &= np.asarray(
                [
                    set(condition.split("+")).issubset(supported)
                    for condition in assessment["condition"].to_pylist()
                ]
            )
    selected = select_population(rows.filter(mask), assessments[0].filter(mask), role)
    if not selected.num_rows:
        raise ExperimentError("FUSION_UNAVAILABLE")
    return filter_conditions(selected, supported) if role == "FALLBACK" else selected
