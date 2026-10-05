from __future__ import annotations

import ctypes
import os
import shutil
import time
from hashlib import sha256
from pathlib import Path
from tempfile import mkdtemp
from typing import Any

import joblib  # type: ignore[import-untyped]
import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.data.contracts import FrozenModel
from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.anomaly import (
    anomaly_view,
    benchmark_corruptions,
    fit_anomaly,
    score_anomaly,
)
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.baselines import (
    PREDICTION_METADATA,
    baseline_configs,
    fit_predict_baseline,
)
from predict_engine.experiments.contracts import (
    ExperimentConfig,
    ExperimentError,
    ProcessingSpec,
    canonical_id,
)
from predict_engine.experiments.dataset import DevelopmentReader, verify_config, verify_dataset
from predict_engine.experiments.folds import FoldManifest, plan_folds, read_fold
from predict_engine.experiments.metrics import (
    MetricReport,
    ReferenceBaseline,
    evaluate_predictions,
    select_references,
)
from predict_engine.experiments.oos import seal_oos
from predict_engine.experiments.populations import (
    FrozenReview,
    InputReview,
    contract_pairs,
    freeze_review,
    review_inputs,
    select_population,
)
from predict_engine.experiments.reporting import (
    artifact_checksums,
    publish_report,
    verify_publication,
    write_json,
)
from predict_engine.experiments.tracking import LocalTracker, code_lineage


class ExperimentReceipt(FrozenModel):
    experiment_id: str
    stage: str
    status: str
    output_path: Path


def tree_bytes(root: Path) -> int:
    return (
        sum(p.stat().st_size for p in root.rglob("*") if p.is_file() and not p.is_symlink())
        if root.exists()
        else 0
    )


def allocation_unit_bytes(root: Path) -> int:
    if os.name == "nt":
        sectors, size, free, total = (ctypes.c_ulong() for _ in range(4))
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        if not kernel.GetDiskFreeSpaceW(
            ctypes.c_wchar_p(root.resolve().anchor),
            ctypes.byref(sectors),
            ctypes.byref(size),
            ctypes.byref(free),
            ctypes.byref(total),
        ):
            raise ExperimentError("STORAGE_ALLOCATION_ACCOUNTING_UNAVAILABLE")
        return int(sectors.value * size.value)
    return int(os.statvfs(root).f_frsize)  # type: ignore[attr-defined]  # POSIX-only branch.


def tree_allocated_bytes(root: Path) -> int:
    """Conservative cluster estimate, including a metadata cluster per directory entry.

    Overcounts sparse/compressed files and densely packed entries intentionally. This
    bounds the ordinary Parquet/joblib/MLflow files we generate, not unrelated streams.
    """
    if not root.exists():
        return 0
    cluster = allocation_unit_bytes(root)
    if cluster <= 0:
        raise ExperimentError("STORAGE_ALLOCATION_ACCOUNTING_UNAVAILABLE")
    total = cluster  # Root directory metadata.
    for path in root.rglob("*"):
        if path.is_symlink():
            continue
        total += cluster
        if path.is_file():
            total += ((path.stat().st_size + cluster - 1) // cluster) * cluster
    return total


def storage_guard(
    config: ExperimentConfig,
    dataset: Path,
    outputs: Path,
    tracking: Path,
    staged: Path | None = None,
    *,
    tracking_start_bytes: int = 0,
) -> dict[str, int]:
    outputs.mkdir(parents=True, exist_ok=True)
    scope = Path(outputs.anchor) / "AIproject"
    roots = (
        [scope] if "AIproject" in outputs.parts and scope.exists() else [outputs, tracking, dataset]
    )
    # Count nested roots once, while still including any tracker outside AIproject.
    if tracking not in roots and not any(
        tracking.resolve().is_relative_to(r.resolve()) for r in roots
    ):
        roots.append(tracking)
    roots = [
        r
        for r in roots
        if not any(r != other and r.resolve().is_relative_to(other.resolve()) for other in roots)
    ]
    usage = sum(tree_bytes(r) for r in roots)
    allocated = sum(tree_allocated_bytes(r) for r in roots)
    staged_bytes = tree_bytes(staged) if staged else 0
    staged_allocated = tree_allocated_bytes(staged) if staged else 0
    tracking_allocated = tree_allocated_bytes(tracking)
    generated = staged_allocated + max(0, tracking_allocated - tracking_start_bytes)
    reserve = config.max_allocated_output_bytes if staged is None else 0
    free = shutil.disk_usage(outputs).free
    if (
        allocated + reserve > config.operator_scope_bytes
        or staged_bytes > config.max_output_bytes
        or (staged is not None and generated > config.max_allocated_output_bytes)
    ):
        raise ExperimentError("EXPERIMENT_STORAGE_BUDGET_EXCEEDED")
    if free < (reserve if staged is None else 1_000_000):
        raise ExperimentError("INSUFFICIENT_DISK_SPACE_OPERATOR_CLEANUP_REQUIRED")
    return {
        "operator_usage_bytes": usage,
        "allocated_operator_usage_bytes": allocated,
        "staged_bytes": staged_bytes,
        "staged_allocated_bytes": staged_allocated,
        "tracking_allocated_bytes": tracking_allocated,
        "generated_allocated_bytes": generated,
        "reserved_output_bytes": reserve,
        "free_bytes": free,
    }


def aggregate_baseline_support(
    support: list[dict[str, Any]],
    reports: list[MetricReport],
    config: ExperimentConfig,
) -> list[dict[str, Any]]:
    result = []
    for contract in config.contracts:
        cid = canonical_id(contract)
        for baseline in baseline_configs(contract.task):
            if baseline.diagnostic or baseline.name in config.deferred_comparators:
                continue
            fitted = {
                r["fold_id"]
                for r in support
                if r["contract_id"] == cid
                and r["baseline"] == baseline.name
                and r["status"] == "PASS"
            }
            metric = "log_loss" if contract.task == "direction" else "mae"
            evaluable = {
                r.unit["fold_id"]
                for r in reports
                if r.unit["contract_id"] == cid
                and r.unit["baseline"] == baseline.name
                and any(
                    v["slice"] == "combined"
                    and v["metric"] == metric
                    and v["status"] == "PASS"
                    and v["value"] is not None
                    for v in r.records
                )
            } & fitted
            result.append(
                {
                    "task": contract.task,
                    "horizon_minutes": contract.horizon_minutes,
                    "role": contract.role,
                    "contract_id": cid,
                    "baseline": baseline.name,
                    "evaluable_folds": len(evaluable),
                    "status": "PASS"
                    if len(evaluable) >= config.folds.minimum_evaluable_folds
                    else "INSUFFICIENT_FOLD_COUNT",
                }
            )
    return result


def supervised_acceptance(
    references: list[ReferenceBaseline] | tuple[ReferenceBaseline, ...],
    units: list[dict[str, Any]],
) -> bool:
    return (
        bool(references)
        and bool(units)
        and all(r.status == "REFERENCE_ONLY" for r in references)
        and all(u["status"] == "PASS" for u in units)
    )


def run_experiment(
    dataset_root: Path,
    config_path: Path,
    output_root: Path,
    tracking_root: Path,
    stage: str,
    *,
    review_note: str | None = None,
) -> ExperimentReceipt:
    started = time.monotonic()
    ref = verify_dataset(dataset_root)
    config = ExperimentConfig.model_validate_json(config_path.read_bytes())
    if "RiskPersistence" not in config.deferred_comparators:
        # V1 deliberately has no implemented native-unit persistence mapping.
        raise ExperimentError("RISK_PERSISTENCE_FEATURE_INVALID")
    verify_config(ref, config)
    pairs = contract_pairs(config)
    config_id = canonical_id(config)
    control = output_root / "reviews" / config_id
    reader = DevelopmentReader(ref, config.folds.locked_oos_start)
    if stage == "review-inputs":
        storage_guard(config, dataset_root, output_root, tracking_root)
        review = review_inputs(reader, config)
        write_json(control / "input-review.json", review)
        return ExperimentReceipt(
            experiment_id=config_id,
            stage=stage,
            status="PROPOSED_BEFORE_METRICS",
            output_path=control,
        )
    if stage == "freeze-inputs":
        if not review_note or not review_note.startswith("ACCEPT "):
            raise ExperimentError("INPUT_REVIEW_DISPOSITION_REQUIRED")
        review = InputReview.model_validate_json((control / "input-review.json").read_bytes())
        frozen = freeze_review(
            review.model_copy(update={"review_delta": review_note}),
            config,
            control / "frozen-review.json",
        )
        seal_oos(
            ref,
            config.folds.locked_oos_start,
            config.folds.locked_oos_end,
            control / "oos-seal.json",
        )
        return ExperimentReceipt(
            experiment_id=frozen.review_id, stage=stage, status=frozen.state, output_path=control
        )
    if stage != "run":
        raise ExperimentError("EXPERIMENT_STAGE_INVALID")
    if not (control / "frozen-review.json").exists() or not (control / "oos-seal.json").exists():
        raise ExperimentError("INPUT_REVIEW_NOT_FROZEN")
    frozen = FrozenReview.model_validate_json((control / "frozen-review.json").read_bytes())
    if (
        frozen.review.config_id != config_id
        or frozen.review.contracts != config.contracts
        or frozen.review_id != canonical_id(frozen.review)
        or not frozen.review.review_delta.startswith("ACCEPT ")
        or frozen.state != "FROZEN_BEFORE_METRICS"
        or frozen.processing
        != tuple(
            ProcessingSpec(
                role=c.role,
                input_contract_id=canonical_id(c),
                predictor_columns=c.predictor_columns,
                implementation_revision=c.implementation_revision,
                source_time_policy=c.source_time_policy,
            )
            for c in config.contracts
        )
    ):
        raise ExperimentError("MODEL_INPUT_CONTRACT_INVALID")
    seal = seal_oos(
        ref, config.folds.locked_oos_start, config.folds.locked_oos_end, control / "oos-seal.json"
    )
    lineage = code_lineage()
    identity = {
        "dataset_id": config.dataset_id,
        "parquet_sha256": ref.manifest.parquet_sha256,
        "config_id": config_id,
        "review_id": frozen.review_id,
        "lineage": lineage,
    }
    experiment_id = sha256(_json_bytes(identity)).hexdigest()[:24]
    final = output_root / experiment_id
    if final.exists():
        verify_publication(final)
        return ExperimentReceipt.model_validate_json((final / "receipt.json").read_bytes())
    pre_storage = storage_guard(config, dataset_root, output_root, tracking_root)
    tracking_start_bytes = pre_storage["tracking_allocated_bytes"]
    staged = Path(mkdtemp(prefix=f".pending-{experiment_id}-", dir=output_root))
    tracker = LocalTracker(tracking_root, experiment_id, lineage)
    try:
        folds = plan_folds(ref, config.folds)
        write_json(staged / "config.json", config)
        write_json(staged / "dataset-manifest.json", ref.manifest)
        write_json(staged / "input-review.json", frozen.review)
        write_json(staged / "contracts.json", [c.model_dump(mode="json") for c in config.contracts])
        write_json(
            staged / "processing.json", [p.model_dump(mode="json") for p in frozen.processing]
        )
        write_json(staged / "frozen-review.json", frozen)
        write_json(staged / "oos-seal.json", seal)
        write_json(
            staged / "fold-manifest.json",
            FoldManifest(dataset_id=config.dataset_id, config_id=config_id, folds=folds),
        )
        columns = tuple(
            dict.fromkeys(
                (
                    *[n for n in PREDICTION_METADATA if n in ref.manifest.columns],
                    "anchor_time",
                    *[
                        col
                        for c in config.contracts
                        for col in (*c.assessor_columns, *c.predictor_columns)
                    ],
                    *[
                        n
                        for n in ref.manifest.columns
                        if n.startswith("sq__")
                        and n.split("__", 1)[1]
                        in {r.name for c in config.contracts for r in c.rules}
                    ],
                )
            )
        )
        support: list[dict[str, Any]] = []
        metric_reports: list[MetricReport] = []
        anomaly_reports: list[dict[str, Any]] = []
        coefficients: list[dict[str, Any]] = []
        # Anomaly units share a profile across tasks/horizons, but never fitted role state.
        anomaly_profiles: dict[bytes, Any] = {}
        for c in config.contracts:
            signature = _json_bytes(
                {
                    "role": c.role,
                    "columns": c.predictor_columns,
                    "rules": [r.model_dump(mode="json") for r in c.rules],
                    "anchor": c.maximum_anchor_age_seconds,
                    "policy": c.source_time_policy,
                }
            )
            anomaly_profiles.setdefault(signature, c)
        for fold in folds:
            print(f"fold {fold.fold_id[:8]}: read development train/validation", flush=True)
            data = read_fold(reader, fold, columns)
            role_assessments: dict[bytes, tuple[Any, Any]] = {}
            for primary, fallback in pairs:
                train = data.train.filter(
                    pc.equal(data.train["horizon_minutes"], primary.horizon_minutes)
                )
                valid = data.validation.filter(
                    pc.equal(data.validation["horizon_minutes"], primary.horizon_minutes)
                )
                train_assess = assess_inputs(train, primary, fallback)
                valid_assess = assess_inputs(valid, primary, fallback)
                for contract in (primary, fallback):
                    train_role = select_population(train, train_assess, contract.role)
                    valid_role = select_population(valid, valid_assess, contract.role)
                    class_support = (
                        {
                            name: {
                                "train": int(sum(train_role[name].to_pylist())),
                                "validation": int(sum(valid_role[name].to_pylist())),
                                "status": "SUPPORTED"
                                if sum(train_role[name].to_pylist())
                                >= config.folds.minimum_condition_train_rows
                                and sum(valid_role[name].to_pylist())
                                >= config.folds.minimum_condition_eval_rows
                                else "INSUFFICIENT_CONDITION_SUPPORT",
                            }
                            for name in contract.mandatory_classes
                        }
                        if contract.role == "FALLBACK"
                        else {}
                    )
                    for baseline in baseline_configs(contract.task):
                        if baseline.diagnostic and not config.balanced_logistic_diagnostic:
                            continue
                        baseline = baseline.model_copy(
                            update={
                                "seed": config.seed,
                                "minimum_train_rows": config.folds.minimum_train_rows,
                                "minimum_eval_rows": config.folds.minimum_eval_rows,
                            }
                        )
                        result = fit_predict_baseline(train_role, valid_role, contract, baseline)
                        unit_id = (
                            f"{contract.task}-h{contract.horizon_minutes}-{contract.role}-"
                            f"{canonical_id(contract)[:8]}-{baseline.name}"
                        )
                        relative = f"units/{unit_id}/{fold.fold_id}"
                        folder = staged / relative
                        folder.mkdir(parents=True, exist_ok=True)
                        record: dict[str, Any] = {
                            "task": contract.task,
                            "horizon_minutes": contract.horizon_minutes,
                            "role": contract.role,
                            "contract_id": canonical_id(contract),
                            "baseline": baseline.name,
                            "baseline_config": baseline.model_dump(mode="json"),
                            "fold_id": fold.fold_id,
                            "fold": fold.model_dump(mode="json"),
                            "status": result.status,
                            "reason": result.reason,
                            "train_rows": train_role.num_rows,
                            "validation_rows": valid_role.num_rows,
                            "train_weight": float(pc.sum(train_role["sample_weight"]).as_py() or 0),
                            "validation_weight": float(
                                pc.sum(valid_role["sample_weight"]).as_py() or 0
                            ),
                            "classes": class_support,
                            "available_classes": result.available_classes,
                            "purged_count": data.purged_count,
                        }
                        tracked_metrics = {}
                        if result.status == "PASS":
                            predictions = result.predictions
                            for name, value in {
                                "task": contract.task,
                                "role": contract.role,
                                "contract_id": canonical_id(contract),
                                "baseline": baseline.name,
                                "fold_id": fold.fold_id,
                                "diagnostic": baseline.diagnostic,
                            }.items():
                                predictions = predictions.append_column(
                                    name, pa.array([value] * predictions.num_rows)
                                )
                            report = evaluate_predictions(predictions, config)
                            metric_reports.append(report)
                            pq.write_table(predictions, folder / "oof.parquet", compression="zstd")
                            joblib.dump(result.pipeline, folder / "pipeline.joblib", compress=3)
                            record.update(
                                oof_path=f"{relative}/oof.parquet",
                                pipeline_path=f"{relative}/pipeline.joblib",
                                input_columns=contract.predictor_columns,
                                output_columns=result.pipeline.named_steps[
                                    "preprocessing"
                                ].output_columns_,
                                dropped_columns=result.pipeline.named_steps[
                                    "preprocessing"
                                ].dropped_columns_,
                            )
                            estimator = result.pipeline.named_steps["estimator"]
                            if hasattr(estimator, "coef_"):
                                values = np.asarray(estimator.coef_)
                                weights = (
                                    np.max(np.abs(values), axis=0) if values.ndim == 2 else values
                                )
                                coefficients.append(
                                    {
                                        "unit": unit_id,
                                        "fold_id": fold.fold_id,
                                        "columns": record["output_columns"],
                                        "weights": weights.tolist(),
                                    }
                                )
                            tracked_metrics = {
                                r["metric"]: r["value"]
                                for r in report.records
                                if r["slice"] == "combined" and r["value"] is not None
                            }
                            write_json(folder / "metrics.json", report)
                        record["mlflow_run_id"] = tracker.fold(
                            unit_id,
                            fold.fold_id,
                            result.status,
                            {
                                "contract_id": canonical_id(contract),
                                "train_rows": train_role.num_rows,
                                "validation_rows": valid_role.num_rows,
                                "baseline_config": baseline.model_dump_json(),
                                "train_start": fold.train_start,
                                "train_end": fold.train_end,
                                "validation_start": fold.validation_start,
                                "validation_end": fold.validation_end,
                                "artifact_relative_path": relative,
                            },
                            tracked_metrics,
                        )
                        support.append(record)
                        write_json(folder / "support.json", record)
                    # Health is identical across horizons for the same profile. Dedup all horizons,
                    # then detect contradictions before ever fitting a detector.
                    signature = _json_bytes(
                        {
                            "role": contract.role,
                            "columns": contract.predictor_columns,
                            "rules": [r.model_dump(mode="json") for r in contract.rules],
                            "anchor": contract.maximum_anchor_age_seconds,
                            "policy": contract.source_time_policy,
                        }
                    )
                    if signature not in role_assessments:
                        all_train_assess = assess_inputs(data.train, primary, fallback)
                        all_valid_assess = assess_inputs(data.validation, primary, fallback)
                        role_assessments[signature] = (all_train_assess, all_valid_assess)
                storage_guard(
                    config,
                    dataset_root,
                    output_root,
                    tracking_root,
                    staged,
                    tracking_start_bytes=tracking_start_bytes,
                )
            for signature, contract in anomaly_profiles.items():
                train_assess, valid_assess = role_assessments[signature]
                train_view = anomaly_view(data.train, train_assess, contract.role)
                valid_view = anomaly_view(data.validation, valid_assess, contract.role)
                unit_id = f"anomaly-{contract.role}-{sha256(signature).hexdigest()[:12]}"
                relative = f"units/{unit_id}/{fold.fold_id}"
                folder = staged / relative
                folder.mkdir(parents=True, exist_ok=True)
                record = {
                    "unit": unit_id,
                    "fold_id": fold.fold_id,
                    "role": contract.role,
                    "contract_id": canonical_id(contract),
                    "training_rows": train_view.num_rows,
                    "validation_rows": valid_view.num_rows,
                }
                if (
                    train_view.num_rows < config.folds.minimum_train_rows
                    or valid_view.num_rows < config.folds.minimum_eval_rows
                ):
                    record["status"] = "INSUFFICIENT_ANOMALY_SUPPORT"
                else:
                    try:
                        artifact = fit_anomaly(train_view, contract, config.anomaly)
                        report_anomaly = benchmark_corruptions(artifact, valid_view)
                        joblib.dump(artifact, folder / "detector.joblib", compress=3)
                        pq.write_table(
                            score_anomaly(artifact, valid_view),
                            folder / "scores.parquet",
                            compression="zstd",
                        )
                        record.update(
                            status="PASS",
                            artifact_path=f"{relative}/detector.joblib",
                            scores_path=f"{relative}/scores.parquet",
                            sampled_key_digest=artifact.sampled_key_digest,
                            warning_score=artifact.warning_score,
                            unsafe_score=artifact.unsafe_score,
                            report=report_anomaly.model_dump(mode="json"),
                        )
                    except ExperimentError as error:
                        if error.code != "INSUFFICIENT_TRAIN_SUPPORT":
                            raise
                        record["status"] = error.code
                record["mlflow_run_id"] = tracker.fold(
                    unit_id,
                    fold.fold_id,
                    record["status"],
                    {
                        "role": contract.role,
                        "training_rows": train_view.num_rows,
                        "validation_rows": valid_view.num_rows,
                    },
                    {},
                )
                write_json(folder / "support.json", record)
                anomaly_reports.append(record)
            write_json(
                staged / f"progress-{fold.fold_id[:8]}.json",
                {"fold_completed": fold.fold_id, "elapsed_seconds": time.monotonic() - started},
            )
            storage_guard(
                config,
                dataset_root,
                output_root,
                tracking_root,
                staged,
                tracking_start_bytes=tracking_start_bytes,
            )
        references = list(select_references(tuple(metric_reports), config))
        known = {
            tuple(ref.unit[k] for k in ("task", "horizon_minutes", "role", "contract_id"))
            for ref in references
        }
        for contract in config.contracts:
            key = (contract.task, contract.horizon_minutes, contract.role, canonical_id(contract))
            if key not in known:
                references.append(
                    ReferenceBaseline(
                        unit=dict(
                            zip(
                                ("task", "horizon_minutes", "role", "contract_id"), key, strict=True
                            )
                        ),
                        baseline=None,
                        status="INSUFFICIENT_FOLD_COUNT",
                        evaluable_folds=0,
                    )
                )
        condition_counts = []
        for contract in config.contracts:
            if contract.role != "FALLBACK":
                continue
            for name in contract.mandatory_classes:
                supported_folds = {
                    r["fold_id"]
                    for r in support
                    if r["contract_id"] == canonical_id(contract)
                    and r["classes"][name]["status"] == "SUPPORTED"
                }
                condition_counts.append(
                    {
                        "contract_id": canonical_id(contract),
                        "class": name,
                        "evaluable_folds": len(supported_folds),
                        "status": "SUPPORTED"
                        if len(supported_folds) >= config.folds.minimum_evaluable_folds
                        else "INSUFFICIENT_CONDITION_SUPPORT",
                    }
                )
        mandatory_ok = all(r["status"] == "SUPPORTED" for r in condition_counts) and bool(
            condition_counts
        )
        baseline_support = aggregate_baseline_support(support, metric_reports, config)
        supervised_ok = supervised_acceptance(references, baseline_support)
        anomaly_ok = bool(anomaly_reports) and all(
            sum(r["unit"] == unit and r["status"] == "PASS" for r in anomaly_reports)
            >= config.folds.minimum_evaluable_folds
            for unit in {r["unit"] for r in anomaly_reports}
        )
        status = (
            "IMPLEMENTED_REAL_RUN_PARTIAL"
            if not (supervised_ok and mandatory_ok and anomaly_ok and lineage["canonical_code"])
            else "PHASE04_ACCEPTANCE_PASS"
        )
        metrics = {
            "reports": [r.model_dump(mode="json") for r in metric_reports],
            "references": [r.model_dump(mode="json") for r in references],
        }
        write_json(staged / "metrics.json", metrics)
        write_json(staged / "support.json", support)
        write_json(staged / "baseline-support.json", baseline_support)
        write_json(staged / "condition-support.json", condition_counts)
        write_json(staged / "coefficients.json", coefficients)
        write_json(staged / "anomaly.json", anomaly_reports)
        manifest = {
            **identity,
            "experiment_id": experiment_id,
            "status": status,
            "oos_state": seal.state,
            "mlflow_parent_run_id": tracker.parent,
            "calendar_folds": len(folds),
            "minimum_evaluable_folds": config.folds.minimum_evaluable_folds,
            "supervised_support_pass": supervised_ok,
            "mandatory_conditions_pass": mandatory_ok,
            "anomaly_support_pass": anomaly_ok,
            "deferred_comparators": config.deferred_comparators,
            "source_time_policies": sorted({c.source_time_policy for c in config.contracts}),
            "elapsed_seconds": time.monotonic() - started,
            "pre_storage": pre_storage,
            "post_storage": storage_guard(
                config,
                dataset_root,
                output_root,
                tracking_root,
                staged,
                tracking_start_bytes=tracking_start_bytes,
            ),
        }
        write_json(staged / "experiment-manifest.json", manifest)
        receipt = ExperimentReceipt(
            experiment_id=experiment_id, stage=stage, status=status, output_path=final
        )
        write_json(staged / "receipt.json", receipt)
        publish_report(staged, manifest, support, metrics, folds, coefficients)
        write_json(staged / "checksums.json", artifact_checksums(staged))
        tracker.finish(staged)
        storage_guard(
            config,
            dataset_root,
            output_root,
            tracking_root,
            staged,
            tracking_start_bytes=tracking_start_bytes,
        )
        staged.rename(final)
        return receipt
    except BaseException:
        tracker.fail()
        # Retain only our private staging directory for diagnosis; never publish a complete receipt.
        raise
