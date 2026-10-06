from __future__ import annotations

import importlib.metadata
import platform
import shutil
from datetime import timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any

import numpy as np
import psutil  # type: ignore[import-untyped]
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import _json_bytes, _sha256
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.baselines import PREDICTION_METADATA
from predict_engine.experiments.contracts import ExperimentError, canonical_id
from predict_engine.experiments.metrics import evaluate_predictions
from predict_engine.experiments.populations import contract_pairs, select_population
from predict_engine.experiments.reporting import write_json
from predict_engine.experiments.runner import storage_guard as _storage_guard
from predict_engine.experiments.runner import tree_allocated_bytes
from predict_engine.experiments.tracking import code_lineage
from predict_engine.models import adapters, calibration, evaluation, fusion, reporting, search
from predict_engine.models.artifacts import Checkpoints, completed, publish_completion, write_cache
from predict_engine.models.bundles import common_conditions, processing_manifest
from predict_engine.models.contracts import CandidateConfig
from predict_engine.models.handoff import Handoff, load_handoff
from predict_engine.models.packaging import package_horizon
from predict_engine.models.selection import family_completion, seed_stability
from predict_engine.models.tracking import CandidateTracker


def clean_cache(path: Path, generation: Path) -> None:
    root = generation / "cache"
    if path.exists() and path.resolve().is_relative_to(root.resolve()) and not path.is_symlink():
        shutil.rmtree(path)


def run(
    dataset_root: Path,
    baseline_root: Path,
    config_path: Path,
    output_root: Path,
    tracking_root: Path,
    *,
    stage: str = "run",
) -> dict[str, Any]:
    handoff = load_handoff(dataset_root, baseline_root)
    config = CandidateConfig.model_validate_json(config_path.read_bytes())
    lineage = code_lineage()
    lineage["dependencies"].update(
        {
            name: importlib.metadata.version(name)
            for name in ("lightgbm", "xgboost", "optuna", "psutil")
        }
    )
    identity = {
        "config_id": canonical_id(config),
        "dataset_id": handoff.ref.manifest.dataset_id,
        "baseline_manifest_sha256": handoff.checksums["experiment-manifest.json"],
        "fold_manifest_sha256": handoff.checksums["fold-manifest.json"],
        "parquet_sha256": handoff.ref.manifest.parquet_sha256,
        "code_revision": lineage["revision"],
        "patch_sha256": lineage["patch_sha256"],
        "lock_sha256": lineage["lock_sha256"],
        "python": lineage["python"],
    }
    generation_id = sha256(_json_bytes(identity)).hexdigest()[:24]
    root = output_root / generation_id
    minimum = handoff.config.folds.minimum_evaluable_folds
    preflight = {
        "generation_id": generation_id,
        "status": "PREFLIGHT_PASS",
        "dataset_id": handoff.ref.manifest.dataset_id,
        "fold_count": len(handoff.folds.folds),
        "decision_start": handoff.ref.manifest.decision_start.isoformat(),
        "oos_state": handoff.seal.state,
        "input_review_id": handoff.review.review_id,
        "lightgbm_trials": config.lightgbm_trials,
        "xgboost_trials": config.xgboost_trials,
        "resources": config.resources.model_dump(mode="json"),
        "hardware": {
            "platform": platform.platform(),
            "processor": platform.processor(),
            "logical_cpus": psutil.cpu_count(),
            "physical_cpus": psutil.cpu_count(logical=False),
            "total_ram_bytes": psutil.virtual_memory().total,
        },
        "output_path": str(root),
        "lineage": lineage,
    }
    if stage == "preflight":
        return preflight
    root.mkdir(parents=True, exist_ok=True)
    existing = completed(root)
    if existing is not None:
        if stage == "replay":
            return replay(handoff, root, config)
        return existing
    write_json(root / "config.json", config)
    write_json(root / "lineage.json", lineage)
    write_json(root / "identity.json", identity)
    write_json(root / "fold-manifest.json", handoff.folds)
    write_json(root / "oos-seal.json", handoff.seal)
    write_json(
        root / "contracts.json", [c.model_dump(mode="json") for c in handoff.config.contracts]
    )
    write_json(root / "processing.json", [processing_manifest(c) for c in handoff.config.contracts])
    if stage == "freeze":
        return {**preflight, "status": "FROZEN_BEFORE_METRICS"}
    if stage != "run":
        raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
    storage_config = handoff.config.model_copy(
        update={
            "max_output_bytes": config.resources.max_output_bytes,
            "max_allocated_output_bytes": config.resources.max_allocated_output_bytes,
            "operator_scope_bytes": config.resources.operator_scope_bytes,
        }
    )
    tracking_start = tree_allocated_bytes(tracking_root)
    bounded_storage(storage_config, dataset_root, output_root, tracking_root)
    store = Checkpoints(root / "checkpoints")
    tracker = CandidateTracker(tracking_root, generation_id, lineage)
    units: list[dict[str, Any]] = []
    family_evaluations = 0
    final_samples: dict[str, Any] = {}
    policies: dict[str, Any] = {}
    unit: dict[str, Any]

    def guard() -> None:
        if psutil.Process().memory_info().rss > config.resources.max_process_bytes:
            raise ExperimentError("RESOURCE_BUDGET_EXCEEDED")
        bounded_storage(
            storage_config,
            dataset_root,
            output_root,
            tracking_root,
            root,
            tracking_start_bytes=tracking_start,
        )

    resource_exhausted = False
    try:
        for primary, fallback in contract_pairs(handoff.config):
            for contract in (primary, fallback):
                unit_id = f"{contract.task}-h{contract.horizon_minutes}-{contract.role}"
                done = store.load(f"unit-{unit_id}")
                if done is not None:
                    units.append(done)
                    family_evaluations += done["family_evaluations"]
                    continue
                print(f"{unit_id}: prepare accepted development folds", flush=True)
                cache = root / "cache" / unit_id
                folds = evaluation.prepare_cache(handoff, primary, fallback, contract, cache)
                support = {
                    f["fold_id"]: f["support"]["train"]["rows"]
                    >= handoff.config.folds.minimum_train_rows
                    and f["support"]["validation"]["rows"] >= handoff.config.folds.minimum_eval_rows
                    and (
                        contract.task != "direction"
                        or len(f["support"]["train"]["direction_classes"]) == 3
                    )
                    for f in folds
                }
                try:
                    selected_folds = search.representative_folds(handoff.folds.folds, support)
                    selected_ids = {fold.fold_id for fold in selected_folds}
                    representative = tuple(
                        fold for fold in folds if fold["fold_id"] in selected_ids
                    )
                except ExperimentError as error:
                    if error.code != "INSUFFICIENT_HPO_FOLDS":
                        raise
                    representative = ()
                families: list[dict[str, Any]] = []
                core_valid = False
                for family in ("lightgbm", "xgboost"):
                    if family == "xgboost" and not core_valid:
                        families.append({"family": family, "status": "INSUFFICIENT_HPO_FOLDS"})
                        continue
                    if not representative:
                        families.append({"family": family, "status": "INSUFFICIENT_HPO_FOLDS"})
                        continue
                    guard()
                    request = evaluation.worker_request(
                        handoff, contract, family, config, generation_id, list(representative)
                    )
                    study = search.search(request, store, config)
                    study_run = tracker.record(
                        unit_id + "-" + family,
                        "study-" + study["study_id"],
                        study["status"],
                        {"completed_trials": study["completed"], "study_id": study["study_id"]},
                        {"best_loss": study["best_value"]}
                        if study["best_value"] is not None
                        else {},
                    )
                    tracker.client.log_dict(study_run, study, "study.json")
                    for trial in study["attempts"]:
                        trial_receipt = store.load(trial["checkpoint"])
                        if trial_receipt is not None:
                            tracker.fit(
                                unit_id + "-" + family,
                                trial["checkpoint"],
                                trial_receipt,
                                parent=study_run,
                            )
                    if study["status"] != "PASS":
                        families.append(
                            {"family": family, "status": study["status"], "study": study}
                        )
                        continue
                    full = {
                        **request,
                        "folds": folds,
                        "params": study["best_params"],
                        "retain": True,
                    }
                    key = evaluation.key_for(full)
                    receipt, artifact = search.execute_unit(full, store, key, config)
                    tracker.fit(unit_id + "-" + family, key, receipt)
                    evidence = evaluation.evaluate(handoff, contract, [(receipt, artifact)], config)
                    core_valid |= (
                        family == "lightgbm"
                        and receipt["status"] == "PASS"
                        and len(evidence["fold_losses"]) >= minimum
                    )
                    families.append(
                        {
                            "family": family,
                            "status": receipt["status"],
                            "study": study,
                            "evidence": evidence,
                        }
                    )
                    family_evaluations += 1
                    tracker.record(
                        unit_id + "-" + family,
                        key,
                        receipt["status"],
                        {"seed": config.seeds[0]},
                        {"median_loss": float(np.median(evidence["fold_losses"]))}
                        if evidence["fold_losses"]
                        else {},
                    )
                valid = [
                    f
                    for f in families
                    if f.get("evidence") and len(f["evidence"]["fold_losses"]) >= minimum
                ]
                if not valid:
                    unit = {
                        "task": contract.task,
                        "horizon_minutes": contract.horizon_minutes,
                        "role": contract.role,
                        "status": "INSUFFICIENT_HPO_FOLDS",
                        "family_evaluations": sum("evidence" in f for f in families),
                        "families": families,
                    }
                else:
                    chosen = min(
                        valid,
                        key=lambda f: (
                            np.median(f["evidence"]["fold_losses"]),
                            max(f["evidence"]["fold_losses"]),
                            np.std(f["evidence"]["fold_losses"]),
                            f["family"],
                        ),
                    )
                    evidence = chosen["evidence"]
                    request = evaluation.worker_request(
                        handoff, contract, chosen["family"], config, generation_id, folds
                    )
                    request["params"] = chosen["study"]["best_params"]
                    capabilities = evidence["capabilities"]
                    if contract.role == "FALLBACK" and capabilities["status"] == "PASS":
                        final_folds = evaluation.prepare_cache(
                            handoff,
                            primary,
                            fallback,
                            contract,
                            cache / "supported",
                            supported=capabilities["supported"],
                        )
                        request = {
                            **request,
                            "folds": final_folds,
                            "supported_set": capabilities["supported"],
                        }
                        receipt, artifact = search.execute_unit(
                            request, store, evaluation.key_for(request), config
                        )
                        post = evaluation.evaluate(handoff, contract, [(receipt, artifact)], config)
                        if post["gate"]["status"] != "PASS" or any(
                            not post["conditions"].get(name, {}).get("passes")
                            for name in capabilities["supported"]
                        ):
                            post["gate"]["status"] = "CONDITION_SET_REJECTED_AFTER_RETRAIN"
                        evidence = post
                    seed_evidence = []
                    seed_status = "PASS"
                    for seed in config.seeds:
                        seeded = {**request, "seed": seed}
                        receipt, artifact = search.execute_unit(
                            seeded, store, evaluation.key_for(seeded), config
                        )
                        tracker.fit(
                            unit_id + "-" + chosen["family"], evaluation.key_for(seeded), receipt
                        )
                        evaluated = evaluation.evaluate(
                            handoff, contract, [(receipt, artifact)], config
                        )
                        seed_evidence.append(
                            {
                                "seed": seed,
                                "gate": evaluated["gate"],
                                "fold_losses": evaluated["fold_losses"],
                                "conditions": evaluated["conditions"],
                                "fits": evaluated["fits"],
                            }
                        )
                        if len(evaluated["fold_losses"]) < minimum:
                            seed_status = "INSUFFICIENT_EVAL_SUPPORT"
                        if seed == config.seeds[0]:
                            evidence = (
                                evaluated
                                if evidence["gate"]["status"]
                                != "CONDITION_SET_REJECTED_AFTER_RETRAIN"
                                else evidence
                            )
                    stability = seed_stability(
                        seed_evidence,
                        config.gates,
                        minimum,
                        tuple(capabilities["supported"]) if contract.role == "FALLBACK" else (),
                    )
                    seed_status, spread = stability["status"], stability["spread"]
                    status = evidence["gate"]["status"]
                    if capabilities["status"] != "PASS":
                        status = capabilities["status"]
                    if seed_status != "PASS" and status == "PASS":
                        status = seed_status
                    required_families = family_completion(families, minimum)
                    if required_families != "PASS":
                        status = required_families
                    unit = {
                        "task": contract.task,
                        "horizon_minutes": contract.horizon_minutes,
                        "role": contract.role,
                        "contract_id": canonical_id(contract),
                        "family": chosen["family"],
                        "status": status,
                        "gate": evidence["gate"],
                        "capabilities": capabilities,
                        "conditions": evidence["conditions"],
                        "seed_status": seed_status,
                        "seeds": seed_evidence,
                        "seed_spread": spread,
                        "selected_losses": evidence["fold_losses"],
                        "params": chosen["study"]["best_params"],
                        "family_evaluations": sum("evidence" in f for f in families),
                        "families": families,
                        "selected_evidence": evidence,
                    }
                    oof = evaluation.load_oof(evidence, store.root)
                    analysis = root / "analysis" / unit_id
                    analysis.mkdir(parents=True, exist_ok=True)
                    if contract.task == "direction":
                        unit["calibration"] = calibration.cross_calibrate(
                            oof,
                            tuple(f.fold_id for f in handoff.folds.folds),
                            min_rows=config.calibration_minimum_weight,
                            minimum_prior_folds=config.calibration_minimum_prior_folds,
                            minimum_evaluable_folds=config.calibration_minimum_folds,
                            ece_tolerance=config.gates.maximum_ece_degradation,
                            required_conditions=tuple(capabilities["supported"]),
                            minimum_slice_weight=config.gates.minimum_condition_weighted_examples,
                            fold_starts={
                                f.fold_id: f.validation_start for f in handoff.folds.folds
                            },
                        )
                        calibrated_tables = []
                        for fold in unit["calibration"]["folds"]:
                            table = oof.filter(pc.equal(oof["fold_id"], fold["fold_id"]))
                            if table.num_rows:
                                calibrated_tables.append(
                                    calibration.apply(
                                        table, {"temperature": fold.get("temperature", 1.0)}
                                    )
                                )
                        pq.write_table(
                            pa.concat_tables(calibrated_tables),
                            analysis / "cross-calibrated-oof.parquet",
                            compression="zstd",
                        )
                    else:
                        unit["uncertainty"] = fusion.residuals(oof, contract.task)
                    reporting.explanations(analysis, seed_evidence, store.root)
                    if contract.task == "direction":
                        tracker.record(
                            unit_id + "-" + chosen["family"],
                            "calibration-" + unit_id,
                            "PASS",
                            {"calibration_status": unit["calibration"]["status"]},
                            {"temperature": unit["calibration"]["temperature"]},
                        )
                    # Pooled diagnostics share one unit ID; fold reports remain separate.
                    pooled = oof.set_column(
                        oof.schema.get_field_index("fold_id"),
                        "fold_id",
                        pa.array(["development-pooled"] * oof.num_rows),
                    )
                    metric_report = evaluate_predictions(pooled, handoff.config)
                    write_json(analysis / "metrics.json", metric_report)
                    reporting.diagnostics(analysis, pooled, metric_report, contract.task)
                    if unit["status"] == "PASS":
                        final = prepare_final(
                            handoff, primary, fallback, contract, cache, capabilities["supported"]
                        )
                        rounds = int(
                            np.median(
                                [
                                    f["best_iteration"]
                                    for fit in evidence["fits"]
                                    for f in fit["folds"]
                                ]
                            )
                        )
                        final_request = {**request, "folds": [final], "rounds": rounds}
                        receipt, _ = search.execute_unit(
                            final_request, store, evaluation.key_for(final_request, "final"), config
                        )
                        tracker.fit(
                            unit_id + "-" + chosen["family"],
                            evaluation.key_for(final_request, "final"),
                            receipt,
                        )
                        unit["final_checkpoint"] = evaluation.key_for(final_request, "final")
                        if receipt["status"] != "PASS":
                            unit["status"] = receipt["status"]
                write_json(root / "analysis" / unit_id / "selection.json", unit)
                with store.stage(f"unit-{unit_id}") as staged:
                    store.publish(f"unit-{unit_id}", staged, unit)
                units.append(unit)
                clean_cache(cache, root)
                guard()
                print(f"{unit_id}: {unit['status']}", flush=True)
    except ExperimentError as error:
        if error.code != "RESOURCE_BUDGET_EXCEEDED":
            raise
        resource_exhausted = True
        if "cache" in locals():
            clean_cache(cache, root)
        recorded = {(u["task"], u["horizon_minutes"], u["role"]) for u in units}
        for primary, fallback in contract_pairs(handoff.config):
            for contract in (primary, fallback):
                identity_key = (contract.task, contract.horizon_minutes, contract.role)
                if identity_key in recorded:
                    continue
                unit_id = f"{contract.task}-h{contract.horizon_minutes}-{contract.role}"
                existing_unit = store.load(f"unit-{unit_id}")
                unit = existing_unit or {
                    "task": contract.task,
                    "horizon_minutes": contract.horizon_minutes,
                    "role": contract.role,
                    "status": error.code,
                    "families": [],
                    "family_evaluations": 0,
                    "reason": "GLOBAL_RESEARCH_RESOURCE_BUDGET",
                }
                if existing_unit is None:
                    with store.stage(f"unit-{unit_id}") as staged:
                        store.publish(f"unit-{unit_id}", staged, unit)
                units.append(unit)
                family_evaluations += unit["family_evaluations"]
    # Fit fusion statistics only for horizons whose complete pair passed predictive gates.
    bundles = []
    horizon_outcomes = []
    for horizon in handoff.ref.manifest.horizons_minutes:
        eligible = [u for u in units if u["horizon_minutes"] == horizon and u["status"] == "PASS"]
        if len(eligible) != 6 or resource_exhausted:
            horizon_outcomes.append(
                {
                    "horizon_minutes": horizon,
                    "status": "FUSION_UNAVAILABLE",
                    "reason": "TASK_PAIR_GATE_NOT_PASSED",
                }
            )
            continue
        capability = common_conditions(eligible)
        if not capability:
            horizon_outcomes.append(
                {
                    "horizon_minutes": horizon,
                    "status": "FUSION_UNAVAILABLE",
                    "reason": "EMPTY_CONDITION_INTERSECTION",
                }
            )
            continue
        pairs = tuple(
            (p, f) for p, f in contract_pairs(handoff.config) if p.horizon_minutes == horizon
        )
        try:
            for role in ("PRIMARY", "FALLBACK"):
                table = prepare_common_final(handoff, pairs, role, capability)
                policies[role] = fusion.fit_policy(
                    table,
                    role,
                    return_floor=config.return_scale_floor,
                    risk_epsilon=config.risk_epsilon,
                    risk_quantile=config.risk_lower_quantile,
                    minimum_risk_multiplier=config.minimum_risk_multiplier,
                )
                final_samples[role] = table.slice(0, config.resources.batch_size)
        except ExperimentError as error:
            if error.code != "FUSION_UNAVAILABLE":
                raise
            horizon_outcomes.append(
                {
                    "horizon_minutes": horizon,
                    "status": error.code,
                    "reason": "EMPTY_COMMON_POPULATION",
                }
            )
            continue
        bundle = package_horizon(
            handoff, horizon, units, policies, root, config, lineage, final_samples
        )
        if bundle is not None:
            bundles.append(bundle)
        horizon_outcomes.append(
            {
                "horizon_minutes": horizon,
                "status": "PRODUCTION_CANDIDATE" if bundle else "NOT_PACKAGED",
                "bundle": bundle,
            }
        )
    status = "PRODUCTION_CANDIDATE" if bundles else "RESEARCH_COMPLETE_NO_ELIGIBLE_BUNDLES"
    incomplete = any(
        u["status"]
        in ("INSUFFICIENT_HPO_FOLDS", "RESOURCE_BUDGET_EXCEEDED", "INSUFFICIENT_EVAL_SUPPORT")
        for u in units
    )
    if incomplete:
        status = "PARTIAL_RESEARCH"
    summary = {
        **preflight,
        "status": status,
        "completed_units": len(units),
        "family_evaluations": family_evaluations,
        "units": units,
        "bundles": bundles,
        "horizon_outcomes": horizon_outcomes,
        "mlflow_parent_run_id": tracker.parent,
        "post_storage": guard_result(
            storage_config, dataset_root, output_root, tracking_root, root, tracking_start
        ),
    }
    reporting.report(root, summary)
    publish_completion(root, summary, before_commit=lambda: tracker.finish(root))
    return summary


def guard_result(
    config: Any, dataset: Path, output: Path, tracking: Path, root: Path, tracking_start: int
) -> dict[str, Any]:
    try:
        return bounded_storage(
            config, dataset, output, tracking, root, tracking_start_bytes=tracking_start
        )
    except ExperimentError as error:
        if error.code != "RESOURCE_BUDGET_EXCEEDED":
            raise
        from predict_engine.experiments.runner import tree_bytes

        return {
            "status": error.code,
            "generated_bytes": tree_bytes(root),
            "generated_allocated_bytes": tree_allocated_bytes(root),
            "tracking_allocated_bytes": tree_allocated_bytes(tracking),
        }


def prepare_final(
    handoff: Handoff, primary: Any, fallback: Any, contract: Any, cache: Path, supported: list[str]
) -> dict[str, Any]:
    cache.mkdir(parents=True, exist_ok=True)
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
    table = handoff.reader.scan(handoff.ref.manifest.decision_start, handoff.seal.start, columns)
    gap = timedelta(minutes=handoff.ref.manifest.effective_lookahead_minutes)
    table = table.filter(
        pc.and_(
            pc.equal(table["horizon_minutes"], contract.horizon_minutes),
            pc.and_(
                pc.less_equal(table["label_end_time"], handoff.seal.start),
                pc.less_equal(table["decision_time"], handoff.seal.start - gap),
            ),
        )
    )
    table = select_population(table, assess_inputs(table, primary, fallback), contract.role)
    if contract.role == "FALLBACK":
        table = evaluation.filter_conditions(table, supported)
    path = cache / "development-final.parquet"
    write_cache(path, table)
    return {
        "fold_id": "development-final",
        "train": str(path),
        "train_sha256": _sha256(path),
        "final": True,
        "lookahead": handoff.ref.manifest.effective_lookahead_minutes,
    }


def replay(handoff: Handoff, root: Path, config: CandidateConfig) -> dict[str, Any]:
    summary = completed(root)
    if summary is None:
        raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
    maximum, count = 0.0, 0
    for unit in summary["units"]:
        if "selected_evidence" not in unit:
            continue
        primary, fallback = next(
            (p, f)
            for p, f in contract_pairs(handoff.config)
            if p.task == unit["task"] and p.horizon_minutes == unit["horizon_minutes"]
        )
        contract = primary if unit["role"] == "PRIMARY" else fallback
        evidence_list = [f["evidence"] for f in unit["families"] if "evidence" in f]
        evidence_list.extend({"fits": seed["fits"]} for seed in unit["seeds"])
        unique = {fit["checkpoint"]: fit for evidence in evidence_list for fit in evidence["fits"]}
        for fit in unique.values():
            if fit["status"] != "PASS":
                continue
            folds = fit["folds"]
            request = __import__("json").loads(
                (root / "checkpoints" / fit["checkpoint"] / "request.json").read_bytes()
            )
            for record in (folds[0], folds[len(folds) // 2], folds[-1]):
                path = root / "checkpoints" / fit["checkpoint"] / record["fold_id"]
                model = adapters.load_native(path)
                table = pq.ParquetFile(path / "oof.parquet").read(use_threads=False)
                # Replay reads original development inputs, not stored prediction columns.
                fold = next(f for f in handoff.folds.folds if f.fold_id == record["fold_id"])
                from predict_engine.experiments.folds import read_fold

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
                    if c
                    not in ("condition", "partial_core_window", "bounded_delay", "sample_weight")
                )
                rows = read_fold(handoff.reader, fold, columns).validation
                rows = rows.filter(pc.equal(rows["horizon_minutes"], contract.horizon_minutes))
                rows = select_population(
                    rows, assess_inputs(rows, primary, fallback), contract.role
                )
                if contract.role == "FALLBACK" and "supported_set" in request:
                    rows = evaluation.filter_conditions(rows, request["supported_set"])
                indices = np.unique([0, table.num_rows // 2, table.num_rows - 1])
                values = adapters.predict(model, rows.take(pa.array(indices)))
                expected = table.take(pa.array(indices))
                for name in (
                    ("prob_down", "prob_flat", "prob_up")
                    if contract.task == "direction"
                    else ("evaluated_prediction",)
                ):
                    first, second = values[name].to_numpy(), expected[name].to_numpy()
                    np.testing.assert_allclose(
                        first, second, atol=config.native_atol, rtol=config.native_rtol
                    )
                    maximum = max(maximum, float(np.max(np.abs(first - second))))
                count += 1
    return {
        "status": "REPLAY_PASS",
        "generation_id": summary["generation_id"],
        "representative_model_replays": count,
        "maximum_prediction_error": maximum,
        "oos_state": handoff.seal.state,
    }


def prepare_common_final(
    handoff: Handoff, pairs: tuple[Any, ...], role: str, supported: list[str]
) -> Any:
    contracts = [c for pair in pairs for c in pair]
    contracts.extend(handoff.config.contracts)
    columns = tuple(
        dict.fromkeys(
            (
                *PREDICTION_METADATA,
                "anchor_time",
                *(name for c in contracts for name in (*c.assessor_columns, *c.predictor_columns)),
            )
        )
    )
    columns = tuple(
        c
        for c in columns
        if c
        not in (
            "condition",
            "partial_core_window",
            "bounded_delay",
            "sample_weight",
        )
    )
    table = handoff.reader.scan(handoff.ref.manifest.decision_start, handoff.seal.start, columns)
    gap = timedelta(minutes=handoff.ref.manifest.effective_lookahead_minutes)
    table = table.filter(
        pc.and_(
            pc.equal(table["horizon_minutes"], pairs[0][0].horizon_minutes),
            pc.and_(
                pc.less_equal(table["label_end_time"], handoff.seal.start),
                pc.less_equal(table["decision_time"], handoff.seal.start - gap),
            ),
        )
    )
    return evaluation.common_population(table, pairs, role, supported)


def bounded_storage(*args: Any, **kwargs: Any) -> dict[str, int]:
    try:
        return _storage_guard(*args, **kwargs)
    except ExperimentError as error:
        if error.code in (
            "EXPERIMENT_STORAGE_BUDGET_EXCEEDED",
            "INSUFFICIENT_DISK_SPACE_OPERATOR_CLEANUP_REQUIRED",
        ):
            raise ExperimentError("RESOURCE_BUDGET_EXCEEDED") from error
        raise
