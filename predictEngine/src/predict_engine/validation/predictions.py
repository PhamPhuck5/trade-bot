"""Frozen native execution, common task assessments and paired reference outputs."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.contracts import canonical_id
from predict_engine.experiments.populations import select_population
from predict_engine.models import adapters, anomaly, calibration, fusion
from predict_engine.models.bundles import LoadedHorizon, load_horizon, processing_manifest
from predict_engine.simulation.replay_source import path_identity
from predict_engine.validation.comparators import load_comparators, predict_comparator
from predict_engine.validation.contracts import (
    CheckedEvaluation,
    EvaluationError,
    EvaluationManifest,
    EvaluationPrediction,
    FrozenComparatorSet,
    LockedOOSReceipt,
)
from predict_engine.validation.source import _manifest_path, read_oos

TASKS = ("direction", "forward_return", "realized_risk")
PROBS = ("prob_down", "prob_flat", "prob_up")


def _pair_identity(p: EvaluationPrediction) -> tuple[Any, ...]:
    return (
        p.base_example_id,
        p.feature_variant_id,
        p.exchange,
        p.market_type,
        p.symbol,
        p.decision_time,
        p.horizon_minutes,
        p.path_id,
    )


def _row_identity(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        row["base_example_id"],
        row["feature_variant_id"],
        row["exchange"],
        row["market_type"],
        row["symbol"],
        row["decision_time"],
        row["horizon_minutes"],
        row.get("path_id") or path_identity(row),
    )


def _ordered(predictions: list[EvaluationPrediction]) -> tuple[EvaluationPrediction, ...]:
    return tuple(
        sorted(
            predictions,
            key=lambda p: (
                p.decision_time,
                p.instrument,
                p.horizon_minutes,
                p.feature_variant_id,
                p.task,
                p.comparator_id,
                p.path_id,
            ),
        )
    )


def _record(
    row: dict[str, Any],
    manifest: EvaluationManifest,
    task: str,
    role: str,
    comparator_id: str,
    condition: tuple[str, ...],
    **outputs: Any,
) -> EvaluationPrediction:
    period = next(
        (
            p.period_id
            for p in manifest.request.slices.periods
            if p.start <= row["decision_time"] < p.end
        ),
        manifest.locked_oos.period_id,
    )
    bucket = next(
        (
            b.bucket_id
            for b in manifest.request.slices.market_buckets
            if b.feature in row
            and row[b.feature] is not None
            and (b.lower is None or row[b.feature] >= b.lower)
            and (b.upper is None or row[b.feature] < b.upper)
        ),
        "UNAVAILABLE",
    )
    payload = dict(
        base_example_id=row["base_example_id"],
        feature_variant_id=row["feature_variant_id"],
        variant_kind=row["variant_kind"],
        instrument=row["symbol"],
        exchange=row["exchange"],
        market_type=row["market_type"],
        symbol=row["symbol"],
        decision_time=row["decision_time"],
        available_time=row.get("available_time", row["decision_time"]),
        label_end_time=row["label_end_time"],
        horizon_minutes=row["horizon_minutes"],
        task=task,
        comparator_id=comparator_id,
        path_id=row.get("path_id") or path_identity(row),
        role=role,
        contract_id=None,
        condition=condition,
        material_class=condition[0]
        if len(condition) == 1
        else "multiple"
        if condition
        else "healthy",
        quality_tier=row.get("quality_tier"),
        gap_profile=row.get("gap_profile"),
        period_id=period,
        market_bucket=bucket,
        target_direction=row["target_direction"] if task == "direction" else None,
        target_value=row[f"target_{task}"] if task != "direction" else None,
        sample_weight=row.get("sample_weight", 1.0),
        raw_probabilities=None,
        calibrated_probabilities=None,
        raw_regression=None,
        inverse_regression=None,
        evaluated_regression=None,
        fused_score=None,
        anomaly_state=None,
        prediction_status="NO_PREDICTION",
        signal_status="NO_PREDICTION",
        reasons=("UNSUPPORTED_CONDITION",),
        latency_ms=None,
    )
    payload.update(outputs)
    if row["label_end_time"] > manifest.locked_oos.end:
        payload["reasons"] = (*payload["reasons"], "OUTCOME_OUTSIDE_EVALUATION_WINDOW")
    return EvaluationPrediction.model_validate(payload)


def _populations(loaded: LoadedHorizon, rows: Any) -> tuple[dict[str, Any], list[tuple[str, ...]]]:
    # Raw hiding can remove the final price anchor. Such rows have no model-relative
    # age and must become explicit no-prediction before the assessor's strict age check.
    valid = [i for i, anchor in enumerate(rows["anchor_time"].to_pylist()) if anchor is not None]
    if len(valid) != rows.num_rows:
        if not valid:
            return {}, [() for _ in range(rows.num_rows)]
        populations, available_conditions = _populations(loaded, rows.take(valid))
        conditions: list[tuple[str, ...]] = [() for _ in range(rows.num_rows)]
        for index, condition in zip(valid, available_conditions, strict=True):
            conditions[index] = condition
        return populations, conditions
    assessments = [
        assess_inputs(
            rows, loaded.models[t]["PRIMARY"].contract, loaded.models[t]["FALLBACK"].contract
        )
        for t in TASKS
    ]
    roles = [a["role"].to_pylist() for a in assessments]
    conditions = [
        tuple(sorted({c for a in assessments for c in a["material_classes"][i].as_py()}))
        for i in range(rows.num_rows)
    ]
    supported = set(loaded.manifest["supported_conditions"])
    for task in TASKS:
        supported &= set(loaded.metadata[task]["FALLBACK"]["supported_conditions"])
    population = {}
    for role in ("PRIMARY", "FALLBACK"):
        indices = [
            i
            for i in range(rows.num_rows)
            if all(r[i] == role for r in roles)
            and (role == "PRIMARY" or set(conditions[i]).issubset(supported))
        ]
        if indices:
            population[role] = select_population(
                rows.take(indices), assessments[0].take(indices), role
            )
    return population, conditions


def _predict_diagnostic(loaded: LoadedHorizon, rows: Any) -> dict[str, Any]:
    tasks = {task: adapters.predict(loaded.models[task]["PRIMARY"], rows) for task in TASKS}
    tasks["direction"] = calibration.apply(
        tasks["direction"], loaded.metadata["direction"]["PRIMARY"]["calibration"]
    )
    gate = anomaly.score_export(loaded.gates["PRIMARY"], rows)
    scores = [
        fusion.fuse(
            tuple(tasks["direction"][c][i].as_py() for c in PROBS),
            tasks["forward_return"]["evaluated_prediction"][i].as_py(),
            tasks["realized_risk"]["evaluated_prediction"][i].as_py(),
            state,
            loaded.manifest["fusion"]["PRIMARY"],
        )
        for i, state in enumerate(gate["anomaly_state"])
    ]
    return dict(tasks=tasks, anomaly=gate, fusion=scores)


def predict_candidate(
    loaded: LoadedHorizon,
    rows: Any,
    manifest: EvaluationManifest,
    *,
    comparator_id: str = "candidate",
    diagnostic_primary: bool = False,
) -> tuple[EvaluationPrediction, ...]:
    horizon = loaded.manifest["horizon_minutes"]
    (evidence,) = [e for e in manifest.horizon_evidence if e.horizon_minutes == horizon]
    if sha256(_json_bytes(loaded.manifest)).hexdigest() != evidence.candidate.sha256:
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    for task in TASKS:
        for role in ("PRIMARY", "FALLBACK"):
            model, metadata = loaded.models[task][role], loaded.metadata[task][role]
            expected = loaded.manifest["tasks"][task][role]["checksums"]["task.json"]
            if sha256(_json_bytes(metadata)).hexdigest() != expected:
                raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
            if (
                model.contract.task != task
                or model.contract.role != role
                or model.contract.horizon_minutes != horizon
                or canonical_id(model.contract) != metadata["contract_id"]
                or processing_manifest(model.contract)["processing_id"] != metadata["processing_id"]
                or sha256(_json_bytes(loaded.gates[role])).hexdigest()
                != loaded.manifest["anomaly"][role]["sha256"]
            ):
                raise EvaluationError("MODEL_INPUT_CONTRACT_MISMATCH")
    if set(rows["horizon_minutes"].to_pylist()) != {horizon}:
        raise EvaluationError("MODEL_INPUT_CONTRACT_MISMATCH")
    if diagnostic_primary and "diagnostic_primary" not in manifest.degradation_comparators:
        raise EvaluationError("COMPARATOR_NOT_FROZEN")
    populations, conditions = _populations(loaded, rows)
    results = []
    used = set()
    for role in ("PRIMARY", "FALLBACK"):
        if role not in populations or (diagnostic_primary and role != "FALLBACK"):
            continue
        population = populations[role]
        active = "PRIMARY" if diagnostic_primary else role
        # Capture native probabilities before LoadedHorizon overwrites them with calibration.
        raw = {task: adapters.predict(loaded.models[task][active], population) for task in TASKS}
        output = (
            _predict_diagnostic(loaded, population)
            if diagnostic_primary
            else loaded.predict(population, role)
        )
        for i, row in enumerate(population.to_pylist()):
            key = row["base_example_id"], row["feature_variant_id"]
            used.add(key)
            condition = tuple(c for c in row["condition"].split("+") if c != "healthy")
            for task in TASKS:
                task_index = TASKS.index(task) * 2 + (active == "FALLBACK")
                lineage = dict(
                    processing_ref=evidence.processing[task_index],
                    transform_ref=evidence.transforms[task_index],
                    interface_ref=evidence.generated_interface,
                    calibration_ref=evidence.calibrations[active == "FALLBACK"]
                    if task == "direction"
                    else None,
                    fusion_ref=evidence.fusion[0],
                    anomaly_ref=evidence.anomaly,
                )
                values = dict(
                    contract_id=canonical_id(loaded.models[task][active].contract),
                    fused_score=output["fusion"][i]["score"],
                    anomaly_state=output["anomaly"]["anomaly_state"][i],
                    prediction_status="AVAILABLE",
                    signal_status=output["fusion"][i]["status"],
                    reasons=tuple(output["fusion"][i].get("warnings", [])),
                    **lineage,
                )
                if task == "direction":
                    values.update(
                        raw_probabilities=tuple(raw[task][c][i].as_py() for c in PROBS),
                        calibrated_probabilities=tuple(
                            output["tasks"][task][c][i].as_py() for c in PROBS
                        ),
                    )
                else:
                    values.update(
                        raw_regression=raw[task]["raw_prediction"][i].as_py(),
                        inverse_regression=raw[task]["inverse_prediction"][i].as_py(),
                        evaluated_regression=raw[task]["evaluated_prediction"][i].as_py(),
                    )
                    uncertainty = loaded.metadata[task][active].get("uncertainty")
                    if (
                        uncertainty
                        and uncertainty.get("method") == "development_oof_descriptive_v1"
                    ):
                        quantiles = uncertainty.get("signed_quantiles", {})
                        if quantiles.get("0.05") is not None and quantiles.get("0.95") is not None:
                            center = values["evaluated_regression"]
                            lower, upper = center - quantiles["0.95"], center - quantiles["0.05"]
                            if task == "realized_risk":
                                lower, upper = max(0.0, lower), max(0.0, upper)
                            values.update(
                                interval_lower=lower,
                                interval_upper=upper,
                                uncertainty_method=uncertainty["method"],
                            )
                results.append(
                    _record(
                        row,
                        manifest,
                        task,
                        "DIAGNOSTIC_PRIMARY" if diagnostic_primary else role,
                        comparator_id,
                        condition,
                        **values,
                    )
                )
    for i, row in enumerate(rows.to_pylist()):
        if (row["base_example_id"], row["feature_variant_id"]) not in used:
            for task in TASKS:
                results.append(
                    _record(
                        row,
                        manifest,
                        task,
                        "UNAVAILABLE",
                        comparator_id,
                        conditions[i],
                        interface_ref=evidence.generated_interface,
                    )
                )
    return _ordered(results)


def paired_predictions(
    checked: CheckedEvaluation,
    manifest: EvaluationManifest,
    receipt: LockedOOSReceipt,
    registry: Path,
    comparators: FrozenComparatorSet,
) -> tuple[EvaluationPrediction, ...]:
    rows = read_oos(checked, manifest, receipt, registry)
    return _paired_rows(checked, manifest, comparators, rows)


def _paired_rows(
    checked: CheckedEvaluation,
    manifest: EvaluationManifest,
    comparators: FrozenComparatorSet,
    rows: Any,
) -> tuple[EvaluationPrediction, ...]:
    """Inference on receipt-read rows or canonical raw rebuilt rows, used internally only."""
    if comparators != manifest.comparators:
        raise EvaluationError("COMPARATOR_NOT_FROZEN")
    references = load_comparators(comparators, checked.roots)
    results: list[EvaluationPrediction] = []
    for evidence in manifest.horizon_evidence:
        subset = rows.filter(pc.equal(rows["horizon_minutes"], evidence.horizon_minutes))
        if not subset.num_rows:
            continue
        loaded = load_horizon(_manifest_path(manifest, evidence.candidate).parent)
        candidate = predict_candidate(loaded, subset, manifest)
        results.extend(candidate)
        candidate_index = {(*_pair_identity(p), p.role, p.task): p for p in candidate}
        source_rows = subset.to_pylist()
        reference_start = len(results)
        for ref in references:
            selection = ref.reference.selection
            if selection.horizon_minutes != evidence.horizon_minutes:
                continue
            selected = [
                p for p in candidate if p.task == selection.task and p.role == selection.role
            ]
            keys = {_pair_identity(p): p for p in selected}
            for native in candidate:
                if native.task != selection.task or native.role != "UNAVAILABLE":
                    continue
                results.append(
                    native.model_copy(
                        update=dict(
                            comparator_id=ref.reference.comparator_id,
                            role=selection.role,
                            processing_ref=ref.reference.processing,
                            contract_id=canonical_id(
                                ref.pipeline.named_steps["preprocessing"].contract
                            ),
                            reasons=(*native.reasons, "MISSING_PAIRED_PREDICTION"),
                        )
                    )
                )
            indices = [i for i, row in enumerate(source_rows) if _row_identity(row) in keys]
            if not indices:
                continue
            population = subset.take(indices)
            weights = [keys[_row_identity(r)].sample_weight for r in population.to_pylist()]
            population = population.append_column(
                "sample_weight", pa.array(weights, type=pa.float64())
            )
            output = predict_comparator(ref, population)
            for i, row in enumerate(population.to_pylist()):
                paired = keys[_row_identity(row)]
                values = dict(
                    processing_ref=ref.reference.processing,
                    contract_id=canonical_id(ref.pipeline.named_steps["preprocessing"].contract),
                    prediction_status="AVAILABLE_RAW_UNCALIBRATED",
                    signal_status="FUSION_UNAVAILABLE",
                    reasons=("REFERENCE_RAW_UNCALIBRATED",),
                )
                if selection.task == "direction":
                    values.update(raw_probabilities=tuple(output[c][i].as_py() for c in PROBS))
                else:
                    values.update(
                        raw_regression=output["raw_prediction"][i].as_py(),
                        inverse_regression=output["inverse_prediction"][i].as_py(),
                        evaluated_regression=output["evaluated_prediction"][i].as_py(),
                    )
                results.append(
                    _record(
                        row,
                        manifest,
                        selection.task,
                        selection.role,
                        ref.reference.comparator_id,
                        paired.condition,
                        **values,
                    )
                )
        # All three reference outputs must exist before using the frozen role fusion.
        grouped: dict[tuple[Any, ...], dict[str, int]] = {}
        for index in range(reference_start, len(results)):
            p = results[index]
            grouped.setdefault((*_pair_identity(p), p.role), {})[p.task] = index
        for group in grouped.values():
            if set(group) != set(TASKS):
                for index in group.values():
                    results[index] = results[index].model_copy(
                        update=dict(
                            signal_status="FUSION_UNAVAILABLE",
                            reasons=(*results[index].reasons, "MISSING_PAIRED_PREDICTION"),
                        )
                    )
                continue
            direction, return_, risk = (results[group[t]] for t in TASKS)
            if any(results[index].prediction_status == "NO_PREDICTION" for index in group.values()):
                continue
            paired_native = candidate_index.get(
                (*_pair_identity(direction), direction.role, "direction")
            )
            if paired_native is None:
                raise EvaluationError("MISSING_PAIRED_PREDICTION")
            if paired_native.anomaly_state is None:
                raise EvaluationError("MISSING_PAIRED_PREDICTION")
            fused = fusion.fuse(
                direction.raw_probabilities,
                return_.evaluated_regression,
                risk.evaluated_regression,
                paired_native.anomaly_state,
                loaded.manifest["fusion"][direction.role],
            )
            for index in group.values():
                results[index] = results[index].model_copy(
                    update=dict(
                        fused_score=fused["score"],
                        signal_status=fused["status"],
                        anomaly_state=paired_native.anomaly_state,
                        anomaly_ref=evidence.anomaly,
                        fusion_ref=evidence.fusion[0],
                        reasons=(
                            "REFERENCE_RAW_UNCALIBRATED",
                            *fused.get("warnings", []),
                            *(
                                ("OUTCOME_OUTSIDE_EVALUATION_WINDOW",)
                                if results[index].label_end_time > manifest.locked_oos.end
                                else ()
                            ),
                        ),
                    )
                )
        if "diagnostic_primary" in manifest.degradation_comparators:
            fallback_keys = {
                (p.base_example_id, p.feature_variant_id) for p in candidate if p.role == "FALLBACK"
            }
            diagnostic_indices = [
                i
                for i, r in enumerate(
                    subset.select(["base_example_id", "feature_variant_id"]).to_pylist()
                )
                if (r["base_example_id"], r["feature_variant_id"]) in fallback_keys
            ]
            if diagnostic_indices:
                results.extend(
                    predict_candidate(
                        loaded,
                        subset.take(diagnostic_indices),
                        manifest,
                        comparator_id="diagnostic_primary",
                        diagnostic_primary=True,
                    )
                )
        ablation_scores: dict[tuple[Any, ...], dict[str, float | None]] = {}
        for native in candidate:
            if native.task != "direction" or native.role not in ("PRIMARY", "FALLBACK"):
                continue
            key = (*_pair_identity(native), native.role)
            ablation_return = candidate_index.get((*key, "forward_return"))
            ablation_risk = candidate_index.get((*key, "realized_risk"))
            if ablation_return is None or ablation_risk is None:
                raise EvaluationError("MISSING_PAIRED_PREDICTION")
            policy = loaded.manifest["fusion"][native.role]
            multiplier = (
                float(
                    np.clip(
                        policy["risk_reference"]
                        / max(ablation_risk.evaluated_regression, policy["risk_floor"]),
                        policy["minimum_risk_multiplier"],
                        1,
                    )
                )
                if ablation_risk.evaluated_regression is not None
                else None
            )
            direction_score = (
                native.calibrated_probabilities[2] - native.calibrated_probabilities[0]
                if native.calibrated_probabilities is not None
                else None
            )
            return_score = (
                float(np.tanh(ablation_return.evaluated_regression / policy["return_scale"]))
                if ablation_return.evaluated_regression is not None
                else None
            )
            ablation_scores[key] = {
                name: 0.5 * score * multiplier
                if native.signal_status == "PASS" and score is not None and multiplier is not None
                else None
                for name, score in (
                    ("direction_only", direction_score),
                    ("return_only", return_score),
                )
            }
        for declaration in ("direction_only", "return_only", "NO_PREDICTION"):
            if (
                declaration not in manifest.request.enabled_comparators
                and declaration not in manifest.degradation_comparators
            ):
                continue
            for p in candidate:
                payload: dict[str, Any] = dict(comparator_id=declaration)
                if declaration == "NO_PREDICTION":
                    payload.update(
                        raw_probabilities=None,
                        calibrated_probabilities=None,
                        raw_regression=None,
                        inverse_regression=None,
                        evaluated_regression=None,
                        fused_score=None,
                        interval_lower=None,
                        interval_upper=None,
                        uncertainty_method=None,
                        prediction_status="NO_PREDICTION",
                        signal_status="NO_PREDICTION",
                        reasons=(
                            "ZERO_EXPOSURE_COMPARATOR",
                            *(
                                ("OUTCOME_OUTSIDE_EVALUATION_WINDOW",)
                                if p.label_end_time > manifest.locked_oos.end
                                else ()
                            ),
                        ),
                    )
                elif p.role in ("PRIMARY", "FALLBACK"):
                    payload["fused_score"] = ablation_scores[(*_pair_identity(p), p.role)][
                        declaration
                    ]
                results.append(p.model_copy(update=payload))
    return _ordered(results)
