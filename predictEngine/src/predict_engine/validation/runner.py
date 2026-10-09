from __future__ import annotations

from collections import defaultdict
from datetime import timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any, Literal

from predict_engine.simulation.artifacts import canonical
from predict_engine.simulation.event_study import event_study
from predict_engine.simulation.simulator import simulate
from predict_engine.validation.artifacts import (
    load_evaluation,
    reserve_evaluation_destination,
    table_from_rows,
    write_evaluation,
    write_preflight_receipt,
)
from predict_engine.validation.comparators import freeze_comparators
from predict_engine.validation.contracts import (
    CheckedEvaluation,
    EvaluationError,
    EvaluationManifest,
    EvaluationRequest,
    EvaluationResult,
    LockedOOSReceipt,
)
from predict_engine.validation.gates import gate_horizon
from predict_engine.validation.lifecycle import authorize_replay, check_unconsumed, unlock
from predict_engine.validation.metrics import block_bootstrap, economic_metrics, predictive_metrics
from predict_engine.validation.predictions import paired_predictions
from predict_engine.validation.preflight import checked_evaluation, freeze_manifest, preflight
from predict_engine.validation.source import (
    authorized_replay_inputs,
    read_oos,
    replay_authorization,
    replay_policy,
)
from predict_engine.validation.stress import run_stress


def _same(a: Any, b: Any, tolerance: float) -> bool:
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_same(a[k], b[k], tolerance) for k in a)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(_same(x, y, tolerance) for x, y in zip(a, b, strict=True))
    if isinstance(a, (float, int)) and isinstance(b, (float, int)):
        return abs(a - b) <= tolerance
    return bool(a == b)


def run_evaluation(
    request: EvaluationRequest,
    roots: dict[str, Path],
    registry: Path,
    output_root: Path,
    *,
    current_revision: str,
    environment_checksum: str,
    revision_clean: bool,
    replay_artifact: Path | None = None,
) -> Path:
    result = preflight(
        request,
        roots,
        current_revision=current_revision,
        environment_checksum=environment_checksum,
        revision_clean=revision_clean,
    )
    if result.status == "BLOCKED":
        return write_preflight_receipt(result, request, output_root)
    checked = checked_evaluation(result, request, roots)
    request_id = sha256(canonical(request.model_dump(mode="json"))).hexdigest()
    original = None
    provenance: Literal["FIRST_LOCKED_OOS", "EXACT_REPLAY"]
    if replay_artifact is None:
        check_unconsumed(checked, registry)  # Before ANY comparator fit.
        comparators = freeze_comparators(checked, output_root / f".comparators-{request_id}")
        manifest = freeze_manifest(checked, comparators)
        provenance = "FIRST_LOCKED_OOS"
    else:
        original = load_evaluation(replay_artifact)
        if original.manifest.request != request:
            raise EvaluationError("LOCKED_OOS_ALREADY_CONSUMED")
        comparators = original.manifest.comparators
        comparator_root = replay_artifact.parent / f".comparators-{request_id}"
        for index, reference_comparator in enumerate(comparators.comparators):
            checked.roots.setdefault(
                reference_comparator.artifact.artifact_id,
                comparator_root / str(index) / "pipeline.joblib",
            )
            checked.roots.setdefault(
                reference_comparator.processing.artifact_id,
                comparator_root / str(index) / "processing.json",
            )
        manifest = freeze_manifest(checked, comparators)
        if manifest.model_dump(mode="json") != original.manifest.model_dump(mode="json"):
            raise EvaluationError("LOCKED_OOS_ALREADY_CONSUMED")
        provenance = "EXACT_REPLAY"
    with reserve_evaluation_destination(manifest, output_root):
        if original is None:
            receipt = unlock(
                manifest,
                registry,
                current_revision=current_revision,
                environment_checksum=environment_checksum,
                revision_clean=revision_clean,
            )
        else:
            receipt = authorize_replay(manifest, registry)
            if receipt != original.receipt:
                raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        return _execute_evaluation(
            request, checked, manifest, receipt, registry, output_root, original, provenance
        )


def _execute_evaluation(
    request: EvaluationRequest,
    checked: CheckedEvaluation,
    manifest: EvaluationManifest,
    receipt: LockedOOSReceipt,
    registry: Path,
    output_root: Path,
    original: EvaluationResult | None,
    provenance: Literal["FIRST_LOCKED_OOS", "EXACT_REPLAY"],
) -> Path:
    comparators = manifest.comparators
    predictions = paired_predictions(checked, manifest, receipt, registry, comparators)
    predictive = predictive_metrics(predictions, manifest)
    canonical_rows = read_oos(checked, manifest, receipt, registry)
    stress, matrix = run_stress(checked, manifest, receipt, registry, comparators, canonical_rows)
    ledgers: list[dict[str, Any]] = []
    daily_rows: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    economic: list[dict[str, Any]] = []
    omissions: list[dict[str, Any]] = []
    primary_economics: dict[int, dict[str, Any]] = {}
    reference_ids = {c.comparator_id for c in comparators.comparators}
    paths = sorted({p.path_id for p in predictions})
    for horizon in manifest.horizons:
        for path in paths:
            candidate = tuple(
                p
                for p in predictions
                if p.horizon_minutes == horizon
                and p.path_id == path
                and p.comparator_id == "candidate"
            )
            baseline = tuple(
                p.model_copy(update={"comparator_id": "baseline"})
                for p in predictions
                if p.horizon_minutes == horizon
                and p.path_id == path
                and p.comparator_id in reference_ids
            )
            # Reference outputs have one comparator ID per task/role. Their fused direction
            # record contains all reference tasks and becomes a single capital comparator.
            groups = {"candidate": candidate, "baseline": baseline}
            groups.update(
                {
                    c: tuple(
                        p
                        for p in predictions
                        if p.horizon_minutes == horizon
                        and p.path_id == path
                        and p.comparator_id == c
                    )
                    for c in (
                        "direction_only",
                        "return_only",
                        "diagnostic_primary",
                        "NO_PREDICTION",
                    )
                }
            )
            groups["primary_candidate"] = tuple(p for p in candidate if p.role == "PRIMARY")
            groups["primary_baseline"] = tuple(p for p in baseline if p.role == "PRIMARY")
            studies: dict[str, Any] = {}
            metrics_by_comparator = {}
            for comparator, selected in groups.items():
                if not selected:
                    continue
                inputs = authorized_replay_inputs(
                    checked,
                    manifest,
                    receipt,
                    registry,
                    selected,
                    path_id=path,
                    horizon_minutes=horizon,
                )
                policy = replay_policy(manifest, horizon)
                auth = replay_authorization(manifest, receipt, registry, inputs, policy)
                replay = simulate(inputs, policy, authorization=auth)
                study = event_study(inputs, policy, authorization=auth)
                studies[comparator] = study
                metrics = economic_metrics(inputs, replay, policy, manifest, authorization=auth)
                metrics.update(
                    horizon_minutes=horizon, path_id=path, comparator_id=comparator, base_cost=True
                )
                metrics_by_comparator[comparator] = metrics
                economic.append(metrics)
                ledgers.extend(
                    dict(r.model_dump(), comparator_id=comparator) for r in replay.ledger
                )
                omissions.extend(
                    dict(r.model_dump(mode="json"), comparator_id=comparator)
                    for r in replay.omissions
                )
                events.extend(dict(r.model_dump(), comparator_id=comparator) for r in study.events)
                by_date: dict[str, dict[str, float]] = defaultdict(
                    lambda: dict(cost=0.0, funding_pnl=0.0, turnover=0.0, exposure_seconds=0.0)
                )
                previous_ledger_times: dict[str, Any] = {}
                for row in replay.ledger:
                    if row.instrument in previous_ledger_times:
                        cursor = previous_ledger_times[row.instrument]
                        while cursor < row.event_time:
                            next_midnight = cursor.replace(
                                hour=0, minute=0, second=0, microsecond=0
                            ) + timedelta(days=1)
                            segment_end = min(next_midnight, row.event_time)
                            by_date[cursor.date().isoformat()]["exposure_seconds"] += (
                                abs(row.q_before) * (segment_end - cursor).total_seconds()
                            )
                            cursor = segment_end
                    previous_ledger_times[row.instrument] = row.event_time
                    date = min(row.event_time, inputs.fold.validation_end).date().isoformat()
                    if date not in metrics["daily_net_returns"]:
                        date = next(reversed(metrics["daily_net_returns"]))
                    by_date[date]["cost"] += row.cost
                    by_date[date]["funding_pnl"] += row.funding_pnl
                    by_date[date]["turnover"] += row.turnover
                equity = 1.0
                peak = 1.0
                for date, net in metrics["daily_net_returns"].items():
                    equity += net if net is not None else 0.0
                    peak = max(peak, equity)
                    daily_rows.append(
                        dict(
                            horizon_minutes=horizon,
                            path_id=path,
                            comparator_id=comparator,
                            date=date,
                            net_pnl=net,
                            equity=equity if net is not None else None,
                            drawdown=peak - equity if net is not None else None,
                            **by_date[date],
                        )
                    )
            if path != "natural":
                continue
            primary = metrics_by_comparator.get("primary_candidate", {})
            reference = metrics_by_comparator.get("primary_baseline", {})
            primary["baseline_net_pnl"] = reference.get("net_pnl")
            primary["mandatory_slices"] = []
            required = [("instrument", i) for i in manifest.universe]
            required += [("period", p.period_id) for p in request.slices.periods]
            required += [("market_bucket", b.bucket_id) for b in request.slices.market_buckets]
            direction = [p for p in candidate if p.task == "direction" and p.role == "PRIMARY"]
            ref_direction = [p for p in baseline if p.task == "direction" and p.role == "PRIMARY"]
            for dimension, value in required:
                attr = "period_id" if dimension == "period" else dimension
                selected_ids = {p.base_example_id for p in direction if getattr(p, attr) == value}
                reference_ids_slice = {
                    p.base_example_id for p in ref_direction if getattr(p, attr) == value
                }
                selected_keys = {
                    (p.decision_time, p.symbol)
                    for p in direction
                    if p.base_example_id in selected_ids
                }
                reference_keys = {
                    (p.decision_time, p.symbol)
                    for p in ref_direction
                    if p.base_example_id in reference_ids_slice
                }
                candidate_events = (
                    studies["primary_candidate"].events if "primary_candidate" in studies else ()
                )
                baseline_events = (
                    studies["primary_baseline"].events if "primary_baseline" in studies else ()
                )
                actual = [
                    e
                    for e in candidate_events
                    if (e.decision_time, e.instrument) in selected_keys and e.net_return is not None
                ]
                refs = [
                    e
                    for e in baseline_events
                    if (e.decision_time, e.instrument) in reference_keys
                    and e.net_return is not None
                ]
                a = sum(e.net_return for e in actual)
                b = sum(e.net_return for e in refs)
                support = (
                    len(actual) >= request.gates.min_slice_examples
                    and len(refs) == len(actual)
                    and {(e.decision_time, e.instrument) for e in actual}
                    == {(e.decision_time, e.instrument) for e in refs}
                )
                primary["mandatory_slices"].append(
                    dict(
                        dimension=dimension,
                        value=value,
                        status="PASS" if support else "INSUFFICIENT_SLICE_SUPPORT",
                        examples=len(actual),
                        degradation=max(0.0, (b - a) / max(abs(b), request.gates.replay_tolerance))
                        if support
                        else None,
                    )
                )
            candidate_daily, baseline_daily = (
                primary.get("daily_net_returns", {}),
                reference.get("daily_net_returns", {}),
            )
            deltas = tuple(
                candidate_daily[date] - baseline_daily[date]
                for date in candidate_daily
                if candidate_daily[date] is not None and baseline_daily.get(date) is not None
            )
            primary["paired_daily_uncertainty"] = block_bootstrap(deltas, request.gates)
            primary_economics[horizon] = primary
    gate_conditions = [r for r in matrix.to_pylist() if r["comparator_id"] == "candidate"]
    decisions: dict[str, Any] = dict(
        horizons=[
            gate_horizon(
                manifest, h, predictive, primary_economics.get(h, {}), gate_conditions, stress
            )
            for h in manifest.horizons
        ],
        economic=economic,
        production_promotion=False,
        evaluation_scope="LOCKED_OOS",
        live_fill_evidence="UNAVAILABLE",
    )
    tables = dict(
        oos_predictions=table_from_rows([p.model_dump() for p in predictions]),
        predictive_metrics=predictive,
        event_study_metrics=table_from_rows(events),
        backtest_ledger=table_from_rows(ledgers),
        equity_daily=table_from_rows(daily_rows),
        contracted_degradation_comparison=matrix,
        stress_results=stress,
    )
    evaluated = EvaluationResult(
        manifest=manifest,
        receipt=receipt,
        tables=tables,
        decisions=decisions,
        omissions=tuple(omissions),
        provenance=provenance,
        original_receipt_id=receipt.receipt_id,
    )
    if original is not None:
        tolerance = request.gates.replay_tolerance
        if not _same(
            evaluated.model_dump(mode="json", include={"decisions", "omissions"}),
            original.model_dump(mode="json", include={"decisions", "omissions"}),
            tolerance,
        ) or any(
            not _same(tables[n].to_pylist(), original.tables[n].to_pylist(), tolerance)
            for n in tables
        ):
            raise EvaluationError("ACCOUNTING_RECONCILIATION_FAILED")
    return write_evaluation(evaluated, output_root)
