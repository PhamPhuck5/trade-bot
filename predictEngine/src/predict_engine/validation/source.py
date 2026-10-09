"""Receipt-authorized OOS scanning and shared-accounting capabilities."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import timedelta
from hashlib import sha256
from math import isfinite
from pathlib import Path
from typing import Any, Literal, cast

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.dataset as ds  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.dataset import verify_dataset
from predict_engine.simulation.contracts import (
    EvaluationLineage,
    ExecutionBar,
    FundingCoverage,
    FundingEvent,
    LockedReplayWindow,
    PolicyConfig,
    PredictionEvent,
    ReplayAuthorization,
    ReplayInputs,
    SimulationError,
)
from predict_engine.validation.contracts import (
    ArtifactRef,
    CheckedEvaluation,
    EvaluationError,
    EvaluationManifest,
    EvaluationPrediction,
    LockedOOSReceipt,
)
from predict_engine.validation.lifecycle import verify_receipt
from predict_engine.validation.preflight import _Files


def _digest(value: Any) -> str:
    return sha256(_json_bytes(value.model_dump(mode="json"))).hexdigest()


def _manifest_path(manifest: EvaluationManifest, ref: ArtifactRef) -> Path:
    matches = [path for item, path in manifest._provenance.files if item == ref]
    if len(matches) != 1:
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    return cast(Path, matches[0])


def frozen_policy(manifest: EvaluationManifest, horizon_minutes: int) -> PolicyConfig:
    (evidence,) = [e for e in manifest.horizon_evidence if e.horizon_minutes == horizon_minutes]
    value = json.loads(_manifest_path(manifest, evidence.policy).read_bytes())
    return PolicyConfig(config=value["config"], **value["selected_policy"])


def replay_policy(
    manifest: EvaluationManifest, horizon_minutes: int, *, scenario_id: str | None = None
) -> PolicyConfig:
    policy = frozen_policy(manifest, horizon_minutes)
    if scenario_id is None:
        return policy
    matches = [s for s in manifest.request.stress.scenarios if s.scenario_id == scenario_id]
    if len(matches) != 1:
        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
    scenario = matches[0]
    changes: dict[str, Any] = {}
    if scenario.kind == "cost":
        if scenario.cost_multiplier is None:
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        changes["round_trip_cost_bps"] = (
            policy.config.round_trip_cost_bps * scenario.cost_multiplier
        )
    elif scenario.kind == "delay":
        changes["execution_delay_minutes"] = scenario.delay_minutes
    elif scenario.kind == "funding":
        if scenario.funding_mode == "present" and manifest.request.funding_artifact is None:
            raise EvaluationError("FUNDING_DATA_UNAVAILABLE")
        changes["funding_required"] = True
    elif scenario.kind == "failure" and scenario.failure_code == "FUNDING_DATA_UNAVAILABLE":
        changes["funding_required"] = True
    # Raw/failure scenarios preserve every policy control.
    return PolicyConfig(config=policy.config.model_copy(update=changes), threshold=policy.threshold)


@dataclass(frozen=True)
class _SourceProof:
    evaluation_id: str
    receipt_id: str
    input_digest: str
    scenario_id: str | None


@dataclass(frozen=True)
class _ReplayProof:
    manifest: EvaluationManifest
    receipt: LockedOOSReceipt
    registry: Path
    input_digest: str
    policy_digest: str

    def verify(self, inputs: ReplayInputs, policy: object | None) -> None:
        try:
            verify_receipt(self.manifest, self.receipt, self.registry)
            if _digest(inputs) != self.input_digest:
                raise ValueError
            if policy is not None and (
                not isinstance(policy, PolicyConfig) or _digest(policy) != self.policy_digest
            ):
                raise ValueError
        except (ValueError, OSError) as exc:
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED") from exc


def replay_authorization(
    manifest: EvaluationManifest,
    receipt: LockedOOSReceipt,
    registry: Path,
    inputs: ReplayInputs,
    policy: PolicyConfig,
    *,
    scenario_id: str | None = None,
) -> ReplayAuthorization:
    """Private proof binds actual rows/window/source/receipt and immutable selected policy."""
    verify_receipt(manifest, receipt, registry)
    fold, lineage = inputs.fold, inputs.lineage
    source_proof = inputs._source_proof
    if (
        not isinstance(source_proof, _SourceProof)
        or source_proof.input_digest != _digest(inputs)
        or source_proof.evaluation_id != manifest.evaluation_id
        or source_proof.receipt_id != receipt.receipt_id
        or source_proof.scenario_id != scenario_id
    ):
        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
    if (
        not isinstance(fold, LockedReplayWindow)
        or not isinstance(lineage, EvaluationLineage)
        or fold.evaluation_id != manifest.evaluation_id
        or (fold.start, fold.end) != (manifest.locked_oos.start, manifest.locked_oos.end)
        or lineage.evaluation_id != manifest.evaluation_id
        or lineage.receipt_id != receipt.receipt_id
        or lineage.dataset_id != manifest.request.dataset.artifact_id
        or lineage.dataset_sha256 != manifest.request.dataset.sha256
        or inputs.universe != manifest.universe
        or inputs.horizon_minutes not in manifest.horizons
        or policy != replay_policy(manifest, inputs.horizon_minutes, scenario_id=scenario_id)
        or lineage.policy_sha256
        != next(
            e.policy.sha256
            for e in manifest.horizon_evidence
            if e.horizon_minutes == inputs.horizon_minutes
        )
    ):
        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
    auth = ReplayAuthorization(evaluation_id=manifest.evaluation_id, receipt_id=receipt.receipt_id)
    auth._proof = _ReplayProof(manifest, receipt, registry, _digest(inputs), _digest(policy))
    return auth


def read_oos(
    checked: CheckedEvaluation,
    manifest: EvaluationManifest,
    receipt: LockedOOSReceipt,
    registry: Path,
) -> Any:
    """Verify before constructing a bounded Arrow scanner; validate bounded batches only."""
    verify_receipt(manifest, receipt, registry)
    if checked.request != manifest.request:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    path = _Files(checked.roots).ref(manifest.request.dataset, "manifest.json")
    if path != _manifest_path(manifest, manifest.request.dataset):
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    ref = verify_dataset(path.parent)
    start, end = manifest.locked_oos.start, manifest.locked_oos.end
    predicate = (ds.field("decision_time") >= start) & (ds.field("decision_time") < end)
    scanner = ds.dataset(ref.root / "dataset.parquet", format="parquet").scanner(
        filter=predicate, use_threads=False, batch_size=4096
    )
    batches: list[Any] = []
    seen: set[tuple[str, str]] = set()
    outcomes: dict[str, tuple[Any, ...]] = {}
    strict = (
        "exchange",
        "market_type",
        "symbol",
        "decision_time",
        "horizon_minutes",
        "label_end_time",
        "target_direction",
        "target_forward_return",
        "target_realized_risk",
        "entry_price",
        "exit_price",
    )
    for batch in scanner.to_batches():
        for row in batch.to_pylist():
            key = row["base_example_id"], row["feature_variant_id"]
            time, horizon = row["decision_time"], row["horizon_minutes"]
            if key in seen or any(row[k] is None for k in strict):
                raise EvaluationError("OOS_OUTCOME_INVALID")
            seen.add(key)
            if (
                not start <= time < end
                or time.second
                or time.microsecond
                or horizon not in manifest.horizons
                or row["symbol"] not in manifest.universe
                or row["label_end_time"] != time + timedelta(minutes=horizon + 1)
                or row["anchor_time"] is None
                or row["anchor_time"] > time
                or row["execution_proxy"] != ref.manifest.execution_proxy
                or row["feature_set_version"] != ref.manifest.feature_set_version
                or row["variant_kind"] not in ("original", "natural_gap", "simulated_gap")
                or (row["variant_kind"] == "simulated_gap")
                != (row["missingness_scenario_id"] is not None)
                or row["target_direction"] not in ("down", "flat", "up")
                or not all(
                    isfinite(float(row[k]))
                    for k in (
                        "target_forward_return",
                        "target_realized_risk",
                        "entry_price",
                        "exit_price",
                    )
                )
                or float(row["entry_price"]) <= 0
                or float(row["exit_price"]) <= 0
                or row["target_realized_risk"] < 0
                or (
                    "sample_weight" in row
                    and (not isfinite(row["sample_weight"]) or row["sample_weight"] <= 0)
                )
            ):
                raise EvaluationError("OOS_OUTCOME_INVALID")
            outcome = tuple(row[k] for k in strict)
            previous = outcomes.setdefault(row["base_example_id"], outcome)
            if previous != outcome:
                raise EvaluationError("PAIRED_OUTCOME_MISMATCH")
        batches.append(batch)
    return pa.Table.from_batches(batches, schema=scanner.projected_schema)


def _funding_oos(
    manifest: EvaluationManifest, receipt: LockedOOSReceipt, registry: Path
) -> tuple[tuple[FundingEvent, ...], tuple[FundingCoverage, ...]]:
    verify_receipt(manifest, receipt, registry)
    ref = manifest.request.funding_artifact
    if ref is None:
        return (), ()
    root = _manifest_path(manifest, ref).parent
    start, end = manifest.locked_oos.start, manifest.locked_oos.end
    events = ds.dataset(root / "events.parquet", format="parquet").to_table(
        filter=(ds.field("event_time") >= start) & (ds.field("event_time") < end), use_threads=False
    )
    coverage = ds.dataset(root / "coverage.parquet", format="parquet").to_table(
        filter=(ds.field("start") < end) & (ds.field("end") > start), use_threads=False
    )
    payments = tuple(
        FundingEvent.model_validate(r)
        for b in events.to_batches(max_chunksize=4096)
        for r in b.to_pylist()
    )
    spans = []
    for batch in coverage.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            count = sum(
                f.instrument == row["instrument"] and row["start"] <= f.event_time < row["end"]
                for f in payments
            )
            if row["start"] >= start and row["end"] <= end and count != row.pop("event_count"):
                raise EvaluationError("FUNDING_DATA_UNAVAILABLE")
            row.pop("event_count", None)
            row.update(start=max(start, row["start"]), end=min(end, row["end"]))
            spans.append(FundingCoverage.model_validate(row))
    return payments, tuple(spans)


def capital_directions(
    predictions: tuple[EvaluationPrediction, ...],
) -> tuple[EvaluationPrediction, ...]:
    grouped: dict[tuple[Any, ...], list[EvaluationPrediction]] = {}
    for p in predictions:
        if p.task == "direction":
            grouped.setdefault((p.decision_time, p.symbol), []).append(p)
    result = []
    for group in grouped.values():
        if len(group) == 1:
            result.append(group[0])
            continue
        if len(
            {(p.base_example_id, p.feature_variant_id, p.path_id, p.comparator_id) for p in group}
        ) != 1 or any(
            p.prediction_status != "NO_PREDICTION"
            or p.fused_score is not None
            or p.signal_status != "NO_PREDICTION"
            for p in group
        ):
            raise EvaluationError("REPLAY_PATH_MIXED")
        result.append(
            group[0].model_copy(
                update={
                    "role": "UNAVAILABLE",
                    "reasons": tuple(sorted({r for p in group for r in p.reasons})),
                }
            )
        )
    return tuple(sorted(result, key=lambda p: (p.decision_time, p.symbol)))


def authorized_replay_inputs(
    checked: CheckedEvaluation,
    manifest: EvaluationManifest,
    receipt: LockedOOSReceipt,
    registry: Path,
    predictions: tuple[EvaluationPrediction, ...],
    *,
    path_id: str,
    horizon_minutes: int,
    scenario_id: str | None = None,
) -> ReplayInputs:
    rows = read_oos(checked, manifest, receipt, registry)
    if horizon_minutes not in manifest.horizons:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    start, end = manifest.locked_oos.start, manifest.locked_oos.end
    bars: dict[tuple[Any, str], ExecutionBar] = {}
    for batch in rows.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            for time, price in (
                (row["decision_time"], row["entry_price"]),
                (row["label_end_time"] - timedelta(minutes=1), row["exit_price"]),
            ):
                if start <= time < end:
                    bar = ExecutionBar(
                        instrument=row["symbol"],
                        bar_start=time,
                        available_time=time + timedelta(minutes=1),
                        vwap=float(price),
                    )
                    key = time, row["symbol"]
                    if key in bars and bars[key] != bar:
                        raise EvaluationError("EXECUTION_PRICE_CONFLICT")
                    bars[key] = bar
    observed: dict[tuple[str, int], dict[str, Any]] = {}
    observed_variants: set[tuple[str, str, int]] = set()
    for batch in rows.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            observed[row["base_example_id"], row["horizon_minutes"]] = row
            observed_variants.add(
                (row["base_example_id"], row["feature_variant_id"], row["horizon_minutes"])
            )
    for prediction in predictions:
        if prediction.horizon_minutes != horizon_minutes or prediction.path_id != path_id:
            continue
        row = observed.get((prediction.base_example_id, prediction.horizon_minutes))
        if (
            row is None
            or (
                scenario_id is None
                and (
                    prediction.base_example_id,
                    prediction.feature_variant_id,
                    prediction.horizon_minutes,
                )
                not in observed_variants
            )
            or any(
                getattr(prediction, name) != row[name]
                for name in ("exchange", "market_type", "symbol", "decision_time", "label_end_time")
            )
            or prediction.available_time > prediction.decision_time
            or (
                prediction.task == "direction"
                and prediction.target_direction != row["target_direction"]
            )
            or (
                prediction.task != "direction"
                and prediction.target_value != row[f"target_{prediction.task}"]
            )
        ):
            raise EvaluationError("PAIRED_OUTCOME_MISMATCH")
    selected = [
        p
        for p in predictions
        if p.horizon_minutes == horizon_minutes and p.path_id == path_id and p.task == "direction"
    ]
    if len({(p.comparator_id) for p in selected}) > 1:
        raise EvaluationError("REPLAY_PATH_MIXED")
    selected = list(capital_directions(tuple(selected)))
    events = tuple(
        PredictionEvent(
            decision_time=p.decision_time,
            available_time=p.available_time,
            fold_id=manifest.locked_oos.period_id,
            instrument=p.symbol,
            market_type=p.market_type,
            horizon_minutes=horizon_minutes,
            path_id=path_id,
            role=p.role.lower(),
            status=p.signal_status,
            fused_score=p.fused_score,
            condition=p.condition,
            warnings=p.reasons,
            base_example_id=p.base_example_id,
            variant_id=p.feature_variant_id,
            quality_tier=p.quality_tier,
            gap_profile=p.gap_profile,
            market_bucket=p.market_bucket,
        )
        for p in sorted(selected, key=lambda p: (p.decision_time, p.symbol))
    )
    policy = replay_policy(manifest, horizon_minutes, scenario_id=scenario_id)
    funding, coverage = _funding_oos(manifest, receipt, registry)
    funding_status: Literal[
        "OBSERVED", "MISSING_REQUIRED", "ABSENT_OPTIONAL", "INTENTIONALLY_SUPPRESSED_REQUIRED"
    ] = (
        "OBSERVED"
        if manifest.request.funding_artifact
        else "MISSING_REQUIRED"
        if policy.config.funding_required
        else "ABSENT_OPTIONAL"
    )
    if scenario_id is not None:
        (scenario,) = [s for s in manifest.request.stress.scenarios if s.scenario_id == scenario_id]
        if scenario.kind == "funding" and scenario.funding_mode == "required_missing":
            funding, coverage = (), ()
            funding_status = "INTENTIONALLY_SUPPRESSED_REQUIRED"
        elif scenario.kind == "failure":
            failure_at = start + (end - start) / 2
            if scenario.failure_code == "EXECUTION_PRICE_MISSING":
                bars = {key: bar for key, bar in bars.items() if bar.bar_start < failure_at}
            elif scenario.failure_code == "FUNDING_DATA_UNAVAILABLE":
                funding = tuple(f for f in funding if f.event_time < failure_at)
                coverage = tuple(
                    c.model_copy(update={"end": min(c.end, failure_at)})
                    for c in coverage
                    if c.start < failure_at
                )
                funding_status = "INTENTIONALLY_SUPPRESSED_REQUIRED"
    (evidence,) = [e for e in manifest.horizon_evidence if e.horizon_minutes == horizon_minutes]
    lineage = EvaluationLineage(
        evaluation_id=manifest.evaluation_id,
        dataset_id=manifest.request.dataset.artifact_id,
        dataset_sha256=manifest.request.dataset.sha256,
        receipt_id=receipt.receipt_id,
        policy_sha256=evidence.policy.sha256,
        scenario_id=scenario_id,
        funding_status=funding_status,
        funding_artifact_id=manifest.request.funding_artifact.artifact_id
        if manifest.request.funding_artifact
        else None,
        funding_artifact_sha256=manifest.request.funding_artifact.sha256
        if manifest.request.funding_artifact
        else None,
    )
    inputs = ReplayInputs(
        fold=LockedReplayWindow(
            fold_id=manifest.locked_oos.period_id,
            evaluation_id=manifest.evaluation_id,
            start=start,
            end=end,
        ),
        horizon_minutes=horizon_minutes,
        path_id=path_id,
        universe=manifest.universe,
        predictions=events,
        bars=tuple(bars[key] for key in sorted(bars)),
        funding=funding,
        funding_coverage=coverage,
        lineage=lineage,
    )
    from predict_engine.simulation.inputs import validate_inputs

    inputs._source_proof = _SourceProof(
        manifest.evaluation_id, receipt.receipt_id, _digest(inputs), scenario_id
    )
    policy = replay_policy(manifest, horizon_minutes, scenario_id=scenario_id)
    auth = replay_authorization(
        manifest, receipt, registry, inputs, policy, scenario_id=scenario_id
    )
    validate_inputs(inputs, authorization=auth)
    return inputs
