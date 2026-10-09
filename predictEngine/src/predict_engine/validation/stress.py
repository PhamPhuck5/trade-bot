from __future__ import annotations

import json
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from math import isnan
from pathlib import Path
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]

from predict_engine.data.contracts import (
    CoverageState,
    DataGap,
    InstrumentKey,
    MarketDataBatch,
    MarketRecord,
)
from predict_engine.features.contracts import FeatureSetConfig
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import (
    PointInTimeView,
    StoredRecord,
    available_at,
    record_time,
)
from predict_engine.models.bundles import LoadedHorizon
from predict_engine.validation.contracts import (
    ArtifactRef,
    CheckedEvaluation,
    EvaluationError,
    EvaluationManifest,
    EvaluationPrediction,
    FrozenComparatorSet,
    LockedOOSReceipt,
    RawOOSAuthorization,
    StressScenario,
)
from predict_engine.validation.preflight import _family_map, _Files


class _FailingBooster:
    def predict(self, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("injected_primary_inference_exception")


class _UnsafeAnomalyHorizon(LoadedHorizon):
    def predict(self, rows: Any, role: str) -> dict[str, Any]:
        from predict_engine.models.fusion import fuse

        output = super().predict(rows, role)
        output["anomaly"] = dict(output["anomaly"], anomaly_state=["UNSAFE"] * rows.num_rows)
        tasks = output["tasks"]
        output["fusion"] = [
            fuse(
                tuple(
                    tasks["direction"][name][i].as_py()
                    for name in ("prob_down", "prob_flat", "prob_up")
                ),
                tasks["forward_return"]["evaluated_prediction"][i].as_py(),
                tasks["realized_risk"]["evaluated_prediction"][i].as_py(),
                "UNSAFE",
                self.manifest["fusion"][role],
            )
            for i in range(rows.num_rows)
        ]
        return output


def inject_native_failure(
    loaded: LoadedHorizon, rows: Any, manifest: EvaluationManifest, code: str
) -> tuple[tuple[EvaluationPrediction, ...], dict[str, Any]]:
    from predict_engine.models.bundles import load_horizon
    from predict_engine.validation.predictions import _record, predict_candidate

    evidence: dict[str, Any] = dict(
        observed=False,
        observed_code=None,
        boundary_calls=0,
        injection_method="nonmutating_native_boundary_v1",
    )
    changed = loaded
    inputs = rows
    try:
        if code == "ARTIFACT_FAILURE":
            evidence["boundary_calls"] += 1
            load_horizon(Path.cwd() / f".missing-injected-artifact-{manifest.evaluation_id}")
        elif code == "MODEL_FAILURE":
            models = {t: dict(roles) for t, roles in loaded.models.items()}
            models["direction"]["PRIMARY"] = replace(
                models["direction"]["PRIMARY"], booster=_FailingBooster()
            )
            changed = replace(loaded, models=models)
        elif code == "SCHEMA_FAILURE":
            inputs = rows.drop(
                [loaded.models["direction"]["PRIMARY"].contract.predictor_columns[0]]
            )
        elif code == "FUSION_UNAVAILABLE":
            changed = replace(
                loaded, models={t: r for t, r in loaded.models.items() if t != "realized_risk"}
            )
        elif code == "ANOMALY_GATE_BLOCKED":
            changed = _UnsafeAnomalyHorizon(
                loaded.manifest, loaded.models, loaded.metadata, loaded.gates
            )
        else:
            raise EvaluationError("EVALUATION_MANIFEST_INVALID")
        evidence["boundary_calls"] += 1
        predicted = predict_candidate(changed, inputs, manifest)
    except (RuntimeError, ValueError, KeyError, OSError) as exc:
        if code not in {
            "MODEL_FAILURE",
            "ARTIFACT_FAILURE",
            "SCHEMA_FAILURE",
            "FUSION_UNAVAILABLE",
        }:
            raise
        evidence.update(observed=True, observed_code=code, exception_type=type(exc).__name__)
        denied = tuple(
            _record(
                row,
                manifest,
                task,
                "UNAVAILABLE",
                "candidate",
                (),
                reasons=(code, "FAILURE_INJECTION_OBSERVED"),
            )
            for batch in rows.to_batches(max_chunksize=4096)
            for row in batch.to_pylist()
            for task in ("direction", "forward_return", "realized_risk")
        )
        return denied, evidence
    if code == "ANOMALY_GATE_BLOCKED":
        blocked = [p for p in predicted if p.prediction_status == "AVAILABLE"]
        evidence.update(
            observed=bool(blocked)
            and all(
                p.anomaly_state == "UNSAFE" and p.signal_status == "ANOMALY_GATE_BLOCKED"
                for p in blocked
            ),
            observed_code=code,
        )
    return predicted, evidence


def stress_verdict(
    scenario: StressScenario,
    metrics: dict[str, Any],
    baseline_net: float | None,
    manifest: EvaluationManifest,
    injection: dict[str, Any],
) -> dict[str, Any]:
    net = metrics.get("net_pnl")
    expected = (
        scenario.failure_code
        if scenario.kind == "failure"
        else "FUNDING_DATA_UNAVAILABLE"
        if scenario.kind == "funding" and scenario.funding_mode == "required_missing"
        else None
    )
    if expected is not None:
        absence = expected in {"FUNDING_DATA_UNAVAILABLE", "EXECUTION_PRICE_MISSING"}
        observed = (
            bool(metrics.get("failure_reason_counts", {}).get(expected))
            if absence
            else injection.get("observed") is True
            and injection.get("observed_code") == expected
            and injection.get("boundary_calls", 0) > 0
        )
        safe = (
            (net is None and metrics.get("economic_complete") is False)
            if absence
            else metrics.get("failure_no_new_exposure") is True
        )
        return dict(
            status="PASS" if observed and safe else "OOS_INCONCLUSIVE",
            check_kind="EXPECTED_UNAVAILABLE" if absence else "EXPECTED_FAILURE",
            observed_code=expected if observed else None,
            failure_observed=observed,
            safety_pass=bool(observed and safe),
            net_pnl=net,
            degradation=None,
            injection_method=injection.get(
                "injection_method", "shared_accounting_input_suppression_v1"
            ),
        )
    degradation = (
        max(0.0, (baseline_net - net) / abs(baseline_net))
        if baseline_net is not None and baseline_net != 0 and net is not None
        else None
    )
    return dict(
        status="PASS"
        if degradation is not None and degradation <= manifest.request.gates.max_stress_degradation
        else "STRESS_LIMIT_EXCEEDED"
        if degradation is not None
        else "OOS_INCONCLUSIVE",
        check_kind="ECONOMIC_DEGRADATION",
        observed_code=None,
        failure_observed=False,
        safety_pass=None,
        net_pnl=net,
        degradation=degradation,
        injection_method=None,
    )


@dataclass(frozen=True)
class _RawProof:
    checked: CheckedEvaluation
    manifest: EvaluationManifest
    receipt: LockedOOSReceipt
    registry: Path


def authorize_raw_snapshot(
    checked: CheckedEvaluation,
    manifest: EvaluationManifest,
    receipt: LockedOOSReceipt,
    registry: Path,
) -> RawOOSAuthorization:
    from predict_engine.validation.lifecycle import verify_receipt

    verify_receipt(manifest, receipt, registry)
    if checked.request != manifest.request:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    authorization = RawOOSAuthorization(
        evaluation_id=manifest.evaluation_id, receipt_id=receipt.receipt_id
    )
    authorization._proof = _RawProof(checked, manifest, receipt, registry)
    return authorization


def _raw_proof(
    authorization: RawOOSAuthorization | None, manifest: EvaluationManifest
) -> _RawProof:
    from predict_engine.validation.lifecycle import verify_receipt

    if authorization is None or not isinstance(authorization._proof, _RawProof):
        raise EvaluationError("LOCKED_OOS_ACCESS_DENIED")
    proof = authorization._proof
    if (
        authorization.evaluation_id != manifest.evaluation_id
        or authorization.receipt_id != proof.receipt.receipt_id
        or manifest.model_dump(mode="json") != proof.manifest.model_dump(mode="json")
    ):
        raise EvaluationError("LOCKED_OOS_ACCESS_DENIED")
    verify_receipt(proof.manifest, proof.receipt, proof.registry)
    return proof


def load_raw_snapshot(
    ref: ArtifactRef,
    roots: dict[str, Path],
    manifest: EvaluationManifest,
    *,
    authorization: RawOOSAuthorization | None = None,
) -> tuple[MarketDataBatch, ...]:
    proof = _raw_proof(authorization, manifest)
    files = _Files(roots)
    from predict_engine.validation.source import _manifest_path

    if ref != manifest.request.raw_snapshot or files.ref(ref, "manifest.json") != _manifest_path(
        proof.manifest, ref
    ):
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    envelope = json.loads(_manifest_path(proof.manifest, ref).read_bytes())

    dataset_id = json.loads(_manifest_path(proof.manifest, manifest.request.dataset).read_bytes())[
        "dataset_id"
    ]
    if (
        envelope["snapshot_id"] != ref.artifact_id
        or envelope["dataset_id"] != dataset_id
        or envelope["schema_version"] != 1
    ):
        raise EvaluationError("RAW_STRESS_INPUT_UNAVAILABLE")
    result = []
    for item in envelope["batches"]:
        batch_ref = ArtifactRef.model_validate(item["artifact"])
        if files.ref(batch_ref) != _manifest_path(proof.manifest, batch_ref):
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        for line in files.ref(batch_ref).read_text(encoding="utf-8").splitlines():
            batch = MarketDataBatch.model_validate_json(line)
            instrument = ":".join(
                (batch.instrument.exchange, batch.instrument.market_type, batch.instrument.symbol)
            )
            if (
                instrument != item["instrument"]
                or batch.data_type != item["data_type"]
                or batch.next_cursor is not None
            ):
                raise EvaluationError("RAW_STRESS_INPUT_UNAVAILABLE")
            for record in batch.records:
                stamp = record_time(record)
                if (
                    not datetime.fromisoformat(envelope["start"])
                    <= stamp
                    < datetime.fromisoformat(envelope["end"])
                ):
                    raise EvaluationError("RAW_STRESS_INPUT_UNAVAILABLE")
            result.append(batch)
    if not result:
        raise EvaluationError("RAW_STRESS_INPUT_UNAVAILABLE")
    return tuple(result)


def transform_observations(
    batches: tuple[MarketDataBatch, ...], scenario: StressScenario, as_of: datetime
) -> tuple[MarketDataBatch, ...]:
    if as_of.tzinfo is None or scenario.kind not in {"hide", "stale", "partial", "burst"}:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    cutoff = as_of - timedelta(minutes=scenario.burst_minutes or 1)
    result = []
    for batch in batches:
        available = [
            r
            for r in batch.records
            if available_at(
                StoredRecord(
                    batch.instrument,
                    batch.input_source,
                    batch.coverage,
                    batch.source_cutoff,
                    batch.gaps,
                    r,
                )
            )
            <= as_of
            and record_time(r) <= as_of
        ]
        if batch.data_type.value not in scenario.raw_kinds:
            result.append(batch.model_copy(update={"records": tuple(available)}))
            continue
        retained: list[MarketRecord] = []
        removed: list[MarketRecord] = []
        for i, record in enumerate(available):
            mask = scenario.kind == "hide" or (
                record_time(record) >= cutoff if scenario.kind in {"stale", "burst"} else i % 2 == 0
            )
            (removed if mask else retained).append(record)
        gaps = batch.gaps
        if removed:
            gaps += (
                DataGap(
                    start=min(record_time(r) for r in removed),
                    end=as_of,
                    reason=f"simulated:{scenario.scenario_id}",
                ),
            )
        result.append(
            batch.model_copy(
                update=dict(
                    records=tuple(retained),
                    gaps=gaps,
                    coverage=CoverageState.PARTIAL if removed else batch.coverage,
                )
            )
        )
    return tuple(result)


def rebuild_stress_rows(
    batches: tuple[MarketDataBatch, ...],
    base_rows: Any,
    scenario: StressScenario,
    manifest: EvaluationManifest,
    *,
    authorization: RawOOSAuthorization | None = None,
) -> Any:
    proof = _raw_proof(authorization, manifest)
    if scenario not in manifest.request.stress.scenarios or manifest.request.raw_snapshot is None:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    expected = load_raw_snapshot(
        manifest.request.raw_snapshot,
        proof.checked.roots,
        proof.manifest,
        authorization=authorization,
    )
    if batches != expected:
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    from predict_engine.validation.source import _manifest_path, read_oos

    observed = read_oos(proof.checked, proof.manifest, proof.receipt, proof.registry)
    identities = {
        (r["base_example_id"], r["horizon_minutes"]): r
        for b in observed.to_batches(max_chunksize=4096)
        for r in b.to_pylist()
    }
    strict = (
        "exchange",
        "market_type",
        "symbol",
        "decision_time",
        "label_end_time",
        "target_direction",
        "target_forward_return",
        "target_realized_risk",
        "entry_price",
        "exit_price",
    )
    templates: dict[tuple[Any, ...], dict[str, Any]] = {}
    for batch in base_rows.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            key = row["base_example_id"], row["horizon_minutes"]
            if key not in identities or any(row[n] != identities[key][n] for n in strict):
                raise EvaluationError("PAIRED_OUTCOME_MISMATCH")
            if row["variant_kind"] == "simulated_gap":
                continue
            prior = templates.get(key)
            if prior is None or (row["variant_kind"] != "original", row["feature_variant_id"]) < (
                prior["variant_kind"] != "original",
                prior["feature_variant_id"],
            ):
                templates[key] = row

    selected = (
        pa.Table.from_pylist(list(templates.values()), schema=base_rows.schema)
        if templates
        else base_rows.slice(0)
    )
    envelope = json.loads(
        _manifest_path(proof.manifest, manifest.request.raw_snapshot).read_bytes()
    )
    config = FeatureSetConfig.model_validate(envelope["feature_config"])
    return _rebuild_rows(batches, selected, scenario, config)


def _rebuild_rows(
    batches: tuple[MarketDataBatch, ...],
    base_rows: Any,
    scenario: StressScenario,
    config: FeatureSetConfig,
) -> Any:
    indexed = [(batch, sorted(batch.records, key=record_time)) for batch in batches]
    indexed_times = [tuple(record_time(r) for r in rows) for _, rows in indexed]
    feature_cache: dict[tuple[Any, ...], Any] = {}
    records = []
    for batch in base_rows.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            instrument = InstrumentKey(
                exchange=row["exchange"], market_type=row["market_type"], symbol=row["symbol"]
            )
            cache_key = (
                instrument.exchange,
                instrument.market_type,
                instrument.symbol,
                row["decision_time"],
            )
            if cache_key not in feature_cache:
                recent = []
                start = row["decision_time"] - timedelta(
                    minutes=config.maximum_lookback_minutes + 1
                )
                for (batch, rows), times in zip(indexed, indexed_times, strict=True):
                    recent.append(
                        batch.model_copy(
                            update={
                                "records": tuple(
                                    rows[
                                        (
                                            0
                                            if batch.data_type.value in {"funding", "open_interest"}
                                            else bisect_left(times, start)
                                        ) : bisect_right(times, row["decision_time"])
                                    ]
                                )
                            }
                        )
                    )
                view = PointInTimeView()
                for raw in transform_observations(tuple(recent), scenario, row["decision_time"]):
                    view.ingest(raw)
                feature_cache[cache_key] = FeaturePipeline(config).build(
                    view, instrument, row["decision_time"]
                )
            feature = feature_cache[cache_key]
            rebuilt = {
                k: v
                for k, v in row.items()
                if not k.startswith(("f__", "m__", "a__", "c__", "sq__", "fc__"))
            }
            rebuilt.update(
                path_id=scenario.scenario_id,
                variant_kind="simulated_gap",
                feature_variant_id=f"{row['feature_variant_id']}-{scenario.scenario_id}",
                missingness_scenario_id=scenario.scenario_id,
                quality_tier=str(feature.quality_tier),
                gap_profile=str(feature.gap_profile),
                anchor_time=feature.anchor_time,
                quality_reasons=json.dumps(list(feature.quality_reasons), separators=(",", ":")),
                feature_set_version=feature.feature_set_version,
            )
            for name, value in feature.values.items():
                rebuilt.update(
                    {
                        f"f__{name}": None if isnan(value) else value,
                        f"m__{name}": feature.missing[name],
                        f"a__{name}": feature.ages_seconds[name],
                        f"c__{name}": feature.feature_coverage[name],
                        f"sq__{name}": str(feature.feature_source_quality[name]),
                    }
                )
            rebuilt.update(
                {f"fc__{family}": value for family, value in feature.family_coverage.items()}
            )
            records.append(rebuilt)
    from predict_engine.datasets.artifacts import _arrow_schema

    if not records:
        return base_rows.slice(0)
    schema = _arrow_schema(records[0])
    # Preserve identity/targets/execution columns' original exact Arrow types.
    for name in base_rows.column_names:
        if name in schema.names and not name.startswith(
            ("f__", "m__", "a__", "c__", "sq__", "fc__")
        ):
            schema = schema.set(schema.get_field_index(name), base_rows.schema.field(name))
    return pa.Table.from_pylist(records, schema=schema)


def degradation_matrix(
    predictions: tuple[EvaluationPrediction, ...], manifest: EvaluationManifest
) -> Any:
    from predict_engine.validation.metrics import _available, _identity, _scores

    records = []
    paths = sorted({p.path_id for p in predictions} | {"natural"})
    comparator_ids = {p.comparator_id for p in predictions} | {
        "candidate",
        "diagnostic_primary",
        "baseline",
        "NO_PREDICTION",
    }
    index = {(_identity(p), p.comparator_id, p.role): p for p in predictions}
    reference_ids = {c.comparator_id for c in manifest.comparators.comparators} | {"baseline"}
    grouped: dict[tuple[Any, ...], list[EvaluationPrediction]] = defaultdict(list)
    for p in predictions:
        if p.role not in {"FALLBACK", "DIAGNOSTIC_PRIMARY"}:
            continue
        classes = set(p.condition) & set(manifest.request.slices.mandatory_classes)
        classes.add(p.material_class)
        for condition in p.condition:
            grouped[p.horizon_minutes, p.path_id, condition, None, p.comparator_id, p.task].append(
                p
            )
            for material in classes:
                grouped[
                    p.horizon_minutes, p.path_id, condition, material, p.comparator_id, p.task
                ].append(p)
        for material in classes:
            grouped[p.horizon_minutes, p.path_id, None, material, p.comparator_id, p.task].append(p)
        grouped[p.horizon_minutes, p.path_id, None, None, p.comparator_id, p.task].append(p)

    def record_for(
        horizon: int,
        path: str,
        condition: str | None,
        material: str | None,
        comparator: str,
        task: str,
        condition_count: int,
    ) -> dict[str, Any]:
        selected = grouped.get((horizon, path, condition, material, comparator, task), [])
        paired, baseline = [], []
        for p in selected:
            peers = [
                q
                for c in reference_ids
                if (q := index.get((_identity(p), c, "FALLBACK"))) is not None
                and _available(q, manifest)
            ]
            if _available(p, manifest) and len(peers) == 1:
                paired.append(p)
                baseline.append(peers[0])
        support = (
            len(paired) >= manifest.request.gates.min_slice_examples
            and comparator != "NO_PREDICTION"
        )
        scores, refs = (_scores(paired), _scores(baseline)) if support else ({}, {})
        metric = "log_loss" if task == "direction" else "mae"
        loss, reference = scores.get(metric), refs.get(metric)
        degradation = (loss - reference) / reference if reference and loss is not None else None
        calibration_delta = scores["ece"] - refs["ece"] if support and task == "direction" else None
        return dict(
            horizon_minutes=horizon,
            path_id=path,
            condition=condition,
            material_class=material,
            row_kind="aggregate"
            if condition is None and material is None
            else "marginal"
            if condition is None or material is None
            else "intersection",
            comparator_id=comparator,
            task=task,
            paired_examples=len(paired) if comparator != "NO_PREDICTION" else 0,
            weighted_support=sum(p.sample_weight for p in paired),
            equal_condition_weight=1 / condition_count,
            predictive_loss=loss,
            degradation=degradation,
            calibration_degradation=calibration_delta,
            status="PASS"
            if support
            else "ZERO_EXPOSURE"
            if comparator == "NO_PREDICTION"
            else "INSUFFICIENT_SLICE_SUPPORT",
        )

    for evidence in manifest.horizon_evidence:
        for path in paths:
            for condition in evidence.supported_conditions:
                for material in manifest.request.slices.mandatory_classes:
                    for comparator in sorted(comparator_ids):
                        for task in ("direction", "forward_return", "realized_risk"):
                            records.append(
                                record_for(
                                    evidence.horizon_minutes,
                                    path,
                                    condition,
                                    material,
                                    comparator,
                                    task,
                                    len(evidence.supported_conditions),
                                )
                            )
            for comparator in sorted(comparator_ids):
                for task in ("direction", "forward_return", "realized_risk"):
                    slices = (
                        [(c, None) for c in evidence.supported_conditions]
                        + [(None, m) for m in manifest.request.slices.mandatory_classes]
                        + [(None, None)]
                    )
                    for marginal_condition, marginal_material in slices:
                        records.append(
                            record_for(
                                evidence.horizon_minutes,
                                path,
                                marginal_condition,
                                marginal_material,
                                comparator,
                                task,
                                len(evidence.supported_conditions),
                            )
                        )
    return pa.Table.from_pylist(records)


def run_stress(
    checked: CheckedEvaluation,
    manifest: EvaluationManifest,
    receipt: LockedOOSReceipt,
    registry: Path,
    comparators: FrozenComparatorSet,
    canonical_rows: Any,
) -> tuple[Any, Any]:
    from predict_engine.simulation.simulator import simulate
    from predict_engine.validation.lifecycle import verify_receipt
    from predict_engine.validation.metrics import economic_metrics
    from predict_engine.validation.predictions import _paired_rows
    from predict_engine.validation.source import (
        authorized_replay_inputs,
        replay_authorization,
        replay_policy,
    )

    verify_receipt(manifest, receipt, registry)
    raw_authorization = authorize_raw_snapshot(checked, manifest, receipt, registry)
    if manifest.request.raw_snapshot is None:
        raise EvaluationError("RAW_STRESS_INPUT_UNAVAILABLE")
    batches = load_raw_snapshot(
        manifest.request.raw_snapshot, checked.roots, manifest, authorization=raw_authorization
    )
    canonical = _paired_rows(checked, manifest, comparators, canonical_rows)
    all_predictions = list(canonical)
    results = []
    canonical_economics: dict[int, dict[str, Any]] = {}

    def replay(
        predictions: tuple[EvaluationPrediction, ...],
        horizon: int,
        path: str,
        scenario_id: str | None = None,
    ) -> dict[str, Any]:
        inputs = authorized_replay_inputs(
            checked,
            manifest,
            receipt,
            registry,
            predictions,
            path_id=path,
            horizon_minutes=horizon,
            scenario_id=scenario_id,
        )
        policy = replay_policy(manifest, horizon, scenario_id=scenario_id)
        auth = replay_authorization(
            manifest, receipt, registry, inputs, policy, scenario_id=scenario_id
        )
        replayed = simulate(inputs, policy, authorization=auth)
        metrics = economic_metrics(
            inputs,
            replayed,
            policy,
            manifest,
            authorization=auth,
        )
        effective_failure_at = (
            manifest.locked_oos.start
            + (manifest.locked_oos.end - manifest.locked_oos.start) / 2
            + timedelta(minutes=policy.config.execution_delay_minutes + 1)
        )
        metrics["failure_no_new_exposure"] = all(
            abs(r.q_after) <= abs(r.q_before) and r.q_before * r.q_after >= 0
            for r in replayed.ledger
            if r.event_time >= effective_failure_at
        )
        return metrics

    for horizon in manifest.horizons:
        canonical_economics[horizon] = replay(
            tuple(p for p in canonical if p.comparator_id == "candidate"), horizon, "natural"
        )
    from predict_engine.validation.metrics import _available, _identity

    economics_by_slice: dict[tuple[Any, ...], dict[str, Any]] = {}
    reference_ids = {c.comparator_id for c in comparators.comparators}
    for evidence in manifest.horizon_evidence:
        horizon = evidence.horizon_minutes
        economic_slices: list[tuple[str | None, str | None]] = (
            [(c, None) for c in evidence.supported_conditions]
            + [(None, m) for m in manifest.request.slices.mandatory_classes]
            + [(None, None)]
        )
        for condition, material in economic_slices:
            selected = tuple(
                p
                for p in canonical
                if p.horizon_minutes == horizon
                and p.path_id == "natural"
                and p.role == "FALLBACK"
                and (condition is None or condition in p.condition)
                and (material is None or material == p.material_class or material in p.condition)
            )
            candidate = tuple(p for p in selected if p.comparator_id == "candidate")
            baseline = tuple(
                p.model_copy(update={"comparator_id": "baseline"})
                for p in selected
                if p.comparator_id in reference_ids
            )
            cand_metric, base_metric = (
                replay(candidate, horizon, "natural"),
                replay(baseline, horizon, "natural"),
            )
            candidate_keys = {
                _identity(p) for p in candidate if p.task == "direction" and _available(p, manifest)
            }
            baseline_keys = {
                _identity(p) for p in baseline if p.task == "direction" and _available(p, manifest)
            }
            net, base = cand_metric["net_pnl"], base_metric["net_pnl"]
            economics_by_slice[horizon, condition, material] = dict(
                net_pnl=net,
                baseline_net_pnl=base,
                economic_complete=cand_metric["economic_complete"]
                and base_metric["economic_complete"],
                economic_paired_examples=len(candidate_keys & baseline_keys),
                completed_trades=cand_metric["completed_trades"],
                economic_max_drawdown=cand_metric["max_drawdown"],
                economic_turnover=cand_metric["turnover"],
                economic_reconciliation_error=cand_metric["reconciliation_error"],
                economic_degradation=(base - net)
                / max(abs(base), manifest.request.gates.replay_tolerance)
                if net is not None and base is not None
                else None,
                economic_scope="independent_constant_notional_fallback_subset",
            )
    for scenario in manifest.request.stress.scenarios:
        raw = scenario.kind in {"hide", "stale", "partial", "burst"}
        if raw:
            rows = rebuild_stress_rows(
                batches, canonical_rows, scenario, manifest, authorization=raw_authorization
            )
            predicted = _paired_rows(checked, manifest, comparators, rows)
        else:
            predicted = tuple(
                p.model_copy(update={"path_id": scenario.scenario_id})
                for p in canonical
                if p.path_id == "natural"
            )
        if scenario.kind == "failure":
            midpoint = (
                manifest.locked_oos.start
                + (manifest.locked_oos.end - manifest.locked_oos.start) / 2
            )
            if scenario.failure_code not in {"EXECUTION_PRICE_MISSING", "FUNDING_DATA_UNAVAILABLE"}:
                import pyarrow.compute as pc  # type: ignore[import-untyped]

                from predict_engine.models.bundles import load_horizon
                from predict_engine.validation.source import _manifest_path

                prefixes = [p for p in predicted if p.decision_time < midpoint]
                faults_by_horizon: dict[int, dict[str, Any]] = {}
                for evidence in manifest.horizon_evidence:
                    affected = canonical_rows.filter(
                        pc.and_(
                            pc.greater_equal(canonical_rows["decision_time"], midpoint),
                            pc.equal(canonical_rows["horizon_minutes"], evidence.horizon_minutes),
                        )
                    )
                    affected = affected.filter(
                        pc.is_in(
                            affected["variant_kind"],
                            value_set=pa.array(["original", "natural_gap"]),
                        )
                    )
                    if not affected.num_rows:
                        faults_by_horizon[evidence.horizon_minutes] = dict(
                            observed=False, boundary_calls=0
                        )
                        continue
                    affected = affected.append_column(
                        "path_id", pa.array([scenario.scenario_id] * affected.num_rows)
                    )
                    loaded = load_horizon(_manifest_path(manifest, evidence.candidate).parent)
                    if scenario.failure_code == "UNSUPPORTED_CONDITION":
                        raw_kinds = tuple(
                            sorted(
                                {
                                    k
                                    for kinds in _family_map(manifest.request).values()
                                    for k in kinds
                                }
                            )
                        )
                        denied_scenario = scenario.model_copy(
                            update=dict(
                                kind="burst",
                                raw_kinds=raw_kinds,
                                burst_minutes=max(2 * max(manifest.horizons), 6),
                            )
                        )
                        envelope = json.loads(
                            _manifest_path(manifest, manifest.request.raw_snapshot).read_bytes()
                        )
                        unsupported_rows = _rebuild_rows(
                            batches,
                            affected,
                            denied_scenario,
                            FeatureSetConfig.model_validate(envelope["feature_config"]),
                        )
                        from predict_engine.validation.predictions import predict_candidate

                        faults = predict_candidate(loaded, unsupported_rows, manifest)
                        observed = bool(faults) and all(
                            p.role == "UNAVAILABLE"
                            and p.signal_status == "NO_PREDICTION"
                            and "UNSUPPORTED_CONDITION" in p.reasons
                            for p in faults
                        )
                        fault = dict(
                            observed=observed,
                            observed_code="UNSUPPORTED_CONDITION",
                            boundary_calls=1,
                            injection_method="real_observation_withholding_router_v1",
                        )
                    else:
                        faults, fault = inject_native_failure(
                            loaded, affected, manifest, scenario.failure_code or "MODEL_FAILURE"
                        )
                    prefixes.extend(faults)
                    faults_by_horizon[evidence.horizon_minutes] = fault
                predicted = tuple(prefixes)
            else:
                faults_by_horizon = {}
        else:
            faults_by_horizon = {}
        all_predictions.extend(predicted)
        for horizon in manifest.horizons:
            candidate = tuple(p for p in predicted if p.comparator_id == "candidate")
            try:
                metrics = replay(candidate, horizon, scenario.scenario_id, scenario.scenario_id)
            except EvaluationError as exc:
                if exc.code != "FUNDING_DATA_UNAVAILABLE":
                    raise
                metrics = dict(
                    net_pnl=None, economic_complete=False, execution_cost=None, turnover=None
                )
            base = canonical_economics[horizon]["net_pnl"]
            net = metrics["net_pnl"]
            verdict = stress_verdict(
                scenario, metrics, base, manifest, faults_by_horizon.get(horizon, {})
            )
            results.append(
                dict(
                    scenario_id=scenario.scenario_id,
                    horizon_minutes=horizon,
                    path_id=scenario.scenario_id,
                    kind=scenario.kind,
                    families=list(scenario.families),
                    collateral_families=list(scenario.collateral_families),
                    raw_kinds=list(scenario.raw_kinds),
                    baseline_net_pnl=base,
                    **verdict,
                    failure_code=scenario.failure_code,
                    economic_complete=metrics["economic_complete"],
                    gross_diagnostic=scenario.cost_multiplier == 0,
                    cost=metrics["execution_cost"],
                    turnover=metrics["turnover"],
                )
            )
    comparison = degradation_matrix(tuple(all_predictions), manifest).to_pylist()
    for row in comparison:
        if (
            row["path_id"] == "natural"
            and row["comparator_id"] == "candidate"
            and row["row_kind"] in {"marginal", "aggregate"}
        ):
            row.update(
                economics_by_slice[row["horizon_minutes"], row["condition"], row["material_class"]]
            )
    from predict_engine.validation.artifacts import table_from_rows

    return table_from_rows(results), table_from_rows(comparison)
