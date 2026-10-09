from __future__ import annotations

import json
from bisect import bisect_left, bisect_right
from collections import defaultdict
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
from predict_engine.validation.contracts import (
    ArtifactRef,
    CheckedEvaluation,
    EvaluationError,
    EvaluationManifest,
    EvaluationPrediction,
    FrozenComparatorSet,
    LockedOOSReceipt,
    StressScenario,
)
from predict_engine.validation.preflight import _Files


def load_raw_snapshot(
    ref: ArtifactRef, roots: dict[str, Path], manifest: EvaluationManifest
) -> tuple[MarketDataBatch, ...]:
    files = _Files(roots)
    envelope = json.loads(files.ref(ref, "manifest.json").read_bytes())
    from predict_engine.validation.source import _manifest_path

    dataset_id = json.loads(_manifest_path(manifest, manifest.request.dataset).read_bytes())[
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
) -> Any:
    if manifest.request.raw_snapshot is not None:
        from predict_engine.validation.source import _manifest_path

        envelope = json.loads(_manifest_path(manifest, manifest.request.raw_snapshot).read_bytes())
        config = FeatureSetConfig.model_validate(envelope["feature_config"])
    else:
        # Controlled fixtures have an explicit default FeatureSetConfig; canonical preflight
        # always requires a checked raw envelope and therefore cannot use this branch.
        config = FeatureSetConfig()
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
                                        bisect_left(times, start) : bisect_right(
                                            times, row["decision_time"]
                                        )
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
            for material in classes:
                grouped[
                    p.horizon_minutes, p.path_id, condition, material, p.comparator_id, p.task
                ].append(p)

    def record_for(
        horizon: int,
        path: str,
        condition: str,
        material: str,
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
    if manifest.request.raw_snapshot is None:
        raise EvaluationError("RAW_STRESS_INPUT_UNAVAILABLE")
    batches = load_raw_snapshot(manifest.request.raw_snapshot, checked.roots, manifest)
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
        return economic_metrics(
            inputs,
            simulate(inputs, policy, authorization=auth),
            policy,
            manifest,
            authorization=auth,
        )

    for horizon in manifest.horizons:
        canonical_economics[horizon] = replay(
            tuple(p for p in canonical if p.comparator_id == "candidate"), horizon, "natural"
        )
    for scenario in manifest.request.stress.scenarios:
        raw = scenario.kind in {"hide", "stale", "partial", "burst"}
        if raw:
            rows = rebuild_stress_rows(batches, canonical_rows, scenario, manifest)
            predicted = _paired_rows(checked, manifest, comparators, rows)
        else:
            predicted = tuple(
                p.model_copy(update={"path_id": scenario.scenario_id}) for p in canonical
            )
        if scenario.kind == "failure":
            # Boundary injection denies every output, including fallback; never mutate artifacts.
            predicted = tuple(
                EvaluationPrediction.model_validate(
                    p.model_dump()
                    | dict(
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
                        reasons=(scenario.failure_code or "MODEL_FAILURE",),
                    )
                )
                for p in predicted
            )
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
            degradation = (
                max(0.0, (base - net) / abs(base))
                if base is not None and base != 0 and net is not None
                else None
            )
            failed_closed = scenario.kind == "failure" and all(
                p.fused_score is None and p.signal_status == "NO_PREDICTION" for p in candidate
            )
            status = (
                "PASS"
                if failed_closed
                or (
                    degradation is not None
                    and degradation <= manifest.request.gates.max_stress_degradation
                )
                else "STRESS_LIMIT_EXCEEDED"
                if degradation is not None
                else "OOS_INCONCLUSIVE"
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
                    net_pnl=net,
                    baseline_net_pnl=base,
                    degradation=0.0 if failed_closed else degradation,
                    status=status,
                    failure_code=scenario.failure_code,
                    economic_complete=metrics["economic_complete"],
                    gross_diagnostic=scenario.cost_multiplier == 0,
                    cost=metrics["execution_cost"],
                    turnover=metrics["turnover"],
                )
            )
    return pa.Table.from_pylist(results), degradation_matrix(tuple(all_predictions), manifest)
