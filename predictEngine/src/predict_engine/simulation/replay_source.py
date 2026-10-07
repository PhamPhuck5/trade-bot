"""Development-only OOF adapter, fold-local fusion and observed execution prices."""

from __future__ import annotations

import gc
import json
import math
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any

import numpy as np
import psutil  # type: ignore[import-untyped]
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
import pyarrow.dataset as ds  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from threadpoolctl import threadpool_limits  # type: ignore[import-untyped]

from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.baselines import PREDICTION_METADATA
from predict_engine.experiments.contracts import ExperimentError, canonical_id
from predict_engine.experiments.folds import read_fold
from predict_engine.experiments.populations import select_population
from predict_engine.models.calibration import probabilities
from predict_engine.models.evaluation import common_population, filter_conditions
from predict_engine.models.fusion import fit_policy, fuse
from predict_engine.simulation.artifacts import canonical, file_digest, logical_digest
from predict_engine.simulation.contracts import (
    DevelopmentFold,
    ExecutionBar,
    FundingCoverage,
    FundingEvent,
    InputLineage,
    PredictionEvent,
    ReplayInputs,
    SimulationConfig,
    SimulationError,
)
from predict_engine.simulation.handoff import ROLES, TASKS, ResearchHandoff, checked_file
from predict_engine.simulation.inputs import validate_inputs

KEY = ("base_example_id", "feature_variant_id")


def table_rows(table: Any) -> Iterable[dict[str, Any]]:
    for batch in table.to_batches(max_chunksize=4096):
        yield from batch.to_pylist()


def _key(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row[k] for k in KEY)


def checked_population(
    prediction: Any,
    population: Any,
    fold_id: str,
    role: str,
    task: str,
    contract_id: str,
    start: datetime,
    end: datetime,
    sealed: datetime,
) -> Any:
    """Exact population, outcomes and weights; order may differ, identity may not."""
    metadata = tuple(c for c in PREDICTION_METADATA if c in population.column_names)
    expected = {_key(row): row for row in table_rows(population.select(metadata))}
    if len(expected) != population.num_rows:
        raise SimulationError("DATASET_MANIFEST_MISMATCH")
    rows = prediction.to_pylist()
    keys = [_key(row) for row in rows]
    if len(keys) != len(set(keys)) or set(keys) != set(expected):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    for row in rows:
        if row["decision_time"] >= sealed or row["label_end_time"] >= sealed:
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        if not start <= row["decision_time"] < end or row["label_end_time"] > end:
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if (row["fold_id"], row["role"], row["task"], row["contract_id"]) != (
            fold_id,
            role,
            task,
            contract_id,
        ):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        for name in PREDICTION_METADATA:
            if name in expected[_key(row)] and row.get(name) != expected[_key(row)][name]:
                raise SimulationError("DATASET_MANIFEST_MISMATCH")
        if row.get("diagnostic", False):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    return prediction


def direction_probabilities(
    row: dict[str, Any], calibration: dict[str, Any], fold: dict[str, Any] | None
) -> tuple[tuple[float, ...], tuple[str, ...]]:
    if calibration["status"] == "UNCALIBRATED":
        return tuple(float(row[f"prob_{c}"]) for c in ("down", "flat", "up")), ()
    if calibration["status"] != "CALIBRATED" or fold is None:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    warning: tuple[str, ...]
    if fold["status"] == "CALIBRATION_WARMUP":
        if fold.get("temperature", 1.0) != 1.0:
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        temperature, warning = 1.0, ("CALIBRATION_WARMUP",)
    elif fold["status"] == "PASS" and "temperature" in fold:
        temperature, warning = float(fold["temperature"]), ()
    else:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    p = probabilities([[row[f"logit_{c}"] for c in ("down", "flat", "up")]], temperature)[0]
    return tuple(float(v) for v in p), warning


def path_identity(row: dict[str, Any]) -> str:
    if row["variant_kind"] in ("original", "natural_gap"):
        return "natural"
    if row["variant_kind"] != "simulated_gap" or not row.get("missingness_scenario_id"):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    return (
        "scenario-"
        + sha256(
            canonical([row["missingness_scenario_id"], row["feature_variant_id"]])
        ).hexdigest()[:24]
    )


def execution_bars(
    rows: Iterable[dict[str, Any]], sealed: datetime, maximum_start: datetime | None = None
) -> tuple[ExecutionBar, ...]:
    observations: dict[tuple[str, datetime], float] = {}
    minute = timedelta(minutes=1)
    for row in rows:
        for time, name in (
            (row["decision_time"], "entry_price"),
            (row["decision_time"] + timedelta(minutes=row["horizon_minutes"]), "exit_price"),
        ):
            if maximum_start is not None and time > maximum_start:
                continue
            if time + minute >= sealed:
                raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
            try:
                price = float(row[name])
            except (TypeError, ValueError):
                continue
            if not math.isfinite(price) or price <= 0:
                continue
            key = row["symbol"], time
            if key in observations and observations[key] != price:
                raise SimulationError("EXECUTION_POLICY_UNSUPPORTED")
            observations[key] = price
    return tuple(
        ExecutionBar(
            instrument=key[0], bar_start=key[1], available_time=key[1] + minute, vwap=price
        )
        for key, price in sorted(observations.items())
    )


def fit_fold_policy(training: Any, role: str, train_end: datetime, **kwargs: Any) -> dict[str, Any]:
    """The fixed Phase5 formula may only see purged fold training outcomes."""
    if (
        not training.num_rows
        or pc.any(pc.greater(training["label_end_time"], train_end)).as_py()
        or pc.any(pc.greater_equal(training["decision_time"], train_end)).as_py()
    ):
        raise SimulationError("FOLD_MANIFEST_MISMATCH")
    return fit_policy(training, role, **kwargs)


def _anomaly_key(row: dict[str, Any], role: str) -> tuple[Any, ...]:
    return tuple(
        row[k] for k in ("exchange", "market_type", "symbol", "decision_time", "feature_variant_id")
    ) + (role,)


def guard_parquet_times(path: Any, sealed: datetime, columns: tuple[str, ...]) -> None:
    """Reject sealed/null timestamp events using only Parquet footer statistics."""
    parquet = pq.ParquetFile(path)
    names, metadata = parquet.schema_arrow.names, parquet.metadata
    if any(name not in names for name in columns):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    for index in range(metadata.num_row_groups):
        group = metadata.row_group(index)
        if group.num_rows == 0:
            continue
        for name in columns:
            stats = group.column(names.index(name)).statistics
            if stats is None or not stats.has_min_max or stats.null_count:
                raise SimulationError("FOLD_MANIFEST_MISMATCH")
            if stats.max >= sealed:
                raise SimulationError("LOCKED_OOS_ACCESS_DENIED")


def _read_oof(handoff: ResearchHandoff, relative: str, fold: Any) -> Any:
    path = handoff.checked_path(relative)
    # Footer schema first; reject non-OOF sources even if an arbitrary file was checksum listed.
    names = pq.ParquetFile(path).schema_arrow.names
    if not {"fold_id", "contract_id", "task", "role", "decision_time", "label_end_time"}.issubset(
        names
    ):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    guard_parquet_times(path, handoff.phase04.seal.start, ("decision_time", "label_end_time"))
    dataset = ds.dataset(path, format="parquet")
    return dataset.to_table(filter=ds.field("fold_id") == fold.fold_id, use_threads=False)


@dataclass(frozen=True)
class CheckedFunding:
    artifact_id: str
    manifest_sha256: str
    events: tuple[FundingEvent, ...]
    coverage: tuple[FundingCoverage, ...]


def funding_schema(kind: str) -> Any:
    """Versioned local payment wire schemas; complete spans explicitly attest event_count."""
    fields = [("instrument", pa.string())]
    if kind == "events":
        fields += [
            ("event_time", pa.timestamp("us", tz="UTC")),
            ("available_time", pa.timestamp("us", tz="UTC")),
            ("rate", pa.float64()),
            ("source_ref", pa.string()),
        ]
        name = "funding_events_v1"
    elif kind == "coverage":
        fields += [
            ("start", pa.timestamp("us", tz="UTC")),
            ("end", pa.timestamp("us", tz="UTC")),
            ("complete", pa.bool_()),
            ("source_ref", pa.string()),
            ("event_count", pa.int64()),
        ]
        name = "funding_coverage_v1"
    else:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    return pa.schema(
        [pa.field(n, t, nullable=False) for n, t in fields],
        metadata={b"schema_version": b"1", b"kind": name.encode()},
    )


def load_funding_artifact(
    root: Path, handoff: ResearchHandoff, config: SimulationConfig
) -> CheckedFunding:
    """Load only a local immutable development payment publication, never predictors."""
    try:
        names = {"manifest.json", "checksums.json", "events.parquet", "coverage.parquet"}
        if (
            root.is_symlink()
            or not root.is_dir()
            or {p.name for p in root.iterdir()} != names
            or any(p.is_symlink() or not p.is_file() for p in root.iterdir())
        ):
            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        checksum_bytes = (root / "checksums.json").read_bytes()
        checksums = json.loads(checksum_bytes)
        if checksum_bytes != canonical(checksums) or set(checksums) != names - {"checksums.json"}:
            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        paths = {name: checked_file(root, checksums, name) for name in checksums}
        manifest_bytes = paths["manifest.json"].read_bytes()
        manifest = json.loads(manifest_bytes)
        required = {
            "schema_version",
            "artifact_id",
            "dataset_id",
            "dataset_sha256",
            "fold_manifest_sha256",
            "universe",
            "source_ref",
            "start",
            "end",
            "locked_oos_state",
            "files",
        }
        if (
            set(manifest) != required
            or type(manifest["schema_version"]) is not int
            or manifest["schema_version"] != 1
            or manifest_bytes != canonical(manifest)
        ):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        body = {k: v for k, v in manifest.items() if k != "artifact_id"}
        if manifest["artifact_id"] != sha256(canonical(body)).hexdigest():
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        source = handoff.phase04
        if (
            manifest["dataset_id"] != source.ref.manifest.dataset_id
            or manifest["dataset_sha256"] != source.ref.manifest.parquet_sha256
            or manifest["fold_manifest_sha256"] != source.checksums["fold-manifest.json"]
            or manifest["universe"] != list(config.universe)
            or manifest["files"]
            != {k: checksums[k] for k in ("events.parquet", "coverage.parquet")}
            or not isinstance(manifest["source_ref"], str)
            or not re.fullmatch(r"[A-Za-z0-9_.-]+", manifest["source_ref"])
        ):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if manifest["locked_oos_state"] != "SEALED/NOT_EVALUATED":
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        start, end = (
            datetime.fromisoformat(manifest[k].replace("Z", "+00:00")) for k in ("start", "end")
        )
        if any(t.tzinfo is None or t.utcoffset() != timedelta(0) for t in (start, end)):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if start >= source.seal.start or end >= source.seal.start:
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        if start >= end:
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        raw: dict[str, list[dict[str, Any]]] = {}
        for kind, clocks in (
            ("events", ("event_time", "available_time")),
            ("coverage", ("start", "end")),
        ):
            path = paths[f"{kind}.parquet"]
            parquet = pq.ParquetFile(path)
            if not parquet.schema_arrow.equals(funding_schema(kind), check_metadata=True):
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            guard_parquet_times(path, source.seal.start, clocks)
            raw[kind] = []
            for batch in parquet.iter_batches(batch_size=4096, use_threads=False):
                if psutil.Process().memory_info().rss > 3_221_225_472:
                    raise SimulationError("RESOURCE_BUDGET_EXCEEDED")
                raw[kind].extend(batch.to_pylist())
        events = tuple(FundingEvent.model_validate(row) for row in raw["events"])
        coverage = tuple(
            FundingCoverage.model_validate({k: v for k, v in row.items() if k != "event_count"})
            for row in raw["coverage"]
        )
        event_keys = [(e.event_time, e.instrument) for e in events]
        span_keys = [(c.start, c.instrument) for c in coverage]
        if (
            event_keys != sorted(event_keys)
            or len(set(event_keys)) != len(event_keys)
            or span_keys != sorted(span_keys)
            or len(set(span_keys)) != len(span_keys)
        ):
            raise SimulationError("PREDICTION_ORDER_INVALID")
        for event in events:
            if (
                event.instrument not in config.universe
                or event.source_ref != manifest["source_ref"]
                or not math.isfinite(event.rate)
                or not start <= event.event_time < end
            ):
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            if event.available_time > event.event_time:
                raise SimulationError("FUTURE_FILL_LEAKAGE_DETECTED")
        previous_end: dict[str, datetime] = {}
        for span, row in zip(coverage, raw["coverage"], strict=True):
            if (
                span.instrument not in config.universe
                or span.source_ref != manifest["source_ref"]
                or not start <= span.start < span.end <= end
                or (span.instrument in previous_end and span.start < previous_end[span.instrument])
                or row["event_count"] < 0
            ):
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            previous_end[span.instrument] = span.end
            actual = sum(
                e.instrument == span.instrument and span.start <= e.event_time < span.end
                for e in events
            )
            if actual != row["event_count"]:
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if any(
            not any(
                c.instrument == e.instrument and c.start <= e.event_time < c.end for c in coverage
            )
            for e in events
        ):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        return CheckedFunding(
            manifest["artifact_id"], file_digest(paths["manifest.json"]), events, coverage
        )
    except (OSError, KeyError, TypeError, ValueError) as error:
        if isinstance(error, SimulationError):
            raise
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH") from error


def prepare_replay(
    handoff: ResearchHandoff, config: SimulationConfig, *, funding_artifact: Path | None = None
) -> tuple[ReplayInputs, ...]:
    """Prepare fold-local OOF and optionally inject checked immutable payment evidence."""
    try:
        with threadpool_limits(limits=1):
            payments = (
                load_funding_artifact(funding_artifact, handoff, config)
                if funding_artifact
                else None
            )
            prepared = _prepare_replay(handoff, config)
            result = []
            for item in prepared:
                if payments is not None:
                    start, end = item.fold.validation_start, item.fold.validation_end
                    events = tuple(e for e in payments.events if start <= e.event_time < end)
                    coverage = tuple(
                        c.model_copy(update={"start": max(c.start, start), "end": min(c.end, end)})
                        for c in payments.coverage
                        if c.start < end and c.end > start
                    )
                    item = item.model_copy(
                        update={
                            "funding": events,
                            "funding_coverage": tuple(
                                sorted(coverage, key=lambda c: (c.start, c.instrument))
                            ),
                            "lineage": item.lineage.model_copy(
                                update={
                                    "funding_artifact_id": payments.artifact_id,
                                    "funding_artifact_sha256": payments.manifest_sha256,
                                }
                            ),
                        }
                    )
                validate_inputs(item)
                result.append(item)
            if payments is not None:
                for record in handoff.evidence:
                    record["funding_status"] = "DECLARED_PAYMENT_ARTIFACT"
                    record["funding_payment_evidence"] = {
                        "artifact_id": payments.artifact_id,
                        "manifest_sha256": payments.manifest_sha256,
                    }
            return tuple(result)
    except ExperimentError as error:
        raise SimulationError(error.code) from error


def _prepare_replay(handoff: ResearchHandoff, config: SimulationConfig) -> tuple[ReplayInputs, ...]:
    source, h = handoff.phase04, config.horizon_minutes
    universe = tuple(v.rsplit(":", 1)[-1] for v in source.ref.manifest.target_instruments)
    if config.universe != universe:
        raise SimulationError("DATASET_MANIFEST_MISMATCH")
    outcome = handoff.outcome(h)
    if any((h, task, role) not in handoff.units for task in TASKS for role in ROLES):
        # Caller can persist this checked prerequisite outcome without pretending zero predictions.
        raise SimulationError("FUSION_UNAVAILABLE")
    pairs = tuple(
        (handoff.units[h, task, "PRIMARY"].contract, handoff.units[h, task, "FALLBACK"].contract)
        for task in TASKS
    )
    supported = sorted(
        set.intersection(
            *(
                set(handoff.units[h, task, "FALLBACK"].selection["capabilities"]["supported"])
                for task in TASKS
            )
        )
    )
    if supported != sorted(outcome["supported_conditions"]):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    columns = tuple(
        dict.fromkeys(
            (
                *(
                    c
                    for c in PREDICTION_METADATA
                    if c
                    not in ("condition", "partial_core_window", "bounded_delay", "sample_weight")
                ),
                "anchor_time",
                "missingness_scenario_id",
                "entry_price",
                "exit_price",
                *(name for pair in pairs for c in pair for name in c.assessor_columns),
            )
        )
    )
    result = []
    prior_weight = {role: 0.0 for role in ROLES}
    handoff.evidence.clear()
    for fold_index, fold in enumerate(source.folds.folds):
        if psutil.Process().memory_info().rss > handoff.config.resources.max_process_bytes:
            raise SimulationError("RESOURCE_BUDGET_EXCEEDED")
        if fold.validation_end + timedelta(minutes=1) >= source.seal.start:
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        data = read_fold(source.reader, fold, columns)
        train = data.train.filter(pc.equal(data.train["horizon_minutes"], h))
        validation = data.validation.filter(pc.equal(data.validation["horizon_minutes"], h))
        del data
        policies = {}
        policy_refs = {}
        for role in ROLES:
            common = common_population(train, pairs, role, supported)
            policy = fit_fold_policy(
                common,
                role,
                fold.train_end,
                return_floor=handoff.config.return_scale_floor,
                risk_epsilon=handoff.config.risk_epsilon,
                risk_quantile=handoff.config.risk_lower_quantile,
                minimum_risk_multiplier=handoff.config.minimum_risk_multiplier,
            )
            policies[role] = policy
            policy_refs[role] = {
                "policy": policy,
                "population_sha256": logical_digest(
                    table_rows(
                        common.select(
                            (
                                *KEY,
                                "decision_time",
                                "label_end_time",
                                "target_forward_return",
                                "target_realized_risk",
                                "sample_weight",
                            )
                        )
                    )
                ),
                "training_rows": common.num_rows,
                "train_end": fold.train_end.isoformat(),
            }
            del common
        del train
        tasks = {}
        raw_refs = {}
        cross_refs = {}
        calibration_status = {}
        for task_index, task in enumerate(TASKS):
            primary, fallback = pairs[task_index]
            assessment = assess_inputs(validation, primary, fallback)
            for role in ROLES:
                unit = handoff.units[h, task, role]
                population = select_population(validation, assessment, role)
                if role == "FALLBACK":
                    population = filter_conditions(
                        population, unit.selection["capabilities"]["supported"]
                    )
                relative = unit.oof[fold.fold_id]
                oof = _read_oof(handoff, relative, fold)
                checked_population(
                    oof,
                    population,
                    fold.fold_id,
                    role,
                    task,
                    canonical_id(unit.contract),
                    fold.validation_start,
                    fold.validation_end,
                    source.seal.start,
                )
                if set(oof["baseline"].to_pylist()) != {unit.selection["family"]}:
                    raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                raw_refs[f"{task}-{role}"] = handoff.checksums[relative]
                rows = {_key(row): row for row in oof.to_pylist()}
                if task == "direction":
                    calibration = unit.selection["calibration"]
                    native_fold = next(
                        c for c in calibration["folds"] if c["fold_id"] == fold.fold_id
                    )
                    if native_fold["prior_weight"] != prior_weight[role] or (
                        native_fold["status"] == "PASS"
                        and fold_index < handoff.config.calibration_minimum_prior_folds
                    ):
                        raise SimulationError("FOLD_MANIFEST_MISMATCH")
                    prior_weight[role] += float(pc.sum(oof["sample_weight"]).as_py() or 0)
                    cross = _read_oof(handoff, str(unit.cross_oof), fold)
                    checked_population(
                        cross,
                        population,
                        fold.fold_id,
                        role,
                        task,
                        canonical_id(unit.contract),
                        fold.validation_start,
                        fold.validation_end,
                        source.seal.start,
                    )
                    cross_rows = {_key(row): row for row in cross.to_pylist()}
                    for key, row in rows.items():
                        # Preserve raw logits/identity; accepted temperature is fold-native.
                        cross_row = cross_rows[key]
                        for name in ("logit_down", "logit_flat", "logit_up"):
                            if cross_row[name] != row[name]:
                                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                        expected, _ = direction_probabilities(
                            row, {"status": "CALIBRATED"}, native_fold
                        )
                        actual = tuple(cross_row[f"prob_{c}"] for c in ("down", "flat", "up"))
                        if not np.allclose(
                            expected,
                            actual,
                            atol=handoff.config.native_atol,
                            rtol=handoff.config.native_rtol,
                        ):
                            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                        row["direction"], row["calibration_warnings"] = direction_probabilities(
                            row, calibration, native_fold
                        )
                    cross_refs[role] = handoff.checksums[str(unit.cross_oof)]
                    calibration_status[role] = {
                        "accepted_status": calibration["status"],
                        **native_fold,
                    }
                    del cross, cross_rows
                tasks[task, role] = rows
                del oof, population
        anomalies = {}
        anomaly_refs = {}
        for role in ROLES:
            records = [
                a for a in handoff.anomaly if a["role"] == role and a["fold_id"] == fold.fold_id
            ]
            if len(records) != 1 or records[0]["status"] != "PASS":
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            record = records[0]
            if record["contract_id"] != canonical_id(handoff.units[h, "direction", role].contract):
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            path = source.checked_path(record["scores_path"])
            # Anomaly artifact is fold-native, horizon-independent and task role-owned.
            guard_parquet_times(path, source.seal.start, ("decision_time",))
            table = pq.ParquetFile(path).read(use_threads=False)
            rows = table.to_pylist()
            if any(
                not fold.validation_start <= row["decision_time"] < fold.validation_end
                or row["role"] != role
                for row in rows
            ):
                raise SimulationError("FOLD_MANIFEST_MISMATCH")
            mapped = {_anomaly_key(row, role): row for row in rows}
            if len(mapped) != len(rows):
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            anomalies[role] = mapped
            anomaly_refs[role] = source.checksums[record["scores_path"]]
            del table, rows
        del validation
        # Unpurged rows expose unsupported decisions; strict outcomes supply prices.
        source_rows = source.reader.scan(
            fold.validation_start, fold.validation_end + timedelta(minutes=1), columns
        )
        source_rows = source_rows.filter(pc.equal(source_rows["horizon_minutes"], h))
        assessments = [assess_inputs(source_rows, *pair).to_pylist() for pair in pairs]
        event_columns = tuple(
            dict.fromkeys(
                (
                    *(c for c in PREDICTION_METADATA if c in source_rows.column_names),
                    "missingness_scenario_id",
                    "entry_price",
                    "exit_price",
                )
            )
        )
        rows = source_rows.select(event_columns).to_pylist()
        del source_rows
        by_path: dict[str, list[PredictionEvent]] = {}
        bar_rows: dict[str, list[dict[str, Any]]] = {}
        for index, row in enumerate(rows):
            if row["symbol"] not in universe:
                continue
            path_id = path_identity(row)
            bar_rows.setdefault(path_id, []).append(row)
            if row["decision_time"] >= fold.validation_end:
                continue
            roles = {assessment[index]["role"] for assessment in assessments}
            role = next(iter(roles)) if len(roles) == 1 else "UNAVAILABLE"
            condition = tuple(
                sorted(
                    set(
                        c
                        for a in assessments
                        for c in a[index]["condition"].split("+")
                        if c != "healthy"
                    )
                )
            )
            status, score, warnings = "NO_PREDICTION", None, ()
            if role in ROLES and (role == "PRIMARY" or set(condition).issubset(supported)):
                key = _key(row)
                predicted = [tasks.get((task, role), {}).get(key) for task in TASKS]
                if all(p is not None for p in predicted):
                    direction, returns, risk = (p for p in predicted if p is not None)
                    anomaly = anomalies[role].get(_anomaly_key(row, role))
                    if anomaly is None or any(
                        anomaly.get(c) != row.get(c) for c in ("quality_tier", "gap_profile")
                    ):
                        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                    fused = fuse(
                        direction["direction"],
                        returns["evaluated_prediction"],
                        risk["evaluated_prediction"],
                        anomaly["anomaly_state"],
                        policies[role],
                    )
                    status, score = fused["status"], fused["score"]
                    warnings = (*direction["calibration_warnings"], *fused.get("warnings", []))
            event = PredictionEvent(
                decision_time=row["decision_time"],
                available_time=row["decision_time"],
                fold_id=fold.fold_id,
                instrument=row["symbol"],
                market_type=row["market_type"],
                horizon_minutes=h,
                path_id=path_id,
                role=role.lower(),
                status=status,
                fused_score=score,
                condition=condition,
                warnings=warnings,
                base_example_id=row["base_example_id"],
                variant_id=row["feature_variant_id"],
                quality_tier=row["quality_tier"],
                gap_profile=row["gap_profile"],
            )
            by_path.setdefault(path_id, []).append(event)
        bundle_ref = outcome["bundle_ref"]
        bundle_dir = bundle_ref.rsplit("/", 1)[0]
        for path_id, events in sorted(by_path.items()):
            events.sort(key=lambda p: (p.decision_time, p.instrument))
            if len({(p.decision_time, p.instrument) for p in events}) != len(events):
                raise SimulationError("PREDICTION_ORDER_INVALID")
            lineage = InputLineage(
                dataset_id=source.ref.manifest.dataset_id,
                dataset_sha256=source.ref.manifest.parquet_sha256,
                fold_manifest_id=sha256(
                    canonical(source.folds.model_dump(mode="json"))
                ).hexdigest(),
                fold_manifest_sha256=source.checksums["fold-manifest.json"],
                bundle_id=outcome["bundle_id"],
                bundle_sha256=handoff.checksums[bundle_ref],
                source_status="PASS"
                if outcome["status"] == "PRODUCTION_CANDIDATE"
                else outcome["status"],
                primary_bundle_ref=sha256(
                    canonical([handoff.units[h, t, "PRIMARY"].bundle_relative for t in TASKS])
                ).hexdigest(),
                fallback_bundle_ref=sha256(
                    canonical([handoff.units[h, t, "FALLBACK"].bundle_relative for t in TASKS])
                ).hexdigest(),
                prediction_source_ref=sha256(canonical(raw_refs)).hexdigest(),
                processing_ref=sha256(
                    canonical(
                        [
                            handoff.checksums[
                                f"{handoff.units[h, t, r].bundle_relative}/processing.json"
                            ]
                            for t in TASKS
                            for r in ROLES
                        ]
                    )
                ).hexdigest(),
                calibration_ref=sha256(canonical(cross_refs)).hexdigest(),
                interface_ref=handoff.checksums[f"{bundle_dir}/input-interface.json"],
            )
            result.append(
                ReplayInputs(
                    fold=DevelopmentFold(
                        fold_id=fold.fold_id,
                        train_end=fold.train_end,
                        validation_start=fold.validation_start,
                        validation_end=fold.validation_end,
                        sealed_start=source.seal.start,
                    ),
                    horizon_minutes=h,
                    path_id=path_id,
                    universe=universe,
                    predictions=tuple(events),
                    bars=execution_bars(
                        bar_rows[path_id],
                        source.seal.start,
                        fold.validation_end - timedelta(minutes=1),
                    ),
                    lineage=lineage,
                )
            )
            handoff.evidence.append(
                {
                    "fold_id": fold.fold_id,
                    "path_id": path_id,
                    "raw_oof_sha256": raw_refs,
                    "cross_oof_sha256": cross_refs,
                    "anomaly_sha256": anomaly_refs,
                    "calibration": calibration_status,
                    "fusion_training": policy_refs,
                    "fused_predictions_sha256": logical_digest(
                        p.model_dump(mode="json") for p in events
                    ),
                    "funding_status": "FUNDING_DATA_UNAVAILABLE",
                    "funding_payment_evidence": None,
                    "source_status": outcome["status"],
                }
            )
        del rows, tasks, anomalies, assessments, bar_rows
        gc.collect()
        pa.default_memory_pool().release_unused()
        if psutil.Process().memory_info().rss > handoff.config.resources.max_process_bytes:
            raise SimulationError("RESOURCE_BUDGET_EXCEEDED")
    return tuple(result)
