from __future__ import annotations

import json
import sys
import tempfile
from collections.abc import Iterable, Iterator
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.simulation.artifacts import (
    canonical,
    schema_for,
    validate_lineage,
    write_policy_artifact,
)
from predict_engine.simulation.contracts import (
    InputLineage,
    PolicyConfig,
    ReplayInputs,
    SimulationConfig,
    SimulationError,
)
from predict_engine.simulation.event_study import event_study
from predict_engine.simulation.metrics import (
    AGGREGATION,
    DAILY_ALLOCATION,
    candidate_metrics,
    fold_metrics,
)
from predict_engine.simulation.selection import select_policy
from predict_engine.simulation.simulator import check_policy, simulate


def _rows(path: Path) -> Iterator[dict[str, Any]]:
    for batch in pq.ParquetFile(path).iter_batches(batch_size=4096, use_threads=False):
        yield from batch.to_pylist()


def _omissions(path: Path) -> Iterator[dict[str, Any]]:
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            yield json.loads(line)


def run_simulation(
    inputs: tuple[ReplayInputs, ...],
    config: SimulationConfig,
    output_root: Path,
    lineage: dict[str, Any],
) -> Path:
    """Pure development replay; spool one fold at a time without combining capital paths."""
    validate_lineage(lineage)
    ordered = tuple(
        sorted(inputs, key=lambda i: (i.path_id, i.fold.validation_start, i.fold.fold_id))
    )
    keys = [(i.path_id, i.fold.fold_id) for i in ordered]
    if len(keys) != len(set(keys)):
        raise SimulationError("FOLD_MANIFEST_MISMATCH")
    development_lineages: list[InputLineage] = []
    for item in ordered:
        if not isinstance(item.lineage, InputLineage):
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        development_lineages.append(item.lineage)
        check_policy(item, PolicyConfig(config=config, threshold=config.threshold_grid[0]))
    output_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".replay.", dir=output_root) as scratch:
        directory = Path(scratch)
        writers = {
            kind: pq.ParquetWriter(directory / f"{kind}.parquet", schema_for(kind))
            for kind in ("ledger", "equity", "events")
        }
        candidates = []
        reconciliation = []
        event_slices = []
        try:
            with (directory / "omissions.jsonl").open("wb") as omissions:
                for threshold in config.threshold_grid:
                    policy = PolicyConfig(config=config, threshold=threshold)
                    folds = []
                    for item in ordered:
                        replay = simulate(item, policy)
                        folds.append(fold_metrics(item, replay, policy))
                        for kind, collection in (
                            ("ledger", replay.ledger),
                            ("equity", replay.equity),
                        ):
                            for offset in range(0, len(collection), 4096):
                                rows = [
                                    {
                                        **row.model_dump(),
                                        "threshold": threshold,
                                        "fold_id": item.fold.fold_id,
                                        "path_id": item.path_id,
                                    }
                                    for row in collection[offset : offset + 4096]
                                ]
                                writers[kind].write_table(
                                    pa.Table.from_pylist(rows, schema=schema_for(kind))
                                )
                        for row in replay.omissions:
                            omissions.write(
                                canonical({**row.model_dump(mode="json"), "threshold": threshold})
                                + b"\n"
                            )
                        reconciliation.append(
                            {
                                "threshold": threshold,
                                "fold_id": item.fold.fold_id,
                                "path_id": item.path_id,
                                "market_pnl": replay.market_pnl,
                                "cost": replay.cost,
                                "funding_pnl": replay.funding_pnl,
                                "net_pnl": replay.net_pnl,
                                "known_market_pnl": replay.known_market_pnl,
                                "known_funding_pnl": replay.known_funding_pnl,
                                "reconciliation_error": replay.reconciliation_error,
                                "economic_complete": replay.economic_complete,
                                "reason_counts": replay.reason_counts,
                            }
                        )
                        del replay
                        study = event_study(item, policy)
                        for offset in range(0, len(study.events), 4096):
                            rows = [
                                {**row.model_dump(), "threshold": threshold}
                                for row in study.events[offset : offset + 4096]
                            ]
                            writers["events"].write_table(
                                pa.Table.from_pylist(rows, schema=schema_for("events"))
                            )
                        event_slices.append(
                            {
                                "threshold": threshold,
                                "fold_id": item.fold.fold_id,
                                "path_id": item.path_id,
                                "coverage": study.coverage,
                                "prediction_count": study.prediction_count,
                                "decision_count": study.decision_count,
                                "abstention_count": study.abstention_count,
                                "economic_complete": study.net_evaluable,
                                "slices": [s.model_dump(mode="json") for s in study.slices],
                            }
                        )
                        del study
                    candidates.append(candidate_metrics(tuple(folds), policy))
        finally:
            for writer in writers.values():
                writer.close()
        winner = select_policy(tuple(candidates), config)
        accepted_source = bool(ordered) and all(
            source.source_status == "PASS" for source in development_lineages
        )
        checked_refs = bool(ordered) and all(
            all(
                (
                    source.primary_bundle_ref,
                    source.fallback_bundle_ref,
                    source.processing_ref,
                    source.calibration_ref,
                    source.interface_ref,
                )
            )
            for source in development_lineages
        )
        eligible = winner is not None and winner.paired_support and accepted_source and checked_refs
        reasons = []
        if winner is None:
            reasons.append("POLICY_SUPPORT_INSUFFICIENT")
        if not accepted_source:
            reasons.append("UPSTREAM_SOURCE_DIAGNOSTIC")
        if not checked_refs or (winner is not None and not winner.paired_support):
            reasons.append("PAIRED_EVIDENCE_PARTIAL")
        manifest = {
            "schema_version": 1,
            "locked_oos_state": "SEALED/NOT_EVALUATED",
            "config": config.model_dump(mode="json"),
            "candidate_grid": list(config.threshold_grid),
            "aggregation": AGGREGATION,
            "daily_allocation_version": DAILY_ALLOCATION,
            "path_aggregation": "worst_path_score_v1",
            "drawdown_aggregation": "worst_fold_path_v1",
            "turnover_aggregation": "sum_fold_path_v1",
            "selected_policy": {"threshold": winner.threshold} if winner else None,
            "selection_reason": "DETERMINISTIC_SUPPORTED_BEST"
            if winner
            else "POLICY_SUPPORT_INSUFFICIENT",
            "phase6_eligible": eligible,
            "status": "ELIGIBLE" if eligible else "DIAGNOSTIC_PARTIAL",
            "eligibility_reasons": reasons,
            "lineage": lineage,
            "environment": {
                "python": sys.version.split()[0],
                "pyarrow": version("pyarrow"),
                "pydantic": version("pydantic"),
            },
            "code_revision": lineage.get("code_revision", "UNSPECIFIED"),
            "input_lineage": [i.lineage.model_dump(mode="json") for i in ordered],
            "folds": [{**i.fold.model_dump(mode="json"), "path_id": i.path_id} for i in ordered],
            "market_modes": sorted(
                {(p.instrument, p.market_type) for i in ordered for p in i.predictions}
            ),
            "weights": {instrument: 1 / len(config.universe) for instrument in config.universe},
            "event_study_summaries": event_slices,
        }
        candidate_rows = []
        for candidate in candidates:
            candidate_row = asdict(candidate)
            candidate_row["folds_json"] = canonical(candidate_row.pop("folds")).decode()
            candidate_row["paths_json"] = canonical(candidate_row.pop("paths")).decode()
            candidate_rows.append(candidate_row)
        tables: dict[str, tuple[str, Iterable[dict[str, Any]]]] = {
            "policy_candidate_metrics.parquet": ("candidates", iter(candidate_rows)),
            "development_ledger.parquet": ("ledger", _rows(directory / "ledger.parquet")),
            "development_equity.parquet": ("equity", _rows(directory / "equity.parquet")),
            "event_study_metrics.parquet": ("events", _rows(directory / "events.parquet")),
        }
        return write_policy_artifact(
            output_root,
            manifest,
            tables,
            {"schema_version": 1, "paths": reconciliation},
            _omissions(directory / "omissions.jsonl"),
        )
