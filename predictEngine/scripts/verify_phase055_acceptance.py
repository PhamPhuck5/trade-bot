"""Independent Phase 5.5 publication/accounting verifier; no model training or inference."""

from __future__ import annotations

import argparse
import json
import math
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any

import psutil
import pyarrow.parquet as pq

from predict_engine.simulation.artifacts import canonical, load_policy_artifact
from predict_engine.simulation.contracts import (
    DevelopmentFold,
    InputLineage,
    ReplayInputs,
    SimulationConfig,
    SimulationError,
)
from predict_engine.simulation.handoff import load_research_handoff
from predict_engine.simulation.inputs import validate_inputs
from predict_engine.simulation.ledger import LedgerRow
from predict_engine.simulation.replay_source import prepare_replay


def rows(path: Path) -> Any:
    for batch in pq.ParquetFile(path).iter_batches(batch_size=4096, use_threads=False):
        yield from batch.to_pylist()


def require_close(actual: float, expected: float, tolerance: float) -> None:
    if not math.isfinite(actual) or abs(actual - expected) > tolerance:
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")


def bind_sources(
    manifest: dict[str, Any], inputs: tuple[ReplayInputs, ...], cfg: SimulationConfig
) -> dict[tuple[str, str], ReplayInputs]:
    """Bind exact supplied checked structures and lineage before arithmetic."""
    source = {(i.path_id, i.fold.fold_id): i for i in inputs}
    folds, lineages = manifest["folds"], manifest["input_lineage"]
    if len(folds) != len(lineages) or len(source) != len(inputs):
        raise SimulationError("FOLD_MANIFEST_MISMATCH")
    expected = {
        (f["path_id"], f["fold_id"]): (f, lineage)
        for f, lineage in zip(folds, lineages, strict=True)
    }
    if len(expected) != len(folds) or set(source) != set(expected):
        raise SimulationError("FOLD_MANIFEST_MISMATCH")
    for key, item in source.items():
        declared, lineage = expected[key]
        fold = DevelopmentFold.model_validate({k: v for k, v in declared.items() if k != "path_id"})
        if item.fold != fold:
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if (
            item.lineage != InputLineage.model_validate(lineage)
            or item.universe != cfg.universe
            or item.horizon_minutes != cfg.horizon_minutes
        ):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        validate_inputs(item)
    modes = sorted({(p.instrument, p.market_type) for i in inputs for p in i.predictions})
    if [list(m) for m in modes] != manifest["market_modes"]:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    return source


def interval_covered(item: ReplayInputs, instrument: str, start: datetime, end: datetime) -> bool:
    """Independent union of explicitly complete half-open payment evidence spans."""
    cursor = start
    for span in sorted(item.funding_coverage, key=lambda c: c.start):
        if span.instrument == instrument and span.complete and span.start <= cursor < span.end:
            cursor = max(cursor, span.end)
    return cursor >= end


def omission_fingerprint(threshold: float, row: LedgerRow) -> bytes:
    # LedgerRow equality treats signed zeros as equal; UTC fields are normalized by its schema.
    values = {
        key: 0.0 if isinstance(value, float) and value == 0 else value
        for key, value in row.model_dump(mode="json").items()
    }
    return sha256(canonical({"threshold": threshold, **values})).digest()


def verify_artifact(root: Path, inputs: tuple[ReplayInputs, ...] = ()) -> dict[str, Any]:
    """Verify arithmetic; supplied sources additionally prove identities and missing economics.

    A numeric known-PnL placeholder is never proof of economic completeness. Independent
    source clocks/exposure determine required coverage, marks and missing-evidence omissions.
    """
    manifest = load_policy_artifact(root)
    cfg = SimulationConfig.model_validate(manifest["config"])
    tolerance = cfg.accounting_atol
    source = bind_sources(manifest, inputs, cfg) if inputs else {}
    declared = {(f["path_id"], f["fold_id"]): f for f in manifest["folds"]}
    if manifest["candidate_grid"] != list(cfg.threshold_grid):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    selected = manifest["selected_policy"]
    if selected is not None and selected["threshold"] not in cfg.threshold_grid:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    minute = timedelta(minutes=1)
    bars = {
        (i.path_id, i.fold.fold_id, b.instrument, b.bar_start + minute): b.vwap
        if b.available_time <= b.bar_start + minute
        else None
        for i in inputs
        for b in i.bars
    }
    funding = {
        (i.path_id, i.fold.fold_id, f.instrument, f.event_time): f.rate
        for i in inputs
        for f in i.funding
    }
    clocks = {}
    for key, item in source.items():
        start, end = item.fold.validation_start, item.fold.validation_end
        clocks[key] = sorted(
            {start + n * minute for n in range(int((end - start) / minute) + 1)}
            | {e.event_time for e in item.funding}
        )
    omissions: set[bytes] = set()
    valuation_omission_groups: set[tuple[Any, ...]] = set()
    if inputs:
        with (root / "omissions.jsonl").open(encoding="utf-8") as stream:
            for line in stream:
                raw = json.loads(line)
                omission = LedgerRow.model_validate(
                    {k: v for k, v in raw.items() if k != "threshold"}
                )
                omissions.add(omission_fingerprint(raw["threshold"], omission))
                if "valuation" in omission.evidence_context:
                    valuation_omission_groups.add(
                        (raw["threshold"], omission.path_id, omission.fold_id)
                    )
    positions: dict[tuple[Any, ...], float] = {}
    previous_time: dict[tuple[Any, ...], Any] = {}
    operation_index: dict[tuple[Any, ...], int] = defaultdict(lambda: 1)
    unknown_at: dict[tuple[Any, ...], datetime] = {}
    unknown_kinds: dict[tuple[Any, ...], set[str]] = defaultdict(set)
    times: dict[tuple[Any, ...], list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0])
    sums: dict[tuple[Any, ...], list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0])
    count, weight = 0, 1 / len(cfg.universe)

    def missing(row: dict[str, Any], reason: str, context: str) -> None:
        group = row["threshold"], row["path_id"], row["fold_id"]
        time = row["event_time"]
        unknown_at[group] = min(unknown_at.get(group, time), time)
        unknown_kinds[group].add(reason)
        typed = LedgerRow.model_validate({k: v for k, v in row.items() if k != "threshold"})
        if (
            row["economic_complete"]
            or reason not in row["reasons"]
            or context not in row["evidence_context"]
            or omission_fingerprint(row["threshold"], typed) not in omissions
        ):
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")

    for row in rows(root / "development_ledger.parquet"):
        threshold, path, fold, time = (
            row[k] for k in ("threshold", "path_id", "fold_id", "event_time")
        )
        if threshold not in cfg.threshold_grid or (path, fold) not in declared:
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        sealed = datetime.fromisoformat(declared[path, fold]["sealed_start"].replace("Z", "+00:00"))
        if time >= sealed or any(
            row.get(k) is not None and row[k] >= sealed
            for k in ("expiry", "affected_start", "affected_end")
        ):
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        key = threshold, path, fold, row["instrument"]
        if key in previous_time and time < previous_time[key]:
            raise SimulationError("PREDICTION_ORDER_INVALID")
        previous_time[key] = time
        require_close(row["q_before"], positions.get(key, 0.0), tolerance)
        positions[key] = row["q_after"]
        spot = dict(manifest["market_modes"]).get(row["instrument"]) == "spot"
        allowed = (0.0, weight) if spot else (-weight, 0.0, weight)
        if row["q_after"] not in allowed or row["q_before"] not in allowed:
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
        turnover = abs(row["q_after"] - row["q_before"])
        cost = turnover * cfg.round_trip_cost_bps / 2 / 10000
        require_close(row["turnover"], turnover, tolerance)
        require_close(row["cost"], cost, tolerance)
        require_close(row["net_pnl"], row["market_pnl"] - cost + row["funding_pnl"], tolerance)
        if inputs:
            item = source[path, fold]
            if (
                row["instrument"] not in item.universe
                or row["horizon_minutes"] != item.horizon_minutes
            ):
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            clock = clocks[path, fold]
            operation = row["cause"] != "DECISION_HOLD"
            if operation:
                index = operation_index[key]
                if index >= len(clock) or time != clock[index]:
                    raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
                operation_index[key] += 1
                next_time = clock[index + 1] if index + 1 < len(clock) else item.fold.validation_end
                minute_mark = time.second == 0 and time.microsecond == 0
                price = bars.get((path, fold, row["instrument"], time))
                prior = bars.get((path, fold, row["instrument"], time - minute))
                valuation_missing = bool(
                    row["q_before"] and minute_mark and (price is None or prior is None)
                )
                if valuation_missing:
                    missing(row, "EXECUTION_PRICE_MISSING", "valuation")
                expected_market = (
                    row["q_before"] * (price / prior - 1)
                    if row["q_before"] and minute_mark and not valuation_missing
                    else 0.0
                )
                require_close(row["market_pnl"], expected_market, tolerance)
                if (
                    row["q_after"]
                    and not spot
                    and cfg.funding_required
                    and next_time > time
                    and not interval_covered(item, row["instrument"], time, next_time)
                ):
                    missing(row, "FUNDING_DATA_UNAVAILABLE", "funding")
                rate = funding.get((path, fold, row["instrument"], time))
                # No payment is zero only when exposure is flat, policy excludes required
                # funding, or complete interval evidence explicitly attests the schedule.
                expected_funding = -row["q_after"] * rate if rate is not None and not spot else 0.0
                require_close(row["funding_pnl"], expected_funding, tolerance)
                requires_fill = (
                    row["cause"] in ("SIGNAL", "EXPIRY")
                    or (time == item.fold.validation_end and row["q_before"])
                    or row["q_after"] != row["q_before"]
                    or (
                        row["cause"] == "EXECUTION_PRICE_MISSING"
                        and "fill" in row["evidence_context"]
                    )
                )
                if requires_fill and price is None:
                    missing(row, "EXECUTION_PRICE_MISSING", "fill")
                    if row["q_after"] != row["q_before"]:
                        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
                if row["execution_price"] is not None:
                    if price is None:
                        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
                    require_close(row["execution_price"], price, tolerance)
            else:
                require_close(row["market_pnl"], 0.0, tolerance)
                require_close(row["funding_pnl"], 0.0, tolerance)
                if (
                    "EXECUTION_PRICE_MISSING" in row["reasons"]
                    and "fill" in row["evidence_context"]
                ):
                    missing(row, "EXECUTION_PRICE_MISSING", "fill")
        group = threshold, path, fold
        for index, name in enumerate(("market_pnl", "cost", "funding_pnl")):
            times[(*group, time)][index] += row[name]
            sums[group][index] += row[name]
        sums[group][3] += turnover
        count += 1
    if inputs:
        for (path, fold), clock in clocks.items():
            for threshold in cfg.threshold_grid:
                for instrument in cfg.universe:
                    if operation_index[threshold, path, fold, instrument] != len(clock):
                        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    known: dict[tuple[Any, ...], float] = defaultdict(lambda: 1.0)
    prefunding: dict[tuple[Any, ...], float] = defaultdict(lambda: 1.0)
    last_equity_time: dict[tuple[Any, ...], Any] = {}
    equity_index: dict[tuple[Any, ...], int] = defaultdict(int)
    for row in rows(root / "development_equity.parquet"):
        group = row["threshold"], row["path_id"], row["fold_id"]
        time = row["event_time"]
        if group[0] not in cfg.threshold_grid or group[1:] not in declared:
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if group in last_equity_time and time <= last_equity_time[group]:
            raise SimulationError("PREDICTION_ORDER_INVALID")
        last_equity_time[group] = time
        if inputs:
            clock, index = clocks[group[1:]], equity_index[group]
            if index >= len(clock) or clock[index] != time:
                raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
            equity_index[group] += 1
        m, c, f = times.pop((*group, time), [0.0, 0.0, 0.0])
        known[group] += m - c + f
        prefunding[group] += m - c
        for name, value in (
            ("market_pnl", m),
            ("cost", c),
            ("funding_pnl", f),
            ("known_equity", known[group]),
            ("pre_funding_equity", prefunding[group]),
        ):
            require_close(row[name], value, tolerance)
        if group in unknown_at and time >= unknown_at[group] and row["economic_complete"]:
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
        if row["economic_complete"]:
            require_close(row["equity"], known[group], tolerance)
            require_close(row["net_pnl"], m - c + f, tolerance)
        elif row["equity"] is not None or row["net_pnl"] is not None:
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    if times or (
        inputs
        and any(
            equity_index[t, p, f] != len(clock)
            for (p, f), clock in clocks.items()
            for t in cfg.threshold_grid
        )
    ):
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    reconciliation = json.loads((root / "accounting_reconciliation.json").read_bytes())
    reconciled = set()
    for row in reconciliation["paths"]:
        group = row["threshold"], row["path_id"], row["fold_id"]
        if group in reconciled:
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
        reconciled.add(group)
        m, c, f, _ = sums[group]
        require_close(row["known_market_pnl"], m, tolerance)
        require_close(row["cost"], c, tolerance)
        require_close(row["known_funding_pnl"], f, tolerance)
        require_close(row["reconciliation_error"], known[group] - (1 + m - c + f), tolerance)
        if group in unknown_at:
            if row["economic_complete"] or row["net_pnl"] is not None:
                raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
            if (
                "FUNDING_DATA_UNAVAILABLE" in unknown_kinds[group]
                and row["funding_pnl"] is not None
                or "EXECUTION_PRICE_MISSING" in unknown_kinds[group]
                and row["market_pnl"] is not None
                and group in valuation_omission_groups
            ):
                raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
            if any(row["reason_counts"].get(reason, 0) <= 0 for reason in unknown_kinds[group]):
                raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
        if row["net_pnl"] is not None:
            require_close(row["net_pnl"], m - c + f, tolerance)
        if row["economic_complete"] and any(q for key, q in positions.items() if key[:3] == group):
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    if inputs and reconciled != {(t, p, f) for p, f in source for t in cfg.threshold_grid}:
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    unknown_thresholds = {g[0] for g in unknown_at}
    candidate_thresholds = []
    for row in rows(root / "policy_candidate_metrics.parquet"):
        candidate_thresholds.append(row["threshold"])
        expected_turnover = sum(v[3] for k, v in sums.items() if k[0] == row["threshold"])
        require_close(row["turnover"], expected_turnover, tolerance)
        if row["threshold"] in unknown_thresholds and (
            row["economic_complete"] or row["primary_score"] is not None
        ):
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    if sorted(candidate_thresholds) != list(cfg.threshold_grid) or (
        selected is not None and selected["threshold"] in unknown_thresholds
    ):
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    return {
        "content_id": manifest["content_id"],
        "ledger_rows": count,
        "source_prices_verified": bool(inputs),
        "source_economics_verified": bool(inputs),
        "status": manifest["status"],
        "phase6_eligible": manifest["phase6_eligible"],
        "locked_oos_state": "SEALED/NOT_EVALUATED",
    }


def main() -> None:
    started = time.monotonic()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dataset-root",
        type=Path,
        default=Path("D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b"),
    )
    parser.add_argument(
        "--phase04-root",
        type=Path,
        default=Path("D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea"),
    )
    parser.add_argument(
        "--phase05-root",
        type=Path,
        default=Path("D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220"),
    )
    parser.add_argument("--artifact", type=Path)
    parser.add_argument("--check-replay", action="store_true")
    parser.add_argument("--funding-artifact", type=Path)
    args = parser.parse_args()
    if args.funding_artifact and not args.check_replay:
        parser.error("--funding-artifact requires --check-replay")
    handoff = load_research_handoff(args.dataset_root, args.phase04_root, args.phase05_root)
    report: dict[str, Any] = {
        "generation_id": handoff.generation_id,
        "paired_units": len(handoff.units),
        "horizon_outcomes": handoff.horizons,
        "locked_oos_state": "SEALED/NOT_EVALUATED",
    }
    inputs: tuple[ReplayInputs, ...] = ()
    if args.check_replay:
        config = (
            SimulationConfig.model_validate(load_policy_artifact(args.artifact)["config"])
            if args.artifact
            else SimulationConfig(
                horizon_minutes=5,
                universe=("BTCUSDT",),
                mandatory_conditions=("bounded_delay", "partial_core_window"),
            )
        )
        inputs = prepare_replay(handoff, config, funding_artifact=args.funding_artifact)
        report["replay_folds_paths"] = len(inputs)
        report["replay_predictions"] = sum(len(i.predictions) for i in inputs)
        report["prediction_status_counts"] = dict(
            Counter(p.status for i in inputs for p in i.predictions)
        )
        report["prediction_role_counts"] = dict(
            Counter(p.role for i in inputs for p in i.predictions)
        )
        report["fold_evidence"] = handoff.evidence
    if args.artifact:
        report["artifact"] = verify_artifact(args.artifact, inputs)
    report["preparation_resource_observation"] = {
        "elapsed_seconds": time.monotonic() - started,
        "pid": psutil.Process().pid,
        "final_rss_bytes": psutil.Process().memory_info().rss,
        "threads": 1,
        "scope": "source_preparation_not_strategy_metrics",
        "rss_is_sample_not_peak": True,
    }
    print(json.dumps(report, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
