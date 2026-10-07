"""Independent Phase 5.5 publication/accounting verifier; no model training or inference."""

from __future__ import annotations

import argparse
import json
import math
import time
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path
from typing import Any

import psutil
import pyarrow.parquet as pq

from predict_engine.simulation.artifacts import load_policy_artifact
from predict_engine.simulation.contracts import ReplayInputs, SimulationConfig, SimulationError
from predict_engine.simulation.handoff import load_research_handoff
from predict_engine.simulation.replay_source import prepare_replay


def rows(path: Path) -> Any:
    for batch in pq.ParquetFile(path).iter_batches(batch_size=4096, use_threads=False):
        yield from batch.to_pylist()


def require_close(actual: float, expected: float, tolerance: float) -> None:
    if not math.isfinite(actual) or abs(actual - expected) > tolerance:
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")


def verify_artifact(root: Path, inputs: tuple[ReplayInputs, ...] = ()) -> dict[str, Any]:
    """Recompute row cost/turnover, chronological exposure, marks/payments and equity sums.

    Without inputs the verifier checks accounting/publication only; source price/payment
    verification requires the separately checked development adapter inputs.
    """
    manifest = load_policy_artifact(root)
    cfg = SimulationConfig.model_validate(manifest["config"])
    tolerance = cfg.accounting_atol
    source = {(i.path_id, i.fold.fold_id): i for i in inputs}
    declared = {(f["path_id"], f["fold_id"]): f for f in manifest["folds"]}
    if inputs and set(source) != set(declared):
        raise SimulationError("FOLD_MANIFEST_MISMATCH")
    if manifest["candidate_grid"] != list(cfg.threshold_grid):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    selected = manifest["selected_policy"]
    if selected is not None and selected["threshold"] not in cfg.threshold_grid:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    bars = {
        (i.path_id, i.fold.fold_id, b.instrument, b.available_time): b.vwap
        for i in inputs
        for b in i.bars
    }
    funding = {
        (i.path_id, i.fold.fold_id, f.instrument, f.event_time): f.rate
        for i in inputs
        for f in i.funding
    }
    positions: dict[tuple[Any, ...], float] = {}
    previous_time: dict[tuple[Any, ...], Any] = {}
    times: dict[tuple[Any, ...], list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0])
    sums: dict[tuple[Any, ...], list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0])
    count = 0
    weight = 1 / len(cfg.universe)
    for row in rows(root / "development_ledger.parquet"):
        threshold, path, fold = row["threshold"], row["path_id"], row["fold_id"]
        time = row["event_time"]
        if threshold not in cfg.threshold_grid or (path, fold) not in declared:
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        sealed = __import__("datetime").datetime.fromisoformat(
            declared[path, fold]["sealed_start"].replace("Z", "+00:00")
        )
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
        allowed = (
            (0.0, weight)
            if dict(manifest["market_modes"]).get(row["instrument"]) == "spot"
            else (-weight, 0.0, weight)
        )
        if row["q_after"] not in allowed or row["q_before"] not in allowed:
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
        turnover = abs(row["q_after"] - row["q_before"])
        cost = turnover * cfg.round_trip_cost_bps / 2 / 10000
        require_close(row["turnover"], turnover, tolerance)
        require_close(row["cost"], cost, tolerance)
        require_close(row["net_pnl"], row["market_pnl"] - cost + row["funding_pnl"], tolerance)
        if inputs:
            item = source[path, fold]
            if row["instrument"] not in item.universe:
                raise SimulationError("DATASET_MANIFEST_MISMATCH")
            price = bars.get((path, fold, row["instrument"], time))
            prior = bars.get((path, fold, row["instrument"], time - timedelta(minutes=1)))
            expected_market = (
                row["q_before"] * (price / prior - 1)
                if price is not None and prior is not None
                else 0.0
            )
            require_close(row["market_pnl"], expected_market, tolerance)
            rate = funding.get((path, fold, row["instrument"], time), 0.0)
            require_close(row["funding_pnl"], -row["q_after"] * rate, tolerance)
            if row["execution_price"] is not None:
                if price is None:
                    raise SimulationError("EXECUTION_PRICE_MISSING")
                require_close(row["execution_price"], price, tolerance)
        group = threshold, path, fold
        timestamp = (*group, time)
        for index, name in enumerate(("market_pnl", "cost", "funding_pnl")):
            times[timestamp][index] += row[name]
            sums[group][index] += row[name]
        sums[group][3] += turnover
        count += 1
    known: dict[tuple[Any, ...], float] = defaultdict(lambda: 1.0)
    prefunding: dict[tuple[Any, ...], float] = defaultdict(lambda: 1.0)
    last_equity_time: dict[tuple[Any, ...], Any] = {}
    for row in rows(root / "development_equity.parquet"):
        group = row["threshold"], row["path_id"], row["fold_id"]
        time = row["event_time"]
        if group[0] not in cfg.threshold_grid or group[1:] not in declared:
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if group in last_equity_time and time <= last_equity_time[group]:
            raise SimulationError("PREDICTION_ORDER_INVALID")
        last_equity_time[group] = time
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
        if row["economic_complete"]:
            require_close(row["equity"], known[group], tolerance)
            require_close(row["net_pnl"], m - c + f, tolerance)
        elif row["equity"] is not None or row["net_pnl"] is not None:
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    if times:
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    reconciliation = json.loads((root / "accounting_reconciliation.json").read_bytes())
    for row in reconciliation["paths"]:
        group = row["threshold"], row["path_id"], row["fold_id"]
        m, c, f, _ = sums[group]
        require_close(row["known_market_pnl"], m, tolerance)
        require_close(row["cost"], c, tolerance)
        require_close(row["known_funding_pnl"], f, tolerance)
        require_close(row["reconciliation_error"], known[group] - (1 + m - c + f), tolerance)
        if row["net_pnl"] is not None:
            require_close(row["net_pnl"], m - c + f, tolerance)
        if row["economic_complete"] and any(q for key, q in positions.items() if key[:3] == group):
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    for row in rows(root / "policy_candidate_metrics.parquet"):
        expected_turnover = sum(v[3] for k, v in sums.items() if k[0] == row["threshold"])
        require_close(row["turnover"], expected_turnover, tolerance)
    return {
        "content_id": manifest["content_id"],
        "ledger_rows": count,
        "source_prices_verified": bool(inputs),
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
    args = parser.parse_args()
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
        inputs = prepare_replay(handoff, config)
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
