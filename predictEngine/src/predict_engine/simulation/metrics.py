from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import timedelta
from math import fsum
from statistics import median
from typing import Any

from predict_engine.simulation.accounting import require_finite_pnl
from predict_engine.simulation.contracts import (
    PolicyConfig,
    ReplayAuthorization,
    ReplayInputs,
    SimulationError,
)
from predict_engine.simulation.inputs import guard_computed_times
from predict_engine.simulation.ledger import ReplayResult
from predict_engine.simulation.simulator import check_policy

DAILY_ALLOCATION = "prior_interval_market_actual_time_cash_terminal_last_day_v1"
AGGREGATION = "median_fold_median_daily_net_constant_notional_v1"


@dataclass(frozen=True)
class CandidateMetrics:
    threshold: float
    primary_score: float | None
    max_drawdown: float | None
    turnover: float
    supported: bool
    economic_complete: bool
    failures: tuple[str, ...] = ()
    folds: tuple[dict[str, Any], ...] = ()
    paths: tuple[dict[str, Any], ...] = ()
    paired_support: bool = False
    canonical_config: str = ""


def finite_sum(values: list[float]) -> float:
    try:
        result = fsum(values)
    except (OverflowError, ValueError) as exc:
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED") from exc
    require_finite_pnl(result)
    return result


def fold_metrics(
    inputs: ReplayInputs,
    replay: ReplayResult,
    policy: PolicyConfig,
    *,
    authorization: ReplayAuthorization | None = None,
) -> dict[str, Any]:
    """Report one reset capital path, with terminal cash assigned to its operating day."""
    config = policy.config
    check_policy(inputs, policy, authorization=authorization)
    require_finite_pnl(replay.reconciliation_error)
    if abs(replay.reconciliation_error) > config.accounting_atol:
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    timestamps = tuple(
        stamp
        for row in (*replay.ledger, *replay.omissions)
        for stamp in (row.event_time, row.expiry, row.affected_start, row.affected_end)
        if stamp is not None
    ) + tuple(row.event_time for row in replay.equity)
    if not guard_computed_times(inputs, timestamps, authorization=authorization):
        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
    start, end = inputs.fold.validation_start, inputs.fold.validation_end
    daily: dict[str, list[float]] = defaultdict(list)
    durations: dict[str, float] = {}
    day = start.replace(hour=0, minute=0, second=0, microsecond=0)
    while day < end:
        durations[day.date().isoformat()] = (
            min(end, day + timedelta(days=1)) - max(start, day)
        ).total_seconds()
        day += timedelta(days=1)
    for row in replay.equity[1:]:
        stamp = min(row.event_time, end - timedelta(microseconds=1))
        if row.net_pnl is not None:
            market_stamp = min(
                max(start, row.event_time - timedelta(microseconds=1)),
                end - timedelta(microseconds=1),
            )
            daily[market_stamp.date().isoformat()].append(row.market_pnl)
            daily[stamp.date().isoformat()].extend((-row.cost, row.funding_pnl))
    complete = replay.net_evaluable and replay.net_pnl is not None
    returns = {date: finite_sum(daily[date]) if complete else None for date in durations}
    peak = 1.0
    drawdown = 0.0
    if complete:
        for row in replay.equity:
            if row.equity is None:
                complete = False
                break
            require_finite_pnl(row.equity)
            peak = max(peak, row.equity)
            drawdown = max(drawdown, peak - row.equity)
    if not complete:
        returns = {date: None for date in durations}
    elif (
        replay.net_pnl is not None
        and abs(finite_sum([v for v in returns.values() if v is not None]) - replay.net_pnl)
        > config.accounting_atol
    ):
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    valid = [
        p
        for p in inputs.predictions
        if p.status == "PASS"
        and p.fused_score is not None
        and int((p.decision_time - start).total_seconds()) % (config.cadence_minutes * 60) == 0
    ]
    instruments = Counter(p.instrument for p in valid)
    operating = [
        r
        for r in replay.ledger
        if r.cause == "SIGNAL"
        and r.execution_price is not None
        and r.event_time < end
        and r.role is not None
    ]
    roles = Counter(r.role for r in operating)
    conditions = Counter(c for r in operating if r.role == "fallback" for c in r.condition)
    transitions: list[dict[str, Any]] = []
    role_durations: dict[str, float] = defaultdict(float)
    gaps: list[dict[str, Any]] = []
    for instrument in config.universe:
        sequence = sorted(
            (r for r in operating if r.instrument == instrument), key=lambda r: r.event_time
        )
        previous = None
        previous_supported_end = None
        for index, packet in enumerate(sequence):
            next_time = sequence[index + 1].event_time if index + 1 < len(sequence) else end
            # Flat SIGNALs have no position expiry, but still have bounded role support.
            role_expiry = packet.event_time + timedelta(minutes=config.horizon_minutes)
            supported_end = min(next_time, end, packet.expiry or role_expiry)
            assert packet.role is not None
            role_durations[packet.role] += (supported_end - packet.event_time).total_seconds()
            if supported_end < next_time:
                gaps.append(
                    {
                        "instrument": instrument,
                        "start": supported_end.isoformat(),
                        "end": next_time.isoformat(),
                    }
                )
            if (
                previous is not None
                and previous.role != packet.role
                and previous_supported_end is not None
                and previous_supported_end >= packet.event_time
            ):
                transitions.append(
                    {
                        "instrument": instrument,
                        "from": previous.role,
                        "to": packet.role,
                        "event_time": packet.event_time.isoformat(),
                    }
                )
            previous = packet
            previous_supported_end = supported_end
    coverage = len(valid) / replay.decision_count if replay.decision_count else 0.0
    failures = []
    for failed, reason in (
        (len(durations) < config.min_calendar_days_per_fold, "INSUFFICIENT_CALENDAR_DAYS"),
        (len(valid) < config.min_predictions_per_fold, "INSUFFICIENT_PREDICTIONS"),
        (
            replay.completed_trades < config.min_completed_trades_per_fold,
            "INSUFFICIENT_COMPLETED_TRADES",
        ),
        (coverage < config.min_coverage, "INSUFFICIENT_COVERAGE"),
        (not complete, "INCOMPLETE_ECONOMIC_EVIDENCE"),
        (
            abs(replay.reconciliation_error) > config.accounting_atol,
            "ACCOUNTING_RECONCILIATION_FAILED",
        ),
    ):
        if failed:
            failures.append(reason)
    turnover = finite_sum([r.turnover for r in replay.ledger])
    require_finite_pnl(drawdown, coverage, turnover)
    score = median([float(v) for v in returns.values() if v is not None]) if complete else None
    require_finite_pnl(score)
    return {
        "fold_id": inputs.fold.fold_id,
        "path_id": inputs.path_id,
        "daily_net_returns": returns,
        "daily_operating_seconds": durations,
        "median_daily_net_return": score,
        "max_drawdown": drawdown if complete else None,
        "turnover": turnover,
        "completed_trades": replay.completed_trades,
        "distinct_predictions": len({(p.instrument, p.decision_time) for p in valid}),
        "calendar_days": len(durations),
        "coverage": coverage,
        "instrument_support": dict(instruments),
        "role_support": dict(roles),
        "condition_support": dict(conditions),
        "role_transitions": transitions,
        "role_duration_seconds": dict(role_durations),
        "gaps": gaps,
        "decision_hold_reason_counts": dict(
            Counter(
                reason for r in replay.ledger if r.cause == "DECISION_HOLD" for reason in r.reasons
            )
        ),
        "daily_allocation_version": DAILY_ALLOCATION,
        "economic_complete": complete,
        "support_failures": failures,
    }


def candidate_metrics(folds: tuple[dict[str, Any], ...], policy: PolicyConfig) -> CandidateMetrics:
    """Score each scenario independently, then use worst path evidence for a shared threshold."""
    paths = []
    all_failures = []
    paired = True
    for path_id in sorted({f["path_id"] for f in folds}):
        rows = [f for f in folds if f["path_id"] == path_id]
        failures = sorted({reason for f in rows for reason in f["support_failures"]})
        config = policy.config
        complete = all(f["economic_complete"] for f in rows)
        supported_fold_count = sum(not f["support_failures"] for f in rows)
        if supported_fold_count < config.min_folds:
            failures.append("INSUFFICIENT_FOLDS")
        instruments: Counter[str] = Counter()
        conditions: Counter[str] = Counter()
        roles: Counter[str] = Counter()
        transitions: set[tuple[str, str]] = set()
        for row in rows:
            instruments.update(row["instrument_support"])
            conditions.update(row["condition_support"])
            roles.update(row["role_support"])
            transitions.update((t["from"], t["to"]) for t in row["role_transitions"])
        if any(instruments[i] < config.min_predictions_per_instrument for i in config.universe):
            failures.append("INSUFFICIENT_INSTRUMENT_SUPPORT")
        if any(
            conditions[c] < config.min_predictions_per_condition
            for c in config.mandatory_conditions
        ):
            failures.append("INSUFFICIENT_CONDITION_SUPPORT")
        paired_path = bool(
            roles["primary"]
            and roles["fallback"]
            and {("primary", "fallback"), ("fallback", "primary")} <= transitions
        )
        if config.require_role_transitions and not paired_path:
            failures.append("INSUFFICIENT_ROLE_TRANSITIONS")
        paired = paired and paired_path
        scores = [f["median_daily_net_return"] for f in rows]
        score = median(scores) if complete else None
        drawdown = max(f["max_drawdown"] for f in rows) if complete else None
        turnover = finite_sum([f["turnover"] for f in rows])
        require_finite_pnl(score, drawdown, turnover)
        paths.append(
            {
                "path_id": path_id,
                "fold_count": len(rows),
                "supported_fold_count": supported_fold_count,
                "primary_score": score,
                "max_drawdown": drawdown,
                "turnover": turnover,
                "economic_complete": complete,
                "support_failures": sorted(set(failures)),
                "paired_support": paired_path,
            }
        )
        all_failures.extend(failures)
    complete = bool(paths) and all(p["economic_complete"] for p in paths)
    if not paths:
        all_failures.append("INSUFFICIENT_FOLDS")
    from predict_engine.simulation.artifacts import canonical

    return CandidateMetrics(
        threshold=policy.threshold,
        primary_score=min(p["primary_score"] for p in paths) if complete else None,
        max_drawdown=max(p["max_drawdown"] for p in paths) if complete else None,
        turnover=finite_sum([p["turnover"] for p in paths]),
        supported=not all_failures,
        economic_complete=complete,
        failures=tuple(sorted(set(all_failures))),
        folds=folds,
        paths=tuple(paths),
        paired_support=bool(paths) and paired,
        canonical_config=canonical(policy.model_dump(mode="json")).decode(),
    )
