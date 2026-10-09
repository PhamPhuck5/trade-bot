from __future__ import annotations

from collections import Counter
from datetime import timedelta

from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.simulation.accounting import execution_cost, market_return, require_finite_pnl
from predict_engine.simulation.contracts import (
    PolicyConfig,
    ReplayAuthorization,
    ReplayInputs,
    SimulationError,
)
from predict_engine.simulation.inputs import guard_computed_times
from predict_engine.simulation.ledger import Finite
from predict_engine.simulation.policy import target_intent
from predict_engine.simulation.simulator import check_policy, funding_covered


class EventStudyRow(FrozenModel):
    fold_id: str
    path_id: str
    horizon_minutes: int
    instrument: str
    decision_time: UtcDateTime
    entry_time: UtcDateTime
    exit_time: UtcDateTime
    role: str
    condition: tuple[str, ...]
    warnings: tuple[str, ...]
    quality_tier: str | None
    gap_profile: str | None
    market_bucket: str | None
    score_bucket: str
    intent: int | None
    gross_return: Finite | None
    cost: Finite | None
    funding_return: Finite | None
    net_return: Finite | None
    hit_outside_costs: bool | None
    reasons: tuple[str, ...]


class EventStudySlice(FrozenModel):
    dimension: str
    value: str
    event_count: int
    completed_count: int
    mean_gross_return: Finite | None
    mean_net_return: Finite | None
    hit_rate: Finite | None


class EventStudyResult(FrozenModel):
    events: tuple[EventStudyRow, ...]
    slices: tuple[EventStudySlice, ...]
    reason_counts: dict[str, int]
    prediction_count: int
    decision_count: int
    abstention_count: int
    coverage: Finite
    complete: bool
    net_evaluable: bool


def event_study(
    inputs: ReplayInputs, policy: PolicyConfig, *, authorization: ReplayAuthorization | None = None
) -> EventStudyResult:
    """Independent signed event returns; overlapping events never form a capital curve."""
    check_policy(inputs, policy, authorization=authorization)
    cfg = policy.config
    minute = timedelta(minutes=1)
    bars = {(b.instrument, b.bar_start): b for b in inputs.bars}
    events: list[EventStudyRow] = []
    counts: Counter[str] = Counter()
    abstentions = 0
    for event in inputs.predictions:
        if int((event.decision_time - inputs.fold.validation_start) / minute) % cfg.cadence_minutes:
            continue
        reasons: list[str] = []
        try:
            intent = target_intent(event, policy.threshold)
        except SimulationError as error:
            if error.code != "MARKET_MODE_UNSUPPORTED":
                raise
            intent = None
            reasons.append(error.code)
        entry_bar = event.decision_time + timedelta(minutes=cfg.execution_delay_minutes)
        exit_bar = entry_bar + timedelta(minutes=cfg.horizon_minutes)
        entry_time, exit_time = entry_bar + minute, exit_bar + minute
        within_window = guard_computed_times(
            inputs, (entry_time, exit_time), authorization=authorization
        )
        gross = cost = funding = net = None
        if intent is None or intent == 0:
            abstentions += 1
            if intent is None and not reasons:
                reasons.append(event.status if event.status != "PASS" else "NO_PREDICTION")
        else:
            entry, exit_ = (
                bars.get((event.instrument, entry_bar)),
                bars.get((event.instrument, exit_bar)),
            )
            if (
                not within_window
                or entry is None
                or exit_ is None
                or entry.vwap is None
                or exit_.vwap is None
                or entry.available_time > entry_time
                or exit_.available_time > exit_time
            ):
                reasons.append("EXECUTION_PRICE_MISSING")
            else:
                gross = market_return(intent, entry.vwap, exit_.vwap)
                cost = execution_cost(0, intent, round_trip_bps=cfg.round_trip_cost_bps) * 2
                if (
                    event.market_type != "spot"
                    and cfg.funding_required
                    and not funding_covered(inputs, event.instrument, entry_time, exit_time)
                ):
                    reasons.append("FUNDING_DATA_UNAVAILABLE")
                else:
                    funding = (
                        0.0
                        if event.market_type == "spot"
                        else sum(
                            -intent * f.rate
                            for f in inputs.funding
                            if f.instrument == event.instrument
                            and entry_time <= f.event_time < exit_time
                        )
                    )
                    net = gross - cost + funding
        require_finite_pnl(gross, cost, funding, net)
        counts.update(reasons)
        score = event.fused_score
        bucket = "missing" if score is None else f"{int(abs(score) * 10) / 10:.1f}"
        events.append(
            EventStudyRow(
                fold_id=event.fold_id,
                path_id=event.path_id,
                horizon_minutes=event.horizon_minutes,
                instrument=event.instrument,
                decision_time=event.decision_time,
                entry_time=entry_time,
                exit_time=exit_time,
                role=event.role,
                condition=event.condition,
                warnings=event.warnings,
                quality_tier=event.quality_tier,
                gap_profile=event.gap_profile,
                market_bucket=event.market_bucket,
                score_bucket=bucket,
                intent=intent,
                gross_return=gross,
                cost=cost,
                funding_return=funding,
                net_return=net,
                hit_outside_costs=(
                    gross > cost if gross is not None and cost is not None else None
                ),
                reasons=tuple(reasons),
            )
        )
    groups: dict[tuple[str, str], list[EventStudyRow]] = {}
    for row in events:
        for dimension in (
            "instrument",
            "role",
            "quality_tier",
            "gap_profile",
            "market_bucket",
            "score_bucket",
        ):
            groups.setdefault((dimension, str(getattr(row, dimension))), []).append(row)
        for condition in row.condition:
            groups.setdefault(("condition", condition), []).append(row)
    slices: list[EventStudySlice] = []
    for (dimension, value), rows in sorted(groups.items()):
        gross_values = [r.gross_return for r in rows if r.gross_return is not None]
        net_values = [r.net_return for r in rows if r.net_return is not None]
        hits = [r.hit_outside_costs for r in rows if r.hit_outside_costs is not None]
        slices.append(
            EventStudySlice(
                dimension=dimension,
                value=value,
                event_count=len(rows),
                completed_count=len(net_values),
                mean_gross_return=sum(gross_values) / len(gross_values) if gross_values else None,
                mean_net_return=sum(net_values) / len(net_values) if net_values else None,
                hit_rate=sum(hits) / len(hits) if hits else None,
            )
        )
    minutes = int((inputs.fold.validation_end - inputs.fold.validation_start) / minute)
    decision_count = ((minutes + cfg.cadence_minutes - 1) // cfg.cadence_minutes) * len(
        inputs.universe
    )
    completed = sum(r.net_return is not None for r in events)
    complete = not any(
        counts.get(reason, 0) for reason in ("EXECUTION_PRICE_MISSING", "FUNDING_DATA_UNAVAILABLE")
    )
    return EventStudyResult(
        events=tuple(events),
        slices=tuple(slices),
        reason_counts=dict(counts),
        prediction_count=len(events),
        decision_count=decision_count,
        abstention_count=abstentions,
        coverage=completed / decision_count if decision_count else 0,
        complete=complete,
        net_evaluable=complete,
    )
