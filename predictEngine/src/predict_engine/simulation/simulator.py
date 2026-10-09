from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta

from predict_engine.simulation.accounting import execution_cost, market_return, require_finite_pnl
from predict_engine.simulation.contracts import (
    PolicyConfig,
    PredictionEvent,
    ReplayAuthorization,
    ReplayInputs,
    SimulationError,
)
from predict_engine.simulation.inputs import (
    _AuthenticatedReplay,
    _validate_inputs,
    authenticate_replay,
)
from predict_engine.simulation.ledger import EquityRow, LedgerRow, ReplayResult
from predict_engine.simulation.policy import target_intent


def check_policy(
    inputs: ReplayInputs, policy: PolicyConfig, *, authorization: ReplayAuthorization | None = None
) -> None:
    _check_policy(inputs, policy, authorization=authorization)


def _check_policy(
    inputs: ReplayInputs, policy: PolicyConfig, *, authorization: ReplayAuthorization | None = None
) -> _AuthenticatedReplay:
    authenticate_replay(inputs, authorization, policy)
    _validate_inputs(inputs)
    if (
        inputs.universe != policy.config.universe
        or inputs.horizon_minutes != policy.config.horizon_minutes
    ):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")

    market_types: dict[str, str] = {}
    for prediction in inputs.predictions:
        prior = market_types.setdefault(prediction.instrument, prediction.market_type)
        if prior != prediction.market_type:
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    return _AuthenticatedReplay(inputs)


def funding_covered(inputs: ReplayInputs, instrument: str, start: datetime, end: datetime) -> bool:
    cursor = start
    for span in sorted(inputs.funding_coverage, key=lambda x: x.start):
        if span.instrument == instrument and span.complete and span.start <= cursor < span.end:
            cursor = max(cursor, span.end)
    return cursor >= end


def simulate(
    inputs: ReplayInputs, policy: PolicyConfig, *, authorization: ReplayAuthorization | None = None
) -> ReplayResult:
    """Replay canonical bar-end marks, fills, then payments, with fixed weighted exposure."""
    invocation = _check_policy(inputs, policy, authorization=authorization)
    cfg = policy.config
    minute = timedelta(minutes=1)
    start, end = inputs.fold.validation_start, inputs.fold.validation_end
    if not invocation.guard((end,)):
        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
    weight = 1 / len(inputs.universe)
    bars = {(b.instrument, b.bar_start + minute): b for b in inputs.bars}
    predictions = {(p.instrument, p.decision_time): p for p in inputs.predictions}
    payments = {(f.instrument, f.event_time): f for f in inputs.funding}
    positions = dict.fromkeys(inputs.universe, 0)
    last_price: dict[str, float | None] = dict.fromkeys(inputs.universe, None)
    expiry = dict.fromkeys(inputs.universe, end)
    held_market: dict[str, str | None] = dict.fromkeys(inputs.universe, None)
    held_event: dict[str, PredictionEvent | None] = dict.fromkeys(inputs.universe, None)
    pending: dict[tuple[str, datetime], PredictionEvent] = {}
    ledger: list[LedgerRow] = []
    equity: list[EquityRow] = []
    counts: Counter[str] = Counter()
    complete = True
    net_evaluable = True
    completed = 0
    decision_count = 0
    market_complete = funding_complete = True
    known_equity = pre_funding_equity = 1.0
    minute_times = {start + n * minute for n in range(int((end - start) / minute) + 1)}
    event_times = sorted(minute_times | {f.event_time for f in inputs.funding})
    for index, time in enumerate(event_times):
        is_minute = time in minute_times
        next_time = event_times[index + 1] if index + 1 < len(event_times) else end
        row_start = len(ledger)
        for instrument in inputs.universe:
            before = positions[instrument] * weight
            bar = bars.get((instrument, time))
            price = bar.vwap if bar is not None and bar.available_time <= time else None
            market = 0.0
            reasons: list[str] = []
            contexts: list[str] = []
            previous_price = last_price[instrument]
            if is_minute and time > start and positions[instrument]:
                if price is None or previous_price is None:
                    counts["EXECUTION_PRICE_MISSING"] += 1
                    reasons.append("EXECUTION_PRICE_MISSING")
                    contexts.append("valuation")
                    complete = market_complete = False
                else:
                    market = market_return(before, previous_price, price)
            # Never bridge a missing valuation with a later return.
            if is_minute:
                last_price[instrument] = price
            event = pending.pop((instrument, time), None)
            metadata = event or held_event[instrument]
            cause = "SIGNAL" if event is not None else ("MARK" if is_minute else "FUNDING")
            intent = target_intent(event, policy.threshold) if event is not None else None
            if (
                is_minute
                and intent is None
                and positions[instrument]
                and time >= expiry[instrument]
            ):
                intent, cause = 0, "EXPIRY"
            terminal_discard = time == end and event is not None
            if time == end and (positions[instrument] or terminal_discard):
                intent = 0 if positions[instrument] else None
                cause = "TERMINAL"
            cost = turnover = 0.0
            if intent is not None:
                if price is None:
                    cause = "EXECUTION_PRICE_MISSING"
                    counts[cause] += 1
                    reasons.append(cause)
                    contexts.append("fill")
                    complete = False
                else:
                    old = positions[instrument]
                    positions[instrument] = intent
                    if event is not None:
                        held_market[instrument] = event.market_type
                        held_event[instrument] = event
                    turnover = abs(intent - old) * weight
                    cost = execution_cost(
                        before, intent * weight, round_trip_bps=cfg.round_trip_cost_bps
                    )
                    if old and intent != old:
                        completed += 1
                    if event is not None:
                        expiry[instrument] = min(
                            end,
                            event.decision_time
                            + timedelta(
                                minutes=cfg.horizon_minutes + 1 + cfg.execution_delay_minutes
                            ),
                        )
            funding = 0.0
            after = positions[instrument] * weight
            payment = payments.get((instrument, time))
            if after and held_market[instrument] != "spot" and cfg.funding_required:
                interval_end = next_time
                if interval_end > time and not funding_covered(
                    inputs, instrument, time, interval_end
                ):
                    counts["FUNDING_DATA_UNAVAILABLE"] += 1
                    reasons.append("FUNDING_DATA_UNAVAILABLE")
                    contexts.append("funding")
                    net_evaluable = funding_complete = False
            if payment is not None and held_market[instrument] != "spot":
                funding = -after * payment.rate
            if time > start or intent is not None:
                ledger.append(
                    LedgerRow(
                        fold_id=inputs.fold.fold_id,
                        path_id=inputs.path_id,
                        horizon_minutes=inputs.horizon_minutes,
                        instrument=instrument,
                        event_time=time,
                        q_before=before,
                        q_after=after,
                        cause=cause,
                        role=metadata.role if metadata else None,
                        condition=metadata.condition if metadata else (),
                        warnings=(metadata.warnings if metadata else ())
                        + (("END_OF_FOLD",) if terminal_discard else ()),
                        execution_price=price,
                        turnover=turnover,
                        cost=cost,
                        market_pnl=market,
                        funding_pnl=funding,
                        net_pnl=market - cost + funding,
                        expiry=expiry[instrument] if positions[instrument] else None,
                        reasons=tuple(reasons),
                        economic_complete=not reasons,
                        evidence_context=tuple(contexts)
                        + (("decision",) if terminal_discard else ()),
                        affected_start=time - minute if "valuation" in contexts else time,
                        affected_end=next_time if "funding" in contexts else time,
                    )
                )
            if not positions[instrument]:
                held_event[instrument] = None
            if is_minute and time < end and int((time - start) / minute) % cfg.cadence_minutes == 0:
                decision_count += 1
                prediction = predictions.get((instrument, time))
                hold_reason: str | None = None
                if prediction is None:
                    counts["NO_PREDICTION"] += 1
                    hold_reason = "NO_PREDICTION"
                else:
                    try:
                        target = target_intent(prediction, policy.threshold)
                    except SimulationError as error:
                        if error.code != "MARKET_MODE_UNSUPPORTED":
                            raise
                        target = None
                        hold_reason = error.code
                    if target is None:
                        hold_reason = hold_reason or (
                            prediction.status if prediction.status != "PASS" else "NO_PREDICTION"
                        )
                        counts[hold_reason] += 1
                    else:
                        due = time + timedelta(minutes=1 + cfg.execution_delay_minutes)
                        if due <= end:
                            pending[(instrument, due)] = prediction
                        else:
                            counts["EXECUTION_PRICE_MISSING"] += 1
                            complete = False
                            hold_reason = "EXECUTION_PRICE_MISSING"
                if hold_reason is not None:
                    ledger.append(
                        LedgerRow(
                            fold_id=inputs.fold.fold_id,
                            path_id=inputs.path_id,
                            horizon_minutes=inputs.horizon_minutes,
                            instrument=instrument,
                            event_time=time,
                            q_before=after,
                            q_after=after,
                            cause="DECISION_HOLD",
                            role=prediction.role if prediction else None,
                            condition=prediction.condition if prediction else (),
                            warnings=prediction.warnings if prediction else (),
                            reasons=(hold_reason,),
                            evidence_context=("fill",)
                            if hold_reason == "EXECUTION_PRICE_MISSING"
                            else ("decision",),
                            economic_complete=hold_reason != "EXECUTION_PRICE_MISSING",
                            expiry=expiry[instrument] if positions[instrument] else None,
                        )
                    )
        rows = ledger[row_start:]
        m, c, f = (
            sum(getattr(r, name) for r in rows) for name in ("market_pnl", "cost", "funding_pnl")
        )
        known_equity += m - c + f
        pre_funding_equity += m - c
        require_finite_pnl(m, c, f, known_equity, pre_funding_equity)
        economic_complete = complete and net_evaluable
        equity.append(
            EquityRow(
                event_time=time,
                equity=known_equity if economic_complete else None,
                known_equity=known_equity,
                pre_funding_equity=pre_funding_equity,
                market_pnl=m,
                cost=c,
                funding_pnl=f,
                net_pnl=m - c + f if economic_complete else None,
                economic_complete=economic_complete,
                reason="EVENT",
            )
        )
    m, c, f = (
        sum(getattr(r, name) for r in ledger) for name in ("market_pnl", "cost", "funding_pnl")
    )
    reconciliation_error = known_equity - (1 + m - c + f)
    if abs(reconciliation_error) > cfg.accounting_atol or any(
        abs(q) > 1 for q in positions.values()
    ):
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    complete = complete and funding_complete and not any(positions.values())
    net_evaluable = net_evaluable and complete
    return ReplayResult(
        ledger=tuple(ledger),
        equity=tuple(equity),
        omissions=tuple(r for r in ledger if r.reasons),
        reason_counts=dict(counts),
        market_pnl=m if market_complete else None,
        cost=c,
        funding_pnl=f if funding_complete else None,
        known_market_pnl=m,
        known_funding_pnl=f,
        net_pnl=m - c + f if net_evaluable else None,
        reconciliation_error=reconciliation_error,
        final_positions=positions,
        complete=complete,
        net_evaluable=net_evaluable,
        economic_complete=complete,
        accounting_status="COMPLETE" if complete else "INCOMPLETE",
        support_status="NOT_EVALUATED",
        prediction_count=len(inputs.predictions),
        decision_count=decision_count,
        completed_trades=completed,
    )
