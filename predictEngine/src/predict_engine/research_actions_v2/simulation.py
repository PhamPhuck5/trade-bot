"""Deterministic replay of observations, next-bar orders and funding."""

from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from heapq import merge
from itertools import groupby
from math import copysign, isclose, isfinite
from operator import itemgetter
from typing import Any

from .account import Account
from .contracts import (
    AccountState,
    Decision,
    Forecast,
    FundingPayment,
    MarketBar,
    PolicyConfig,
    require_utc,
)
from .policy import choose_target, position_action

_GROSS_TOLERANCE = 1e-12
type DecisionPolicy = Callable[[Forecast, AccountState, PolicyConfig], Decision]


@dataclass(frozen=True, slots=True)
class _Order:
    time: datetime
    decision: Decision
    expires_at: datetime | None = None


class _Replay:
    def __init__(
        self,
        config: PolicyConfig,
        initial_cash: float,
        trace: bool,
        decision_policy: DecisionPolicy,
    ) -> None:
        self.config = config
        self.initial_cash = initial_cash
        self.trace = trace
        self.decision_policy = decision_policy
        self.account = Account(initial_cash)
        self.order: _Order | None = None
        self.expires_at: datetime | None = None
        self.last_bar_end: datetime | None = None
        self.last_mark_time: datetime | None = None
        self.drawdown_stopped = False
        self.actions: list[dict[str, Any]] = []
        self.fills: list[dict[str, Any]] = []
        self.equity: list[dict[str, Any]] = []
        self.trades: list[dict[str, Any]] = []
        self.action_counts: Counter[str] = Counter()
        self.reason_counts: Counter[str] = Counter()
        self.fill_count = self.trade_count = self.win_count = 0
        self.exposure_min = self.exposure_max = self.exposure_sum = 0.0
        self.exposure_count = self.undefined_exposure_count = 0

    def _record_decision(
        self, time: datetime, decision: Decision, forecast: Forecast | None = None
    ) -> None:
        self.action_counts[decision.action] += 1
        self.reason_counts[decision.reason] += 1
        if self.trace:
            row = asdict(decision)
            row["event_time"] = time
            row["forecast_decision_time"] = forecast.decision_time if forecast is not None else None
            self.actions.append(row)

    def _force(self, time: datetime, target: float, reason: str) -> _Order:
        current = self.account.exposure
        if current is None:
            current = copysign(1, self.account.position_qty)
        decision = Decision(target, position_action(current, target), reason, 0.0)
        self._record_decision(time, decision)
        return _Order(time, decision)

    def _check_stop(self, time: datetime) -> None:
        if self.drawdown_stopped:
            return
        if self.account.equity <= 0 or self.account.drawdown >= self.config.drawdown_stop:
            self.drawdown_stopped = True
            self.expires_at = None
            close = self._force(time, 0.0, "drawdown_stop")
            self.order = close if self.account.position_qty else None

    def expire(self) -> None:
        expiry = self.expires_at
        if expiry is None:
            return
        self.expires_at = None
        if self.account.position_qty:
            self.order = self._force(expiry, 0.0, "stale_forecast")
        else:
            self.order = None

    def _choose(self, time: datetime, forecast: Forecast) -> None:
        if self.drawdown_stopped:
            self._record_decision(time, Decision(0.0, "WAIT", "drawdown_latched", 0.0), forecast)
            return
        if not forecast.quality_ok:
            decision = choose_target(forecast, self.account.state(), self.config)
            self._record_decision(time, decision, forecast)
            return
        if self.order is not None and self.order.decision.reason == "stale_forecast":
            self._record_decision(time, Decision(0.0, "WAIT", "stale_close_pending", 0.0), forecast)
            return

        self.expires_at = time + timedelta(minutes=forecast.horizon_minutes)
        if self.order is not None:
            decision = Decision(self.order.decision.target_exposure, "WAIT", "order_pending", 0.0)
            self._record_decision(time, decision, forecast)
            return

        decision = self.decision_policy(forecast, self.account.state(), self.config)
        self._record_decision(time, decision, forecast)
        if decision.action not in {"HOLD", "WAIT"}:
            self.order = _Order(time, decision, self.expires_at)

    def _fill(self, order: _Order, bar: MarketBar) -> None:
        before = self.account.position_qty
        target = order.decision.target_exposure
        if order.decision.reason == "gross_limit":
            exposure = self.account.exposure
            if exposure is None or abs(exposure) <= self.config.max_gross + _GROSS_TOLERANCE:
                return
            target = copysign(self.config.max_gross, exposure)

        fill, trade = self.account.fill_to_exposure(target, bar.available_time, self.config)
        if fill is None:
            return
        self.fill_count += 1
        if self.trace:
            row = asdict(fill)
            row.update(
                event_time=bar.available_time,
                bar_end_time=bar.end_time,
                decision_time=order.time,
                action=position_action(before, fill.position_qty),
                requested_action=order.decision.action,
                reason=order.decision.reason,
                target_exposure=target,
                exposure=self.account.exposure,
            )
            self.fills.append(row)
        if trade is not None:
            self.trade_count += 1
            self.win_count += trade.net_pnl > 0
            if self.trace:
                self.trades.append(asdict(trade))

    def step(
        self,
        time: datetime,
        bar: MarketBar | None,
        payment: FundingPayment | None,
        forecast: Forecast | None,
        *,
        terminal: bool,
        terminal_bar: bool,
    ) -> None:
        if self.expires_at is not None and time > self.expires_at:
            self.expire()
        if (
            self.order is not None
            and self.order.expires_at is not None
            and time > self.order.expires_at
        ):
            self.order = None

        observed = bar is not None and (
            self.last_bar_end is None or bar.end_time > self.last_bar_end
        )
        if observed and bar is not None:
            self.account.mark(bar.vwap)
            self.last_bar_end = bar.end_time
            self.last_mark_time = time
            if terminal:
                if terminal_bar and self.account.position_qty:
                    if (
                        self.order is not None
                        and self.order.decision.reason in {"drawdown_stop", "stale_forecast"}
                        and self.order.time < bar.end_time
                    ):
                        self._fill(self.order, bar)
                    else:
                        self._fill(self._force(time, 0.0, "terminal"), bar)
                self.order = None
            else:
                self._check_stop(time)
                if self.order is not None and bar.end_time > self.order.time:
                    self._fill(self.order, bar)
                    self.order = None

        settled = self.account.settle(payment) if payment is not None else 0.0
        exposure = self.account.exposure
        if not terminal:
            self._check_stop(time)
            # Allow a fill observed at the expiry instant before a new forecast acts.
            if self.order is not None and self.order.expires_at == time:
                self.order = None
            if forecast is not None:
                self._choose(time, forecast)
            if self.expires_at is not None and time == self.expires_at:
                self.expire()
            if (
                self.order is None
                and exposure is not None
                and abs(exposure) > self.config.max_gross + _GROSS_TOLERANCE
            ):
                target = copysign(self.config.max_gross, exposure)
                self.order = self._force(time, target, "gross_limit")

        if observed:
            if exposure is None:
                self.undefined_exposure_count += 1
            else:
                self.exposure_min = min(self.exposure_min, exposure)
                self.exposure_max = max(self.exposure_max, exposure)
                self.exposure_sum += abs(exposure)
                self.exposure_count += 1
        if self.trace and (observed or payment is not None):
            self.equity.append(
                {
                    "event_time": time,
                    "equity": self.account.equity,
                    "exposure": exposure,
                    "position_qty": self.account.position_qty,
                    "mark_price": self.account.mark_price or None,
                    "funding_pnl": settled,
                    "funding_rate": payment.rate if payment is not None else None,
                    "funding_mark_price": payment.mark_price if payment is not None else None,
                    "drawdown_pct": 100 * self.account.drawdown,
                }
            )

    def result(self) -> dict[str, Any]:
        account = self.account
        complete = self.last_bar_end is not None and not account.position_qty
        ending = account.equity
        cashflow_equity = (
            self.initial_cash
            + account.fill_cashflow
            + account.funding_pnl
            + account.position_qty * account.mark_price
        )
        if not isfinite(ending) or not isclose(
            ending, cashflow_equity, abs_tol=1e-8, rel_tol=1e-10
        ):
            raise ArithmeticError("account equity failed signed-fill cashflow reconciliation")
        net = ending - self.initial_cash
        summary = {
            "initial": self.initial_cash,
            "ending_equity": ending if complete else None,
            "last_known_equity": ending,
            "last_mark_time": self.last_mark_time,
            "net_pnl": net if complete else None,
            "fees": account.fees,
            "slippage_cost": account.slippage_cost,
            "funding_pnl": account.funding_pnl,
            "gross_pnl": net + account.fees + account.slippage_cost - account.funding_pnl
            if complete
            else None,
            "max_drawdown_pct": 100 * account.max_drawdown,
            "turnover_notional": account.turnover_notional,
            "fill_count": self.fill_count,
            "trade_count": self.trade_count,
            "win_rate_pct": 100 * self.win_count / self.trade_count if self.trade_count else 0.0,
            "action_counts": dict(self.action_counts),
            "reason_counts": dict(self.reason_counts),
            "risk_stop_count": self.reason_counts["drawdown_stop"],
            "staleness_count": self.reason_counts["stale_forecast"],
            "exposure_min": self.exposure_min,
            "exposure_max": self.exposure_max,
            "exposure_mean_abs": self.exposure_sum / self.exposure_count
            if self.exposure_count
            else 0.0,
            "undefined_exposure_count": self.undefined_exposure_count,
            "reconciliation_error": ending - cashflow_equity,
            "complete": complete,
        }
        return {
            "summary": summary,
            "equity": self.equity,
            "fills": self.fills,
            "actions": self.actions,
            "trades": self.trades,
        }


def simulate(
    forecasts: Iterable[Forecast],
    bars: Iterable[MarketBar],
    funding: Iterable[FundingPayment],
    config: PolicyConfig,
    *,
    initial_cash: float = 1000.0,
    start: datetime | None = None,
    end: datetime | None = None,
    trace: bool = True,
    decision_policy: DecisionPolicy = choose_target,
    opening_target: float | None = None,
) -> dict[str, Any]:
    """Replay one account across the half-open decision and funding window.

    A terminal price may be used at the right endpoint. For a scheduled end,
    it must be the end bar itself and be available at that time.
    An explicit passive opening target is an order at start, without a forecast.
    """
    if not isfinite(initial_cash) or initial_cash <= 0:
        raise ValueError("initial_cash must be positive and finite")
    if start is not None:
        require_utc(start, "start")
    if end is not None:
        require_utc(end, "end")
    if start is not None and end is not None and start > end:
        raise ValueError("simulation start must not be after end")

    replay = _Replay(config, initial_cash, trace, decision_policy)
    if opening_target is not None:
        if start is None or not isfinite(opening_target) or abs(opening_target) > config.max_gross:
            raise ValueError("opening target requires an explicit start and feasible exposure")
        if opening_target:
            replay.order = replay._force(start, opening_target, "passive_open")
    book = sorted(
        (
            bar
            for bar in bars
            if (start is None or bar.end_time >= start)
            and (end is None or bar.available_time <= end)
        ),
        key=lambda bar: (bar.available_time, bar.end_time),
    )
    if not book:
        return replay.result()

    scheduled_end = end is not None
    if end is None:
        # A late revision for an older interval cannot extend the replay.
        end = max(book, key=lambda bar: bar.end_time).available_time

    events: Iterable[tuple[datetime, MarketBar | Forecast | FundingPayment | None]] = merge(
        ((bar.available_time, bar) for bar in book if bar.available_time <= end),
        (
            (f.decision_time, f)
            for f in sorted(forecasts, key=lambda f: f.decision_time)
            if f.decision_time < end and (start is None or f.decision_time >= start)
        ),
        (
            (p.event_time, p)
            for p in sorted(funding, key=lambda p: p.event_time)
            if p.event_time < end and (start is None or p.event_time >= start)
        ),
        [(end, None)],
        key=itemgetter(0),
    )
    for time, simultaneous in groupby(events, key=itemgetter(0)):
        bar = None
        forecast = None
        payment = None
        for _, event in simultaneous:
            if isinstance(event, MarketBar):
                if bar is None or event.end_time > bar.end_time:
                    bar = event
                elif event.end_time == bar.end_time and event.vwap != bar.vwap:
                    raise ValueError("conflicting VWAP values for one bar")
            elif isinstance(event, Forecast):
                if forecast is not None:
                    raise ValueError("only one forecast per decision time is supported")
                forecast = event
            elif isinstance(event, FundingPayment):
                if payment is not None:
                    raise ValueError("only one funding payment per event time is supported")
                payment = event

        replay.step(
            time,
            bar,
            payment,
            forecast,
            terminal=time == end,
            terminal_bar=bar is not None and (not scheduled_end or bar.end_time == end),
        )
    return replay.result()
