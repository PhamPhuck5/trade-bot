"""Perpetual futures wallet, signed units and completed directional trades."""

from dataclasses import dataclass
from datetime import datetime
from math import copysign, isclose

from .contracts import AccountState, FundingPayment, PolicyConfig


@dataclass(frozen=True, slots=True)
class Fill:
    delta_qty: float
    position_qty: float
    fill_price: float
    mark_price: float
    fee: float
    slippage_cost: float
    turnover_notional: float


@dataclass(frozen=True, slots=True)
class ClosedTrade:
    entry_time: datetime
    exit_time: datetime
    side: str
    gross_pnl: float
    fees: float
    slippage_cost: float
    funding_pnl: float
    net_pnl: float


@dataclass(slots=True)
class _OpenTrade:
    entry_time: datetime
    side: str
    realized_pnl: float = 0.0
    fees: float = 0.0
    slippage_cost: float = 0.0
    funding_pnl: float = 0.0


class Account:
    def __init__(self, initial_cash: float) -> None:
        self.wallet = initial_cash
        self.position_qty = 0.0
        self.average_entry = 0.0
        self.mark_price = 0.0
        self.peak_equity = initial_cash
        self.max_drawdown = 0.0
        self.fees = 0.0
        self.slippage_cost = 0.0
        self.funding_pnl = 0.0
        self.turnover_notional = 0.0
        self.fill_cashflow = 0.0
        self._trade: _OpenTrade | None = None

    @property
    def equity(self) -> float:
        return self.wallet + self.position_qty * (self.mark_price - self.average_entry)

    @property
    def drawdown(self) -> float:
        return (self.peak_equity - self.equity) / self.peak_equity

    @property
    def exposure(self) -> float | None:
        if not self.position_qty:
            return 0.0
        return self.position_qty * self.mark_price / self.equity if self.equity > 0 else None

    def state(self) -> AccountState:
        return AccountState(self.equity, self.position_qty, self.mark_price, self.peak_equity)

    def mark(self, price: float) -> None:
        self.mark_price = price
        self._record_equity()

    def settle(self, payment: FundingPayment) -> float:
        amount = -self.position_qty * payment.mark_price * payment.rate
        self.wallet += amount
        self.funding_pnl += amount
        if self._trade is not None:
            self._trade.funding_pnl += amount
        self._record_equity()
        return amount

    def fill_to_exposure(
        self, target: float, time: datetime, config: PolicyConfig
    ) -> tuple[Fill | None, ClosedTrade | None]:
        """Size at the fill's mark so actual fees and slippage stay inside the gross cap."""
        price, old_qty, equity = self.mark_price, self.position_qty, self.equity
        if price <= 0:
            raise ValueError("cannot fill before the first observed mark")
        target = max(-config.max_gross, min(config.max_gross, target)) if equity > 0 else 0.0
        direction = copysign(1, target * equity / price - old_qty)
        executed_price = price * (1 + direction * config.slippage)
        cost_per_unit = abs(executed_price - price) + executed_price * config.fee_rate

        # E_after = E_before - cost_per_unit * direction * (new_qty - old_qty).
        # Solve new_qty * price = target * E_after for the signed position.
        adjusted_equity = equity + cost_per_unit * direction * old_qty
        denominator = price + target * cost_per_unit * direction
        # After a large adverse gap the position may need to be fully closed.
        new_qty = (
            target * adjusted_equity / denominator
            if adjusted_equity > 0 and denominator > 0
            else 0.0
        )
        delta = new_qty - old_qty
        if not delta or (new_qty and old_qty and isclose(new_qty, old_qty, rel_tol=1e-12)):
            return None, None

        turnover = abs(delta) * executed_price
        fee = turnover * config.fee_rate
        slippage = abs(delta) * abs(executed_price - price)
        closing_qty = min(abs(delta), abs(old_qty)) if old_qty * delta < 0 else 0.0
        realized = copysign(closing_qty, old_qty) * (executed_price - self.average_entry)
        closed_trade = self._update_trade(
            time, old_qty, new_qty, delta, closing_qty, realized, fee, slippage
        )

        if not new_qty:
            self.average_entry = 0.0
        elif old_qty * new_qty <= 0:
            self.average_entry = executed_price
        elif abs(new_qty) > abs(old_qty):
            self.average_entry = (
                abs(old_qty) * self.average_entry + abs(delta) * executed_price
            ) / abs(new_qty)

        self.position_qty = new_qty
        self.wallet += realized - fee
        self.fees += fee
        self.slippage_cost += slippage
        self.turnover_notional += turnover
        self.fill_cashflow += -delta * executed_price - fee
        self._record_equity()
        return Fill(delta, new_qty, executed_price, price, fee, slippage, turnover), closed_trade

    def _record_equity(self) -> None:
        self.peak_equity = max(self.peak_equity, self.equity)
        self.max_drawdown = max(self.max_drawdown, self.drawdown)

    def _update_trade(
        self,
        time: datetime,
        old_qty: float,
        new_qty: float,
        delta: float,
        closing_qty: float,
        realized: float,
        fee: float,
        slippage: float,
    ) -> ClosedTrade | None:
        previous = self._trade
        closed = None
        closing_share = closing_qty / abs(delta)
        if previous is not None:
            previous.realized_pnl += realized
            previous.fees += fee * closing_share
            previous.slippage_cost += slippage * closing_share
            if old_qty * new_qty <= 0:
                closed = ClosedTrade(
                    previous.entry_time,
                    time,
                    previous.side,
                    previous.realized_pnl + previous.slippage_cost,
                    previous.fees,
                    previous.slippage_cost,
                    previous.funding_pnl,
                    previous.realized_pnl - previous.fees + previous.funding_pnl,
                )
                self._trade = None
        if new_qty:
            if self._trade is None:
                self._trade = _OpenTrade(time, "LONG" if new_qty > 0 else "SHORT")
            self._trade.fees += fee * (1 - closing_share)
            self._trade.slippage_cost += slippage * (1 - closing_share)
        return closed
