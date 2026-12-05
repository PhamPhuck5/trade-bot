"""Inputs and outputs for the continuous-exposure research engine."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import isfinite

_ZERO = timedelta(0)


def require_utc(value: datetime, field: str) -> None:
    if value.tzinfo is not UTC and value.utcoffset() != _ZERO:
        raise ValueError(f"{field} must be a timezone-aware UTC datetime")


@dataclass(frozen=True, slots=True)
class Forecast:
    decision_time: datetime
    available_time: datetime
    expected_return: float
    risk: float
    horizon_minutes: int
    quality_ok: bool = True

    def __post_init__(self) -> None:
        require_utc(self.decision_time, "forecast decision_time")
        require_utc(self.available_time, "forecast available_time")
        if self.available_time > self.decision_time:
            raise ValueError("forecast was unavailable at decision_time")
        if self.horizon_minutes <= 0:
            raise ValueError("forecast horizon must be positive")
        if self.quality_ok and (
            not isfinite(self.expected_return) or not isfinite(self.risk) or self.risk < 0
        ):
            raise ValueError("usable forecast must have finite return and nonnegative risk")


@dataclass(frozen=True, slots=True)
class MarketBar:
    end_time: datetime
    available_time: datetime
    vwap: float

    def __post_init__(self) -> None:
        require_utc(self.end_time, "bar end_time")
        require_utc(self.available_time, "bar available_time")
        if self.available_time < self.end_time:
            raise ValueError("bar is unavailable before completion")
        if not isfinite(self.vwap) or self.vwap <= 0:
            raise ValueError("bar VWAP must be positive and finite")


@dataclass(frozen=True, slots=True)
class FundingPayment:
    event_time: datetime
    rate: float
    mark_price: float

    def __post_init__(self) -> None:
        require_utc(self.event_time, "funding event_time")
        if not isfinite(self.rate) or not isfinite(self.mark_price) or self.mark_price <= 0:
            raise ValueError("funding must have a finite rate and positive finite mark price")


@dataclass(frozen=True, slots=True)
class PolicyConfig:
    name: str
    risk_aversion: float
    daily_vol_target: float
    drawdown_stop: float
    max_gross: float = 1.0
    fee_rate: float = 0.0005
    slippage: float = 0.0001
    cost_buffer: float = 1.25
    carry_reserve_per_8h: float = 0.0001

    def __post_init__(self) -> None:
        rates = (
            self.risk_aversion,
            self.daily_vol_target,
            self.drawdown_stop,
            self.max_gross,
            self.fee_rate,
            self.slippage,
            self.cost_buffer,
            self.carry_reserve_per_8h,
        )
        if (
            any(not isfinite(rate) or rate < 0 for rate in rates)
            or self.drawdown_stop == 0
            or self.max_gross > 1
            or self.fee_rate >= 1
            or self.slippage >= 1
        ):
            raise ValueError("invalid policy risk or cost parameter")


@dataclass(frozen=True, slots=True)
class AccountState:
    equity: float
    position_qty: float
    mark_price: float
    peak_equity: float


@dataclass(frozen=True, slots=True)
class Decision:
    target_exposure: float
    action: str
    reason: str
    expected_utility: float
