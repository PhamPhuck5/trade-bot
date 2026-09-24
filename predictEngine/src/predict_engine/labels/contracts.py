from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from enum import StrEnum

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenModel, MarketDecimal, UtcDateTime


class DirectionLabel(StrEnum):
    UP = "up"
    FLAT = "flat"
    DOWN = "down"


class ExecutionProxy(StrEnum):
    NEXT_MINUTE_VWAP_V1 = "next_minute_vwap_v1"
    NEXT_MINUTE_CLOSE_V1 = "next_minute_close_v1"


class LabelConfig(FrozenModel):
    version: str = Field(default="label_v1", min_length=1)
    decision_policy_version: str = Field(default="feature_as_of_v1", min_length=1)
    horizons_minutes: tuple[int, ...] = (5, 15, 60)
    execution_proxy: ExecutionProxy = ExecutionProxy.NEXT_MINUTE_VWAP_V1
    execution_window_minutes: int = Field(default=1, ge=1, le=1)
    minimum_outcome_coverage: float = Field(default=1.0, ge=0, le=1)

    @model_validator(mode="after")
    def validate_horizons(self) -> LabelConfig:
        values = self.horizons_minutes
        if not values or any(value <= 0 for value in values):
            raise ValueError("horizons_must_be_positive")
        if tuple(sorted(set(values))) != values:
            raise ValueError("horizons_must_be_unique_and_sorted")
        return self

    @property
    def effective_lookahead_minutes(self) -> int:
        return max(self.horizons_minutes) + self.execution_window_minutes


class CostModelConfig(FrozenModel):
    version: str = Field(default="research_cost_v1", min_length=1)
    round_trip_cost_bps: MarketDecimal = Field(default=Decimal("10"), ge=0)
    safety_margin_bps: MarketDecimal = Field(default=Decimal("5"), ge=0)

    @property
    def direction_threshold_return(self) -> Decimal:
        return (self.round_trip_cost_bps + self.safety_margin_bps) / Decimal(10_000)


class OutcomeWindow(FrozenModel):
    decision_time: UtcDateTime
    horizon_minutes: int = Field(gt=0)
    label_end_time: UtcDateTime
    prices: tuple[MarketDecimal, ...]
    entry_price: MarketDecimal = Field(gt=0)
    exit_price: MarketDecimal = Field(gt=0)
    proxy: ExecutionProxy

    @model_validator(mode="after")
    def validate_price_count(self) -> OutcomeWindow:
        if len(self.prices) != self.horizon_minutes + 1:
            raise ValueError("outcome_window_price_count_invalid")
        if any(price <= 0 for price in self.prices):
            raise ValueError("outcome_window_prices_must_be_positive")
        if self.prices[0] != self.entry_price or self.prices[-1] != self.exit_price:
            raise ValueError("outcome_window_boundary_price_mismatch")
        expected_end = self.decision_time + timedelta(
            minutes=self.horizon_minutes + 1
        )
        if self.label_end_time != expected_end:
            raise ValueError("outcome_window_end_time_invalid")
        return self


class TargetBundle(FrozenModel):
    horizon_minutes: int = Field(gt=0)
    direction: DirectionLabel
    forward_return: float
    realized_risk: float = Field(ge=0)
    direction_threshold_return: float = Field(ge=0)
    entry_price: MarketDecimal = Field(gt=0)
    exit_price: MarketDecimal = Field(gt=0)
    label_end_time: UtcDateTime
    proxy: ExecutionProxy
