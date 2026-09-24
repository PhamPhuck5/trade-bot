from datetime import datetime
from decimal import Decimal
from math import log1p

from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureFragment,
    FeatureSourceQuality,
)
from predict_engine.features.minute_bars import MinuteBar

NAMES = (
    "log_agg_event_count_1m",
    "log_underlying_trade_count_1m",
    "underlying_per_agg_event_1m",
    "log_mean_agg_quantity_1m",
    "log_mean_agg_notional_1m",
    "quantity_range_ratio_1m",
    "notional_range_ratio_1m",
)


def _ratio(
    low: Decimal | None,
    high: Decimal | None,
    mean: Decimal | None,
) -> float | None:
    if low is None or high is None or mean is None or mean <= 0:
        return None
    return float((high - low) / mean)


def build_trade_activity_fragment(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
) -> FeatureFragment:
    latest = next((bar for bar in reversed(bars) if bar.end <= as_of), None)
    age = None if latest is None else (as_of - latest.end).total_seconds()
    values: dict[str, float | None] = {name: None for name in NAMES}
    if latest is not None:
        aggregate = latest.aggregate_event_count
        underlying = latest.underlying_trade_count
        values = {
            "log_agg_event_count_1m": (
                None if aggregate is None else log1p(aggregate)
            ),
            "log_underlying_trade_count_1m": (
                None if underlying is None else log1p(underlying)
            ),
            "underlying_per_agg_event_1m": (
                None
                if underlying is None or aggregate is None or aggregate == 0
                else underlying / aggregate
            ),
            "log_mean_agg_quantity_1m": (
                None
                if latest.mean_quantity is None
                else log1p(float(latest.mean_quantity))
            ),
            "log_mean_agg_notional_1m": (
                None
                if latest.mean_notional is None
                else log1p(float(latest.mean_notional))
            ),
            "quantity_range_ratio_1m": _ratio(
                latest.min_quantity,
                latest.max_quantity,
                latest.mean_quantity,
            ),
            "notional_range_ratio_1m": _ratio(
                latest.min_notional,
                latest.max_notional,
                latest.mean_notional,
            ),
        }
    return FeatureFragment(
        family=FeatureFamily.TRADE_ACTIVITY,
        values={
            name: float("nan") if value is None else value
            for name, value in values.items()
        },
        missing={name: value is None for name, value in values.items()},
        ages_seconds={name: age for name in values},
        coverage={
            name: 0.0 if value is None or latest is None else latest.coverage_ratio
            for name, value in values.items()
        },
        source_quality={
            name: (
                FeatureSourceQuality.MISSING
                if value is None or latest is None
                else latest.source_quality
            )
            for name, value in values.items()
        },
    )
