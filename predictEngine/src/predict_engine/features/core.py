from datetime import datetime, timedelta
from decimal import Decimal
from math import log, log1p
from statistics import pstdev
from typing import cast

from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureFragment,
    FeatureSetConfig,
    FeatureSourceQuality,
)
from predict_engine.features.minute_bars import MinuteBar, completed_minute_end


def _fragment(
    family: FeatureFamily,
    items: dict[str, tuple[float | None, float | None, float]],
) -> FeatureFragment:
    return FeatureFragment(
        family=family,
        values={
            name: float("nan") if value is None else value
            for name, (value, _, _) in items.items()
        },
        missing={name: value is None for name, (value, _, _) in items.items()},
        ages_seconds={name: age for name, (_, age, _) in items.items()},
        coverage={name: coverage for name, (_, _, coverage) in items.items()},
        source_quality={
            name: (
                FeatureSourceQuality.MISSING
                if value is None
                else FeatureSourceQuality.OBSERVED
            )
            for name, (value, _, _) in items.items()
        },
    )


def _bar_at_or_before(
    bars: tuple[MinuteBar, ...], cutoff: datetime
) -> MinuteBar | None:
    return next((bar for bar in reversed(bars) if bar.end <= cutoff), None)


def _observed_coverage(
    bars: tuple[MinuteBar, ...], start: datetime, end: datetime
) -> float:
    expected = max(1, int((end - start).total_seconds() // 60))
    observed = sum(
        bar.coverage_ratio for bar in bars if start <= bar.start and bar.end <= end
    )
    return min(1.0, observed / expected)


def build_core_fragments(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
    config: FeatureSetConfig,
) -> tuple[FeatureFragment, ...]:
    return (
        _returns(bars, as_of, config),
        _volatility(bars, as_of, config),
        _range(bars, as_of),
        _liquidity(bars, as_of),
        _flow(bars, as_of, config),
    )


def _returns(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
    config: FeatureSetConfig,
) -> FeatureFragment:
    window_end = completed_minute_end(as_of)
    latest = _bar_at_or_before(bars, window_end)
    items: dict[str, tuple[float | None, float | None, float]] = {}
    for window in config.return_windows_minutes:
        name = f"return_{window}m"
        start = window_end - timedelta(minutes=window)
        prior = _bar_at_or_before(bars, start)
        coverage = _observed_coverage(bars, start, window_end)
        value = None
        if (
            latest is not None
            and latest.end == window_end
            and prior is not None
            and prior.end == start
            and coverage == 1.0
        ):
            value = log(float(latest.close / prior.close))
        age = None if latest is None else (as_of - latest.end).total_seconds()
        items[name] = value, age, coverage
    return _fragment(FeatureFamily.RETURN, items)


def _volatility(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
    config: FeatureSetConfig,
) -> FeatureFragment:
    items: dict[str, tuple[float | None, float | None, float]] = {}
    window_end = completed_minute_end(as_of)
    latest = _bar_at_or_before(bars, window_end)
    for window in config.volatility_windows_minutes:
        name = f"vol_{window}m"
        start = window_end - timedelta(minutes=window)
        selected = [
            bar for bar in bars if start <= bar.start and bar.end <= window_end
        ]
        returns = [
            log(float(current.close / previous.close))
            for previous, current in zip(selected, selected[1:], strict=False)
            if previous.end == current.start
        ]
        coverage = _observed_coverage(bars, start, window_end)
        value = pstdev(returns) if len(returns) >= 2 else None
        age = None if latest is None else (as_of - latest.end).total_seconds()
        items[name] = value, age, coverage
    return _fragment(FeatureFamily.VOLATILITY, items)


def _range(bars: tuple[MinuteBar, ...], as_of: datetime) -> FeatureFragment:
    latest = _bar_at_or_before(bars, as_of)
    item: tuple[float | None, float | None, float]
    if latest is None:
        item = None, None, 0.0
    else:
        item = (
            float((latest.high - latest.low) / latest.close),
            (as_of - latest.end).total_seconds(),
            latest.coverage_ratio,
        )
    return _fragment(FeatureFamily.RANGE, {"range_1m": item})


def _liquidity(bars: tuple[MinuteBar, ...], as_of: datetime) -> FeatureFragment:
    window_end = completed_minute_end(as_of)
    latest = _bar_at_or_before(bars, window_end)
    if latest is None:
        return _fragment(
            FeatureFamily.LIQUIDITY,
            {
                "log_quote_volume_1m": (None, None, 0.0),
                "volume_ratio_5m": (None, None, 0.0),
                "vwap_distance_1m": (None, None, 0.0),
            },
        )
    age = (as_of - latest.end).total_seconds()
    start = window_end - timedelta(minutes=5)
    selected = [
        bar for bar in bars if start <= bar.start and bar.end <= window_end
    ]
    mean_volume = (
        None
        if not selected
        else sum(float(bar.base_volume) for bar in selected) / len(selected)
    )
    ratio = (
        None
        if mean_volume is None or mean_volume == 0
        else float(latest.base_volume) / mean_volume
    )
    log_quote_volume = (
        None
        if latest.quote_volume is None
        else log1p(float(latest.quote_volume))
    )
    vwap_distance = (
        None
        if latest.vwap is None
        else float((latest.close - latest.vwap) / latest.vwap)
    )
    return _fragment(
        FeatureFamily.LIQUIDITY,
        {
            "log_quote_volume_1m": (
                log_quote_volume,
                age,
                0.0 if latest.quote_volume is None else latest.coverage_ratio,
            ),
            "volume_ratio_5m": (
                ratio,
                age,
                _observed_coverage(bars, start, window_end),
            ),
            "vwap_distance_1m": (
                vwap_distance,
                age,
                0.0 if latest.vwap is None else latest.coverage_ratio,
            ),
        },
    )


def _flow(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
    config: FeatureSetConfig,
) -> FeatureFragment:
    window_end = completed_minute_end(as_of)
    latest = _bar_at_or_before(bars, window_end)
    age = None if latest is None else (as_of - latest.end).total_seconds()
    items: dict[str, tuple[float | None, float | None, float]] = {}
    for window in config.imbalance_windows_minutes:
        start = window_end - timedelta(minutes=window)
        selected = [
            bar
            for bar in bars
            if start <= bar.start
            and bar.end <= window_end
            and bar.taker_buy_base_volume is not None
            and bar.taker_sell_base_volume is not None
        ]
        buy = sum(
            float(cast(Decimal, bar.taker_buy_base_volume)) for bar in selected
        )
        sell = sum(
            float(cast(Decimal, bar.taker_sell_base_volume)) for bar in selected
        )
        total = buy + sell
        value = None if not selected else (0.0 if total == 0 else (buy - sell) / total)
        expected = max(1, int((window_end - start).total_seconds() // 60))
        coverage = min(
            1.0,
            sum(bar.coverage_ratio for bar in selected) / expected,
        )
        items[f"imbalance_{window}m"] = (
            value,
            age,
            coverage,
        )
    return _fragment(FeatureFamily.FLOW, items)
