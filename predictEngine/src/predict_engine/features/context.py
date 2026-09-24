from datetime import datetime, timedelta
from math import cos, log, pi, sin
from typing import cast

from predict_engine.data import (
    CoverageState,
    DataKind,
    FundingRecord,
    InstrumentKey,
    OpenInterestRecord,
)
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureFragment,
    FeatureSetConfig,
    FeatureSourceQuality,
)
from predict_engine.features.minute_bars import MinuteBarBuilder, completed_minute_end
from predict_engine.features.point_in_time import PointInTimeView, StoredRecord


def _fragment(
    family: FeatureFamily,
    items: dict[str, tuple[float | None, float | None, float]],
    *,
    observed_quality: FeatureSourceQuality = FeatureSourceQuality.OBSERVED,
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
                else observed_quality
            )
            for name, (value, _, _) in items.items()
        },
    )


def _coverage(stored: StoredRecord) -> float:
    return {
        CoverageState.COMPLETE: 1.0,
        CoverageState.VERIFIED: 1.0,
        CoverageState.SPARSE: 0.75,
        CoverageState.PARTIAL: 0.5,
        CoverageState.PROVISIONAL: 0.5,
        CoverageState.MISSING: 0.0,
        CoverageState.UNAVAILABLE: 0.0,
    }[stored.batch_coverage]


def build_context_fragments(
    view: PointInTimeView,
    minute_builder: MinuteBarBuilder,
    target: InstrumentKey,
    as_of: datetime,
    config: FeatureSetConfig,
) -> tuple[FeatureFragment, ...]:
    return (
        build_funding_fragment(view, target, as_of),
        build_open_interest_fragment(
            view,
            target,
            as_of,
            config.oi_change_windows_minutes,
        ),
        build_market_context_fragment(
            view,
            minute_builder,
            target,
            as_of,
            config.context_symbols,
            config.context_return_windows_minutes,
        ),
        build_calendar_fragment(as_of),
    )


def build_funding_fragment(
    view: PointInTimeView,
    target: InstrumentKey,
    as_of: datetime,
) -> FeatureFragment:
    records = view.records_as_of(target, DataKind.FUNDING, as_of)
    if not records:
        return _fragment(
            FeatureFamily.FUNDING,
            {
                "funding_rate": (None, None, 0.0),
                "funding_age_seconds": (None, None, 0.0),
            },
        )
    stored = records[-1]
    row = cast(FundingRecord, stored.record)
    age = (as_of - row.funding_time).total_seconds()
    coverage = _coverage(stored)
    return _fragment(
        FeatureFamily.FUNDING,
        {
            "funding_rate": (float(row.funding_rate), age, coverage),
            "funding_age_seconds": (age, age, coverage),
        },
    )


def build_open_interest_fragment(
    view: PointInTimeView,
    target: InstrumentKey,
    as_of: datetime,
    windows: tuple[int, ...],
) -> FeatureFragment:
    records = view.records_as_of(target, DataKind.OPEN_INTEREST, as_of)
    if not records:
        missing_items: dict[
            str, tuple[float | None, float | None, float]
        ] = {
            "open_interest": (None, None, 0.0),
            "oi_age_seconds": (None, None, 0.0),
        }
        missing_items.update(
            {f"oi_change_{window}m": (None, None, 0.0) for window in windows}
        )
        return _fragment(FeatureFamily.OPEN_INTEREST, missing_items)
    latest_stored = max(
        records,
        key=lambda stored: (
            cast(OpenInterestRecord, stored.record).sample_time,
            -cast(OpenInterestRecord, stored.record).resolution_seconds,
        ),
    )
    latest = cast(OpenInterestRecord, latest_stored.record)
    age = (as_of - latest.sample_time).total_seconds()
    coverage = _coverage(latest_stored)
    items: dict[str, tuple[float | None, float | None, float]] = {
        "open_interest": (float(latest.open_interest), age, coverage),
        "oi_age_seconds": (age, age, coverage),
    }
    for window in windows:
        cutoff = as_of - timedelta(minutes=window)
        prior_stored = next(
            (
                stored
                for stored in reversed(records)
                if cast(OpenInterestRecord, stored.record).resolution_seconds
                == latest.resolution_seconds
                and cast(OpenInterestRecord, stored.record).sample_time <= cutoff
            ),
            None,
        )
        value = None
        prior_coverage = 0.0
        if prior_stored is not None:
            prior = cast(OpenInterestRecord, prior_stored.record)
            prior_coverage = min(coverage, _coverage(prior_stored))
            if prior.open_interest != 0:
                value = float(latest.open_interest / prior.open_interest - 1)
        items[f"oi_change_{window}m"] = (value, age, prior_coverage)
    return _fragment(FeatureFamily.OPEN_INTEREST, items)


def build_market_context_fragment(
    view: PointInTimeView,
    minute_builder: MinuteBarBuilder,
    target: InstrumentKey,
    as_of: datetime,
    symbols: tuple[str, ...],
    windows: tuple[int, ...],
) -> FeatureFragment:
    items: dict[str, tuple[float | None, float | None, float]] = {}
    window_end = completed_minute_end(as_of)
    for symbol in symbols:
        instrument = target.model_copy(update={"symbol": symbol})
        bars = minute_builder.build(view, instrument, as_of, max(windows) + 1)
        latest = bars[-1] if bars else None
        for window in windows:
            name = f"ctx_{symbol}_return_{window}m"
            cutoff = window_end - timedelta(minutes=window)
            prior = next(
                (bar for bar in reversed(bars) if bar.end <= cutoff),
                None,
            )
            value = None
            coverage = 0.0
            age = None
            if latest is not None:
                age = (as_of - latest.end).total_seconds()
            if latest is not None and prior is not None:
                value = log(float(latest.close / prior.close))
                observed = [
                    bar
                    for bar in bars
                    if cutoff <= bar.start and bar.end <= window_end
                ]
                coverage = min(
                    1.0,
                    sum(bar.coverage_ratio for bar in observed) / window,
                )
            items[name] = value, age, coverage
    return _fragment(FeatureFamily.MARKET_CONTEXT, items)


def build_calendar_fragment(as_of: datetime) -> FeatureFragment:
    minute_of_day = as_of.hour * 60 + as_of.minute
    tod_angle = 2 * pi * minute_of_day / 1440
    dow_angle = 2 * pi * as_of.weekday() / 7
    return _fragment(
        FeatureFamily.CALENDAR,
        {
            "tod_sin": (sin(tod_angle), 0.0, 1.0),
            "tod_cos": (cos(tod_angle), 0.0, 1.0),
            "dow_sin": (sin(dow_angle), 0.0, 1.0),
            "dow_cos": (cos(dow_angle), 0.0, 1.0),
        },
        observed_quality=FeatureSourceQuality.DERIVED,
    )
