"""Canonical value objects for UTC-aligned market statistics."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Literal


class DurationCode(StrEnum):
    PT1M = "PT1M"
    PT1H = "PT1H"
    P1D = "P1D"
    P1W = "P1W"
    P1M = "P1M"
    P1Y = "P1Y"


class CoverageState(StrEnum):
    COMPLETE = "complete"
    PARTIAL = "partial"
    MISSING = "missing"
    SPARSE = "sparse"
    UNAVAILABLE = "unavailable"
    PROVISIONAL = "provisional"


class AsOfAvailability(StrEnum):
    OBSERVED = "observed"
    CARRIED = "carried"
    MISSING = "missing"
    UNAVAILABLE = "unavailable"


DIRECT_PARENTS: Mapping[DurationCode, tuple[DurationCode, ...]] = {
    DurationCode.PT1M: (DurationCode.PT1H,),
    DurationCode.PT1H: (DurationCode.P1D,),
    DurationCode.P1D: (DurationCode.P1W, DurationCode.P1M, DurationCode.P1Y),
}


@dataclass(frozen=True, slots=True)
class Bucket:
    duration: DurationCode
    start: datetime
    end: datetime


@dataclass(frozen=True, slots=True)
class TradeFeatures:
    open: Decimal | None
    high: Decimal | None
    low: Decimal | None
    close: Decimal | None
    vwap: Decimal | None
    base_volume: Decimal
    quote_volume: Decimal
    taker_buy_base_volume: Decimal
    taker_sell_base_volume: Decimal
    aggregate_event_count: int
    underlying_trade_count: int | None
    first_sequence: int | None
    last_sequence: int | None
    min_quantity: Decimal | None
    max_quantity: Decimal | None
    mean_quantity: Decimal | None
    min_notional: Decimal | None
    max_notional: Decimal | None
    mean_notional: Decimal | None


@dataclass(frozen=True, slots=True)
class TradeCoverage:
    state: Literal["provisional", "verified"]
    terminal: bool
    complete: bool
    source: Literal["live_recent", "binance_archive"]
    source_checksum: str | None
    archive_import_ids: tuple[str, ...]
    first_event_time: datetime | None
    last_event_time: datetime | None
    known_gap_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class TradeNamespaceWrite:
    instrument_id: int
    bucket: Bucket
    feature_schema_version: int
    source_cutoff: datetime
    features: TradeFeatures
    coverage: TradeCoverage


@dataclass(frozen=True, slots=True)
class NamespaceCoverage:
    state: CoverageState
    terminal: bool
    expected_count: int | None
    observed_count: int
    raw_input_count: int
    gap_ids: tuple[str, ...]
    sources: tuple[str, ...]
    native_resolutions_seconds: tuple[int, ...]
    field_availability: Mapping[str, bool]
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CandleFeatures:
    open: Decimal | None
    high: Decimal | None
    low: Decimal | None
    close: Decimal | None
    base_volume: Decimal
    quote_volume: Decimal | None
    trade_count: int | None
    taker_buy_base_volume: Decimal | None
    taker_buy_quote_volume: Decimal | None
    observed_candles: int
    expected_candles: int


@dataclass(frozen=True, slots=True)
class FundingFeatures:
    count: int
    first_rate: Decimal | None
    first_time: datetime | None
    last_rate: Decimal | None
    last_time: datetime | None
    min_rate: Decimal | None
    max_rate: Decimal | None
    mean_rate: Decimal | None
    sum_rate: Decimal
    last_rate_asof_end: Decimal | None
    last_time_asof_end: datetime | None
    age_seconds: int | None
    availability: AsOfAvailability


@dataclass(frozen=True, slots=True)
class OpenInterestFeatures:
    count: int
    first_value: Decimal | None
    first_time: datetime | None
    last_value: Decimal | None
    last_time: datetime | None
    min_value: Decimal | None
    max_value: Decimal | None
    mean_value: Decimal | None
    absolute_change: Decimal | None
    relative_change: Decimal | None
    last_value_asof_end: Decimal | None
    last_time_asof_end: datetime | None
    age_seconds: int | None
    availability: AsOfAvailability
    sum_value: Decimal = Decimal(0)


FeatureValue = CandleFeatures | FundingFeatures | OpenInterestFeatures


@dataclass(frozen=True, slots=True)
class NamespaceWrite:
    instrument_id: int
    namespace: Literal["candles", "funding", "open_interest"]
    bucket: Bucket
    feature_schema_version: int
    source_cutoff: datetime
    features: FeatureValue
    coverage: NamespaceCoverage


def bucket_for(duration: DurationCode, instant: datetime) -> Bucket:
    """Return the UTC calendar bucket containing ``instant``."""

    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ValueError("timestamp_must_be_timezone_aware")
    instant = instant.astimezone(UTC)
    if duration is DurationCode.PT1M:
        start = instant.replace(second=0, microsecond=0)
        end = start + timedelta(minutes=1)
    elif duration is DurationCode.PT1H:
        start = instant.replace(minute=0, second=0, microsecond=0)
        end = start + timedelta(hours=1)
    elif duration is DurationCode.P1D:
        start = instant.replace(hour=0, minute=0, second=0, microsecond=0)
        end = start + timedelta(days=1)
    elif duration is DurationCode.P1W:
        day = instant.replace(hour=0, minute=0, second=0, microsecond=0)
        start = day - timedelta(days=day.weekday())
        end = start + timedelta(days=7)
    elif duration is DurationCode.P1M:
        start = instant.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        end = start.replace(
            year=start.year + (start.month == 12),
            month=1 if start.month == 12 else start.month + 1,
        )
    elif duration is DurationCode.P1Y:
        start = instant.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
        end = start.replace(year=start.year + 1)
    else:
        raise ValueError("unsupported_duration")
    return Bucket(duration, start, end)


def child_buckets(parent: Bucket) -> Iterator[Bucket]:
    """Yield the aligned direct children that exactly cover ``parent``."""

    if bucket_for(parent.duration, parent.start) != parent:
        raise ValueError("parent_bucket_must_be_aligned")
    child_duration = next(
        (child for child, parents in DIRECT_PARENTS.items() if parent.duration in parents),
        None,
    )
    if child_duration is None:
        raise ValueError("duration_has_no_children")

    cursor = parent.start
    while cursor < parent.end:
        child = bucket_for(child_duration, cursor)
        if child.start != cursor or child.end > parent.end:
            raise ValueError("parent_bucket_cannot_be_exactly_partitioned")
        yield child
        cursor = child.end
