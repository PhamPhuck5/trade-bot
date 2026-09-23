"""Associative candle statistics and coverage construction."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from historian.domain.market import Candle
from historian.domain.statistics import (
    Bucket,
    CandleFeatures,
    CoverageState,
    NamespaceCoverage,
    NamespaceWrite,
)
from historian.exchanges.errors import SourceContractError

_MINUTE = timedelta(minutes=1)


@dataclass(frozen=True, slots=True)
class NamespaceBuildContext:
    instrument_id: int
    bucket: Bucket
    feature_schema_version: int
    source_cutoff: datetime
    active_start: datetime
    active_end: datetime | None
    gap_ids: tuple[str, ...]
    source_exhausted: bool
    applicable: bool


class _OptionalDecimalTotal:
    def __init__(self) -> None:
        self.total = Decimal(0)
        self.complete = True

    def add(self, value: Decimal | None) -> None:
        if value is None:
            self.complete = False
        else:
            self.total += value

    def merge(self, other: _OptionalDecimalTotal) -> None:
        self.total += other.total
        self.complete = self.complete and other.complete


class _OptionalIntTotal:
    def __init__(self) -> None:
        self.total = 0
        self.complete = True

    def add(self, value: int | None) -> None:
        if value is None:
            self.complete = False
        else:
            self.total += value

    def merge(self, other: _OptionalIntTotal) -> None:
        self.total += other.total
        self.complete = self.complete and other.complete


class CandleAccumulator:
    """Order-independent, exactly mergeable aggregation of closed one-minute candles."""

    def __init__(self) -> None:
        self._open_times: set[datetime] = set()
        self._first: tuple[datetime, Decimal] | None = None
        self._last: tuple[datetime, Decimal] | None = None
        self._high: Decimal | None = None
        self._low: Decimal | None = None
        self._base_volume = Decimal(0)
        self._quote_volume = _OptionalDecimalTotal()
        self._trade_count = _OptionalIntTotal()
        self._taker_buy_base_volume = _OptionalDecimalTotal()
        self._taker_buy_quote_volume = _OptionalDecimalTotal()

    def add(self, candle: Candle) -> None:
        _validate_candle(candle)
        if candle.open_time in self._open_times:
            raise SourceContractError("duplicate_candle_open_time")
        self._open_times.add(candle.open_time)
        first = (candle.open_time, candle.open)
        last = (candle.open_time, candle.close)
        self._first = first if self._first is None else min(self._first, first, key=_by_time)
        self._last = last if self._last is None else max(self._last, last, key=_by_time)
        self._high = candle.high if self._high is None else max(self._high, candle.high)
        self._low = candle.low if self._low is None else min(self._low, candle.low)
        self._base_volume += candle.base_volume
        self._quote_volume.add(candle.quote_volume)
        self._trade_count.add(candle.trade_count)
        self._taker_buy_base_volume.add(candle.taker_buy_base_volume)
        self._taker_buy_quote_volume.add(candle.taker_buy_quote_volume)

    def merge(self, other: CandleAccumulator) -> None:
        if not isinstance(other, CandleAccumulator):
            raise TypeError("candle_accumulator_required")
        if self._open_times.intersection(other._open_times):
            raise SourceContractError("duplicate_candle_open_time")
        self._open_times.update(other._open_times)
        self._first = _optional_min_by_time(self._first, other._first)
        self._last = _optional_max_by_time(self._last, other._last)
        self._high = _optional_max(self._high, other._high)
        self._low = _optional_min(self._low, other._low)
        self._base_volume += other._base_volume
        self._quote_volume.merge(other._quote_volume)
        self._trade_count.merge(other._trade_count)
        self._taker_buy_base_volume.merge(other._taker_buy_base_volume)
        self._taker_buy_quote_volume.merge(other._taker_buy_quote_volume)

    def finish(self, expected_candles: int) -> CandleFeatures:
        if (
            isinstance(expected_candles, bool)
            or not isinstance(expected_candles, int)
            or expected_candles < 0
        ):
            raise ValueError("invalid_expected_candle_count")
        observed = len(self._open_times)
        return CandleFeatures(
            open=None if self._first is None else self._first[1],
            high=self._high,
            low=self._low,
            close=None if self._last is None else self._last[1],
            base_volume=self._base_volume,
            quote_volume=_optional_decimal_result(self._quote_volume, observed),
            trade_count=_optional_int_result(self._trade_count, observed),
            taker_buy_base_volume=_optional_decimal_result(self._taker_buy_base_volume, observed),
            taker_buy_quote_volume=_optional_decimal_result(self._taker_buy_quote_volume, observed),
            observed_candles=observed,
            expected_candles=expected_candles,
        )


def reduce_candles(candles: Iterable[Candle], expected_candles: int) -> CandleFeatures:
    accumulator = CandleAccumulator()
    for candle in candles:
        accumulator.add(candle)
    return accumulator.finish(expected_candles)


def fold_candle_children(children: Iterable[CandleFeatures]) -> CandleFeatures:
    """Fold chronologically ordered children without treating empty children as unknown."""

    values = tuple(children)
    nonempty = tuple(item for item in values if item.observed_candles > 0)
    observed = sum(item.observed_candles for item in values)
    expected = sum(item.expected_candles for item in values)
    return CandleFeatures(
        open=None if not nonempty else nonempty[0].open,
        high=_items_max(item.high for item in nonempty),
        low=_items_min(item.low for item in nonempty),
        close=None if not nonempty else nonempty[-1].close,
        base_volume=sum((item.base_volume for item in values), Decimal(0)),
        quote_volume=_fold_optional_decimal(nonempty, "quote_volume"),
        trade_count=_fold_optional_int(nonempty, "trade_count"),
        taker_buy_base_volume=_fold_optional_decimal(nonempty, "taker_buy_base_volume"),
        taker_buy_quote_volume=_fold_optional_decimal(nonempty, "taker_buy_quote_volume"),
        observed_candles=observed,
        expected_candles=expected,
    )


def expected_candle_count(
    bucket: Bucket,
    onboard: datetime | None,
    delivery: datetime | None,
    bootstrap_start: datetime,
) -> int:
    """Count complete aligned minute slots in the active bucket intersection."""

    _validate_bucket(bucket)
    _require_utc(bootstrap_start)
    if onboard is not None:
        _require_utc(onboard)
    if delivery is not None:
        _require_utc(delivery)
    start = _ceil_minute(max(bucket.start, onboard or bootstrap_start))
    end = min(bucket.end, delivery or bucket.end)
    return max(0, int((end - start).total_seconds()) // 60)


def build_candle_namespace(
    context: NamespaceBuildContext, candles: Iterable[Candle]
) -> NamespaceWrite:
    """Build one candle namespace from raw observations and an explicit source frontier."""

    _validate_context(context)
    raw = tuple(candles)
    seen: set[datetime] = set()
    for candle in raw:
        _validate_candle(candle)
        if candle.instrument_id != context.instrument_id:
            raise SourceContractError("candle_instrument_mismatch")
        if not context.bucket.start <= candle.open_time < context.bucket.end:
            raise SourceContractError("candle_out_of_bucket")
        if candle.open_time in seen:
            raise SourceContractError("duplicate_candle_open_time")
        seen.add(candle.open_time)

    expected = (
        expected_candle_count(
            context.bucket,
            context.active_start,
            context.active_end,
            context.active_start,
        )
        if context.applicable
        else 0
    )
    active_start = _ceil_minute(max(context.bucket.start, context.active_start))
    active_slot_end = active_start + expected * _MINUTE
    selected = tuple(
        candle
        for candle in raw
        if context.applicable and active_start <= candle.open_time < active_slot_end
    )
    features = reduce_candles(selected, expected)
    if features.observed_candles > expected:
        raise SourceContractError("candle_observations_exceed_expected_slots")

    gap_ids = tuple(sorted(set(context.gap_ids)))
    state, terminal, reasons = _coverage_state(
        applicable=context.applicable,
        expected=expected,
        observed=features.observed_candles,
        range_closed=context.source_cutoff >= active_slot_end,
        source_exhausted=context.source_exhausted,
        gap_ids=gap_ids,
    )
    source_cutoff = (
        max(max(item.open_time, item.close_time) for item in selected)
        if selected
        else context.source_cutoff
    )
    return NamespaceWrite(
        instrument_id=context.instrument_id,
        namespace="candles",
        bucket=context.bucket,
        feature_schema_version=context.feature_schema_version,
        source_cutoff=source_cutoff,
        features=features,
        coverage=NamespaceCoverage(
            state=state,
            terminal=terminal,
            expected_count=expected,
            observed_count=features.observed_candles,
            raw_input_count=len(raw),
            gap_ids=gap_ids,
            sources=tuple(sorted({item.source for item in selected})),
            native_resolutions_seconds=(60,) if selected else (),
            field_availability=_field_availability(features),
            reason_codes=reasons,
        ),
    )


def _coverage_state(
    *,
    applicable: bool,
    expected: int,
    observed: int,
    range_closed: bool,
    source_exhausted: bool,
    gap_ids: tuple[str, ...],
) -> tuple[CoverageState, bool, tuple[str, ...]]:
    if not applicable:
        return CoverageState.UNAVAILABLE, True, ("not_applicable_to_market",)
    if expected == 0:
        return CoverageState.UNAVAILABLE, True, ("instrument_not_active",)
    if observed == expected:
        return CoverageState.COMPLETE, True, ()
    if source_exhausted:
        if not gap_ids:
            raise SourceContractError("missing_candle_gap_ids_required")
        return (
            CoverageState.SPARSE,
            True,
            ("authoritative_source_exhausted", "missing_expected_candles"),
        )
    if not range_closed:
        return CoverageState.PROVISIONAL, False, ("source_range_open",)
    if not gap_ids:
        raise SourceContractError("missing_candle_gap_ids_required")
    return CoverageState.PARTIAL, False, ("missing_expected_candles", "repairable_gap")


def _field_availability(features: CandleFeatures) -> dict[str, bool]:
    observed = features.observed_candles > 0
    return {
        "base_volume": observed,
        "close": features.close is not None,
        "high": features.high is not None,
        "low": features.low is not None,
        "open": features.open is not None,
        "quote_volume": observed and features.quote_volume is not None,
        "taker_buy_base_volume": observed and features.taker_buy_base_volume is not None,
        "taker_buy_quote_volume": observed and features.taker_buy_quote_volume is not None,
        "trade_count": observed and features.trade_count is not None,
    }


def _validate_context(context: NamespaceBuildContext) -> None:
    if not isinstance(context, NamespaceBuildContext):
        raise TypeError("candle_namespace_context_required")
    if (
        isinstance(context.instrument_id, bool)
        or not isinstance(context.instrument_id, int)
        or context.instrument_id <= 0
    ):
        raise ValueError("invalid_instrument_id")
    if (
        isinstance(context.feature_schema_version, bool)
        or not isinstance(context.feature_schema_version, int)
        or context.feature_schema_version <= 0
    ):
        raise ValueError("invalid_feature_schema_version")
    _validate_bucket(context.bucket)
    _require_utc(context.source_cutoff)
    _require_utc(context.active_start)
    if context.active_end is not None:
        _require_utc(context.active_end)
    if any(not isinstance(item, str) or not item for item in context.gap_ids):
        raise ValueError("invalid_candle_gap_ids")
    if not isinstance(context.source_exhausted, bool) or not isinstance(context.applicable, bool):
        raise ValueError("invalid_candle_namespace_context")


def _validate_bucket(bucket: Bucket) -> None:
    if not isinstance(bucket, Bucket):
        raise TypeError("statistics_bucket_required")
    _require_utc(bucket.start)
    _require_utc(bucket.end)
    if bucket.start >= bucket.end:
        raise ValueError("invalid_statistics_bucket")


def _validate_candle(candle: Candle) -> None:
    if not isinstance(candle, Candle) or candle.interval_seconds != 60 or not candle.is_closed:
        raise SourceContractError("closed_one_minute_candle_required")
    _require_utc(candle.open_time)
    _require_utc(candle.close_time)
    if candle.open_time.second != 0 or candle.open_time.microsecond != 0:
        raise SourceContractError("candle_open_time_must_be_minute_aligned")
    if not candle.open_time <= candle.close_time <= candle.open_time + _MINUTE:
        raise SourceContractError("candle_close_time_invalid")


def _require_utc(value: datetime) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise ValueError("timestamp_must_be_utc")


def _ceil_minute(value: datetime) -> datetime:
    value = value.astimezone(UTC)
    floor = value.replace(second=0, microsecond=0)
    return floor if value == floor else floor + _MINUTE


def _by_time(value: tuple[datetime, Decimal]) -> datetime:
    return value[0]


def _optional_min_by_time(
    left: tuple[datetime, Decimal] | None,
    right: tuple[datetime, Decimal] | None,
) -> tuple[datetime, Decimal] | None:
    if left is None:
        return right
    if right is None:
        return left
    return min(left, right, key=_by_time)


def _optional_max_by_time(
    left: tuple[datetime, Decimal] | None,
    right: tuple[datetime, Decimal] | None,
) -> tuple[datetime, Decimal] | None:
    if left is None:
        return right
    if right is None:
        return left
    return max(left, right, key=_by_time)


def _optional_min(left: Decimal | None, right: Decimal | None) -> Decimal | None:
    if left is None:
        return right
    if right is None:
        return left
    return min(left, right)


def _optional_max(left: Decimal | None, right: Decimal | None) -> Decimal | None:
    if left is None:
        return right
    if right is None:
        return left
    return max(left, right)


def _optional_decimal_result(total: _OptionalDecimalTotal, observed: int) -> Decimal | None:
    return total.total if observed > 0 and total.complete else None


def _optional_int_result(total: _OptionalIntTotal, observed: int) -> int | None:
    return total.total if observed > 0 and total.complete else None


def _fold_optional_decimal(children: tuple[CandleFeatures, ...], field: str) -> Decimal | None:
    values = tuple(getattr(child, field) for child in children)
    if not values or any(value is None for value in values):
        return None
    return sum((value for value in values if isinstance(value, Decimal)), Decimal(0))


def _fold_optional_int(children: tuple[CandleFeatures, ...], field: str) -> int | None:
    values = tuple(getattr(child, field) for child in children)
    if not values or any(value is None for value in values):
        return None
    return sum(value for value in values if isinstance(value, int))


def _items_min(items: Iterable[Decimal | None]) -> Decimal | None:
    values = tuple(item for item in items if item is not None)
    return None if not values else min(values)


def _items_max(items: Iterable[Decimal | None]) -> Decimal | None:
    values = tuple(item for item in items if item is not None)
    return None if not values else max(values)
