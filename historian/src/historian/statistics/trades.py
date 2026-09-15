"""Exact associative aggregation for canonical aggregate trades."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from historian.domain.market import AggTrade
from historian.domain.statistics import Bucket, DurationCode, TradeFeatures, bucket_for


class TradeAccumulator:
    def __init__(self) -> None:
        self._first: tuple[tuple[datetime, int], Decimal, int] | None = None
        self._last: tuple[tuple[datetime, int], Decimal, int] | None = None
        self._high: Decimal | None = None
        self._low: Decimal | None = None
        self._base = Decimal(0)
        self._quote = Decimal(0)
        self._taker_buy = Decimal(0)
        self._taker_sell = Decimal(0)
        self._event_count = 0
        self._min_quantity: Decimal | None = None
        self._max_quantity: Decimal | None = None
        self._min_notional: Decimal | None = None
        self._max_notional: Decimal | None = None
        self._native_ranges: list[tuple[tuple[datetime, int], int, int]] = []
        self._native_ranges_complete = True

    def add(self, trade: AggTrade) -> None:
        key = (trade.event_time, trade.native_aggregate_id)
        ordered = (key, trade.price, trade.native_aggregate_id)
        self._first = _min_by_key(self._first, ordered)
        self._last = _max_by_key(self._last, ordered)
        self._high = trade.price if self._high is None else max(self._high, trade.price)
        self._low = trade.price if self._low is None else min(self._low, trade.price)
        self._base += trade.quantity
        self._quote += trade.quote_quantity
        if trade.buyer_is_maker:
            self._taker_sell += trade.quantity
        else:
            self._taker_buy += trade.quantity
        self._event_count += 1
        self._min_quantity = _optional_min(self._min_quantity, trade.quantity)
        self._max_quantity = _optional_max(self._max_quantity, trade.quantity)
        self._min_notional = _optional_min(self._min_notional, trade.quote_quantity)
        self._max_notional = _optional_max(self._max_notional, trade.quote_quantity)
        self._add_native_range(key, trade.first_native_trade_id, trade.last_native_trade_id)

    def merge(self, other: TradeAccumulator) -> None:
        self._first = _min_by_key(self._first, other._first)
        self._last = _max_by_key(self._last, other._last)
        self._high = _optional_max(self._high, other._high)
        self._low = _optional_min(self._low, other._low)
        self._base += other._base
        self._quote += other._quote
        self._taker_buy += other._taker_buy
        self._taker_sell += other._taker_sell
        self._event_count += other._event_count
        self._min_quantity = _optional_min(self._min_quantity, other._min_quantity)
        self._max_quantity = _optional_max(self._max_quantity, other._max_quantity)
        self._min_notional = _optional_min(self._min_notional, other._min_notional)
        self._max_notional = _optional_max(self._max_notional, other._max_notional)
        self._native_ranges.extend(other._native_ranges)
        self._native_ranges_complete = (
            self._native_ranges_complete and other._native_ranges_complete
        )

    def finish(self) -> TradeFeatures:
        underlying_count = self._underlying_trade_count()
        return TradeFeatures(
            open=None if self._first is None else self._first[1],
            high=self._high,
            low=self._low,
            close=None if self._last is None else self._last[1],
            vwap=None if self._base == 0 else self._quote / self._base,
            base_volume=self._base,
            quote_volume=self._quote,
            taker_buy_base_volume=self._taker_buy,
            taker_sell_base_volume=self._taker_sell,
            aggregate_event_count=self._event_count,
            underlying_trade_count=underlying_count,
            first_sequence=None if self._first is None else self._first[2],
            last_sequence=None if self._last is None else self._last[2],
            min_quantity=self._min_quantity,
            max_quantity=self._max_quantity,
            mean_quantity=None if self._event_count == 0 else self._base / self._event_count,
            min_notional=self._min_notional,
            max_notional=self._max_notional,
            mean_notional=None if self._event_count == 0 else self._quote / self._event_count,
        )

    def _add_native_range(
        self,
        key: tuple[datetime, int],
        first: int | None,
        last: int | None,
    ) -> None:
        if first is None or last is None or first > last:
            self._native_ranges_complete = False
            return
        self._native_ranges.append((key, first, last))

    def _underlying_trade_count(self) -> int | None:
        if not self._native_ranges_complete:
            return None
        previous_end: int | None = None
        total = 0
        for _, first, last in sorted(self._native_ranges, key=lambda item: item[0]):
            if previous_end is not None and first <= previous_end:
                return None
            total += last - first + 1
            previous_end = last
        return total


def reduce_trades(trades: Iterable[AggTrade]) -> TradeFeatures:
    accumulator = TradeAccumulator()
    for trade in trades:
        accumulator.add(trade)
    return accumulator.finish()


def fold_trade_children(children: Iterable[TradeFeatures]) -> TradeFeatures:
    items = tuple(children)
    nonempty = tuple(item for item in items if item.aggregate_event_count)
    event_count = sum(item.aggregate_event_count for item in items)
    base = sum((item.base_volume for item in items), start=Decimal(0))
    quote = sum((item.quote_volume for item in items), start=Decimal(0))
    underlying = (
        None
        if any(item.underlying_trade_count is None for item in items)
        else sum(item.underlying_trade_count or 0 for item in items)
    )
    return TradeFeatures(
        open=None if not nonempty else nonempty[0].open,
        high=_items_max(item.high for item in nonempty),
        low=_items_min(item.low for item in nonempty),
        close=None if not nonempty else nonempty[-1].close,
        vwap=None if base == 0 else quote / base,
        base_volume=base,
        quote_volume=quote,
        taker_buy_base_volume=sum((item.taker_buy_base_volume for item in items), start=Decimal(0)),
        taker_sell_base_volume=sum(
            (item.taker_sell_base_volume for item in items), start=Decimal(0)
        ),
        aggregate_event_count=event_count,
        underlying_trade_count=underlying,
        first_sequence=None if not nonempty else nonempty[0].first_sequence,
        last_sequence=None if not nonempty else nonempty[-1].last_sequence,
        min_quantity=_items_min(item.min_quantity for item in nonempty),
        max_quantity=_items_max(item.max_quantity for item in nonempty),
        mean_quantity=None if event_count == 0 else base / event_count,
        min_notional=_items_min(item.min_notional for item in nonempty),
        max_notional=_items_max(item.max_notional for item in nonempty),
        mean_notional=None if event_count == 0 else quote / event_count,
    )


@dataclass(frozen=True, slots=True)
class _ReducedBucket:
    bucket: Bucket
    features: TradeFeatures
    first_event_time: datetime | None
    last_event_time: datetime | None


class _OrderedTradeAccumulator(TradeAccumulator):
    """Native-range validation for the already strictly ordered archive stream."""

    def __init__(self) -> None:
        super().__init__()
        self._previous_native_end: int | None = None
        self._native_count = 0

    def _add_native_range(
        self, key: tuple[datetime, int], first: int | None, last: int | None
    ) -> None:
        if (
            first is None
            or last is None
            or first > last
            or (self._previous_native_end is not None and first <= self._previous_native_end)
        ):
            self._native_ranges_complete = False
            return
        self._native_count += last - first + 1
        self._previous_native_end = last

    def _underlying_trade_count(self) -> int | None:
        return self._native_count if self._native_ranges_complete else None


class _StreamingBucketReducer:
    """Keep one accumulator while emitting all fully source-covered buckets."""

    def __init__(
        self,
        duration: DurationCode,
        source_start: datetime,
        source_end: datetime,
    ) -> None:
        self._duration = duration
        self._source_end = source_end
        first = bucket_for(duration, source_start)
        self._current = first if first.start == source_start else bucket_for(duration, first.end)
        self._accumulator = _OrderedTradeAccumulator()
        self._first_event_time: datetime | None = None
        self._last_event_time: datetime | None = None

    def add(self, trade: AggTrade) -> Iterator[_ReducedBucket]:
        target = bucket_for(self._duration, trade.event_time)
        if target.start < self._current.start:
            return
        while self._current.start < target.start and self._current.end <= self._source_end:
            yield self._finish_current()
            self._advance()
        if target == self._current and target.end <= self._source_end:
            self._accumulator.add(trade)
            if self._first_event_time is None:
                self._first_event_time = trade.event_time
            self._last_event_time = trade.event_time

    def finish(self) -> Iterator[_ReducedBucket]:
        while self._current.end <= self._source_end:
            yield self._finish_current()
            self._advance()

    def _finish_current(self) -> _ReducedBucket:
        return _ReducedBucket(
            self._current,
            self._accumulator.finish(),
            self._first_event_time,
            self._last_event_time,
        )

    def _advance(self) -> None:
        self._current = bucket_for(self._duration, self._current.end)
        self._accumulator = _OrderedTradeAccumulator()
        self._first_event_time = None
        self._last_event_time = None


def _min_by_key(
    left: tuple[tuple[datetime, int], Decimal, int] | None,
    right: tuple[tuple[datetime, int], Decimal, int] | None,
) -> tuple[tuple[datetime, int], Decimal, int] | None:
    if left is None:
        return right
    if right is None:
        return left
    return min(left, right, key=lambda item: item[0])


def _max_by_key(
    left: tuple[tuple[datetime, int], Decimal, int] | None,
    right: tuple[tuple[datetime, int], Decimal, int] | None,
) -> tuple[tuple[datetime, int], Decimal, int] | None:
    if left is None:
        return right
    if right is None:
        return left
    return max(left, right, key=lambda item: item[0])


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


def _items_min(items: Iterable[Decimal | None]) -> Decimal | None:
    values = tuple(item for item in items if item is not None)
    return None if not values else min(values)


def _items_max(items: Iterable[Decimal | None]) -> Decimal | None:
    values = tuple(item for item in items if item is not None)
    return None if not values else max(values)
