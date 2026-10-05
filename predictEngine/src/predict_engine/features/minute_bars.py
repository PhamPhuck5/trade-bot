from __future__ import annotations

from collections import OrderedDict, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal, cast

from pydantic import Field

from predict_engine.data.contracts import (
    AggTradeRecord,
    CandleRecord,
    CoverageState,
    DataKind,
    FrozenModel,
    InputSource,
    InstrumentKey,
    MarketDecimal,
    MarketStatisticsRecord,
    UtcDateTime,
)
from predict_engine.features.contracts import FeatureSourceQuality
from predict_engine.features.point_in_time import (
    PointInTimeView,
    StoredRecord,
    gap_available_at,
)


class MinuteBar(FrozenModel):
    start: UtcDateTime
    end: UtcDateTime
    open: MarketDecimal = Field(gt=0)
    high: MarketDecimal = Field(gt=0)
    low: MarketDecimal = Field(gt=0)
    close: MarketDecimal = Field(gt=0)
    vwap: MarketDecimal | None = Field(default=None, gt=0)
    base_volume: MarketDecimal = Field(ge=0)
    quote_volume: MarketDecimal | None = Field(default=None, ge=0)
    taker_buy_base_volume: MarketDecimal | None = Field(default=None, ge=0)
    taker_sell_base_volume: MarketDecimal | None = Field(default=None, ge=0)
    aggregate_event_count: int | None = Field(default=None, ge=0)
    underlying_trade_count: int | None = Field(default=None, ge=0)
    first_sequence: int | None = Field(default=None, ge=0)
    last_sequence: int | None = Field(default=None, ge=0)
    min_quantity: MarketDecimal | None = Field(default=None, ge=0)
    max_quantity: MarketDecimal | None = Field(default=None, ge=0)
    mean_quantity: MarketDecimal | None = Field(default=None, ge=0)
    min_notional: MarketDecimal | None = Field(default=None, ge=0)
    max_notional: MarketDecimal | None = Field(default=None, ge=0)
    mean_notional: MarketDecimal | None = Field(default=None, ge=0)
    coverage_ratio: float = Field(ge=0, le=1)
    source_quality: FeatureSourceQuality = FeatureSourceQuality.OBSERVED
    source: Literal["market_statistics", "agg_trade", "candle"]


@dataclass(frozen=True, slots=True)
class _BarCandidate:
    bar: MinuteBar
    input_sources: frozenset[InputSource]


def _minute(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(second=0, microsecond=0)


def completed_minute_end(as_of: datetime) -> datetime:
    """Return the latest canonical minute boundary complete at ``as_of``."""
    return _minute(as_of)


def _coverage(state: CoverageState) -> float:
    return {
        CoverageState.COMPLETE: 1.0,
        CoverageState.VERIFIED: 1.0,
        CoverageState.SPARSE: 0.75,
        CoverageState.PARTIAL: 0.5,
        CoverageState.PROVISIONAL: 0.5,
        CoverageState.MISSING: 0.0,
        CoverageState.UNAVAILABLE: 0.0,
    }[state]


def _source_quality(state: CoverageState) -> FeatureSourceQuality:
    if state is CoverageState.VERIFIED:
        return FeatureSourceQuality.VERIFIED
    if state is CoverageState.PROVISIONAL:
        return FeatureSourceQuality.PROVISIONAL
    if state in {CoverageState.MISSING, CoverageState.UNAVAILABLE}:
        return FeatureSourceQuality.MISSING
    return FeatureSourceQuality.OBSERVED


def _record_coverage(
    stored: StoredRecord,
    start: datetime,
    end: datetime,
    as_of: datetime,
) -> float:
    natural_gaps = tuple(
        gap for gap in stored.batch_gaps if not gap.reason.startswith("simulated:")
    )
    if stored.batch_coverage is CoverageState.PARTIAL and natural_gaps:
        if stored.input_source is InputSource.HISTORIAN_EXPORT:
            overlaps = any(
                gap.start < end
                and gap.end > start
                and gap_available_at(gap, stored.batch_source_cutoff, stored.input_source) <= as_of
                for gap in natural_gaps
            )
            return 0.5 if overlaps else 1.0
        all_gaps_known = all(
            gap_available_at(
                gap,
                stored.batch_source_cutoff,
                stored.input_source,
            )
            <= as_of
            for gap in natural_gaps
        )
        overlaps = any(gap.start < end and gap.end > start for gap in natural_gaps)
        if all_gaps_known and not overlaps:
            return 1.0
    return _coverage(stored.batch_coverage)


def _underlying_trade_count(trades: list[AggTradeRecord]) -> int | None:
    ranges = []
    for trade in trades:
        first = trade.first_native_trade_id
        last = trade.last_native_trade_id
        if first is None or last is None or first > last:
            return None
        ranges.append(((trade.event_time, trade.native_aggregate_id), first, last))
    total = 0
    previous_end: int | None = None
    for _, first, last in sorted(ranges):
        if previous_end is not None and first <= previous_end:
            return None
        total += last - first + 1
        previous_end = last
    return total


def _decimal(values: Mapping[str, object], name: str) -> Decimal | None:
    value = values.get(name)
    return None if value is None else Decimal(str(value))


def _integer(values: Mapping[str, object], name: str) -> int | None:
    value = values.get(name)
    return None if value is None else int(str(value))


class MinuteBarBuilder:
    def __init__(self) -> None:
        self._statistics_bars: OrderedDict[int, tuple[MarketStatisticsRecord, MinuteBar]] = (
            OrderedDict()
        )

    def build(
        self,
        view: PointInTimeView,
        instrument: InstrumentKey,
        as_of: UtcDateTime,
        lookback_minutes: int,
    ) -> tuple[MinuteBar, ...]:
        start = _minute(as_of) - timedelta(minutes=lookback_minutes)
        candidates: dict[datetime, list[_BarCandidate]] = defaultdict(list)
        self._add_statistics(candidates, view, instrument, start, as_of)
        self._add_trades(candidates, view, instrument, start, as_of)
        self._add_candles(candidates, view, instrument, start, as_of)
        selected: list[MinuteBar] = []
        priority = {"market_statistics": 3, "agg_trade": 2, "candle": 1}
        quality_rank = {
            FeatureSourceQuality.MISSING: 0,
            FeatureSourceQuality.PROVISIONAL: 1,
            FeatureSourceQuality.DERIVED: 2,
            FeatureSourceQuality.OBSERVED: 3,
            FeatureSourceQuality.VERIFIED: 4,
        }
        for options in candidates.values():
            scoped_options = []
            for candidate in options:
                option = candidate.bar
                kind = {
                    "market_statistics": DataKind.MARKET_STATISTICS,
                    "agg_trade": DataKind.AGG_TRADE,
                    "candle": DataKind.CANDLE,
                }[option.source]
                gaps = view.gaps_overlapping(
                    instrument,
                    option.start,
                    option.end,
                    frozenset({kind}),
                    as_of=as_of,
                    input_sources=candidate.input_sources,
                    native_kinds=(
                        frozenset({DataKind.MARKET_STATISTICS, DataKind.AGG_TRADE})
                        if kind is DataKind.MARKET_STATISTICS
                        else frozenset({kind})
                    ),
                )
                if gaps:
                    option = option.model_copy(
                        update={"coverage_ratio": min(option.coverage_ratio, 0.5)}
                    )
                scoped_options.append(_BarCandidate(option, candidate.input_sources))
            bar = max(
                scoped_options,
                key=lambda item: (
                    item.bar.coverage_ratio,
                    quality_rank[item.bar.source_quality],
                    priority[item.bar.source],
                ),
            ).bar
            selected.append(bar)
        return tuple(sorted(selected, key=lambda item: item.start))

    def _add_trades(
        self,
        target: dict[datetime, list[_BarCandidate]],
        view: PointInTimeView,
        instrument: InstrumentKey,
        start: datetime,
        as_of: datetime,
    ) -> None:
        grouped: dict[datetime, list[StoredRecord]] = defaultdict(list)
        for stored in view.records_as_of(instrument, DataKind.AGG_TRADE, as_of, start=start):
            record = cast(AggTradeRecord, stored.record)
            if start <= record.event_time < as_of:
                grouped[_minute(record.event_time)].append(stored)
        for bucket, rows in grouped.items():
            if bucket + timedelta(minutes=1) > as_of:
                continue
            trades = sorted(
                (cast(AggTradeRecord, row.record) for row in rows),
                key=lambda row: (row.event_time, row.native_aggregate_id),
            )
            base = sum((row.quantity for row in trades), Decimal(0))
            quote = sum((row.quote_quantity for row in trades), Decimal(0))
            buy = sum(
                (row.quantity for row in trades if not row.buyer_is_maker),
                Decimal(0),
            )
            sell = base - buy
            quantities = [row.quantity for row in trades]
            notionals = [row.quote_quantity for row in trades]
            count = len(trades)
            batch_state = min(
                (row.batch_coverage for row in rows),
                key=_coverage,
            )
            end = bucket + timedelta(minutes=1)
            target[bucket].append(
                _BarCandidate(
                    MinuteBar(
                        start=bucket,
                        end=end,
                        open=trades[0].price,
                        high=max(row.price for row in trades),
                        low=min(row.price for row in trades),
                        close=trades[-1].price,
                        vwap=quote / base,
                        base_volume=base,
                        quote_volume=quote,
                        taker_buy_base_volume=buy,
                        taker_sell_base_volume=sell,
                        aggregate_event_count=count,
                        underlying_trade_count=_underlying_trade_count(trades),
                        first_sequence=trades[0].native_aggregate_id,
                        last_sequence=trades[-1].native_aggregate_id,
                        min_quantity=min(quantities),
                        max_quantity=max(quantities),
                        mean_quantity=base / count,
                        min_notional=min(notionals),
                        max_notional=max(notionals),
                        mean_notional=quote / count,
                        coverage_ratio=min(
                            _record_coverage(row, bucket, end, as_of) for row in rows
                        ),
                        source_quality=_source_quality(batch_state),
                        source="agg_trade",
                    ),
                    frozenset(row.input_source for row in rows),
                )
            )

    def _add_candles(
        self,
        target: dict[datetime, list[_BarCandidate]],
        view: PointInTimeView,
        instrument: InstrumentKey,
        start: datetime,
        as_of: datetime,
    ) -> None:
        for stored in view.records_as_of(instrument, DataKind.CANDLE, as_of, start=start):
            row = cast(CandleRecord, stored.record)
            if row.interval_seconds != 60 or not start <= row.open_time < as_of:
                continue
            bucket = _minute(row.open_time)
            canonical_end = bucket + timedelta(minutes=1)
            if canonical_end > as_of:
                continue
            sell = None
            if row.taker_buy_base_volume is not None:
                sell = row.base_volume - row.taker_buy_base_volume
            target[bucket].append(
                _BarCandidate(
                    MinuteBar(
                        start=bucket,
                        end=canonical_end,
                        open=row.open,
                        high=row.high,
                        low=row.low,
                        close=row.close,
                        vwap=(
                            row.quote_volume / row.base_volume
                            if row.quote_volume is not None and row.base_volume > 0
                            else None
                        ),
                        base_volume=row.base_volume,
                        quote_volume=row.quote_volume,
                        taker_buy_base_volume=row.taker_buy_base_volume,
                        taker_sell_base_volume=sell,
                        aggregate_event_count=None,
                        underlying_trade_count=None,
                        first_sequence=None,
                        last_sequence=None,
                        min_quantity=None,
                        max_quantity=None,
                        mean_quantity=None,
                        min_notional=None,
                        max_notional=None,
                        mean_notional=None,
                        coverage_ratio=_record_coverage(
                            stored,
                            bucket,
                            canonical_end,
                            as_of,
                        ),
                        source_quality=_source_quality(stored.batch_coverage),
                        source="candle",
                    ),
                    frozenset({stored.input_source}),
                )
            )

    def _add_statistics(
        self,
        target: dict[datetime, list[_BarCandidate]],
        view: PointInTimeView,
        instrument: InstrumentKey,
        start: datetime,
        as_of: datetime,
    ) -> None:
        for stored in view.records_as_of(
            instrument, DataKind.MARKET_STATISTICS, as_of, start=start
        ):
            row = cast(MarketStatisticsRecord, stored.record)
            if (
                row.duration_code != "PT1M"
                or not row.is_final
                or not start <= row.start_time < as_of
            ):
                continue
            cached = self._statistics_bars.get(id(row))
            if cached is not None:
                # Availability was checked by the view; gap knowledge is still
                # applied in build() on every call. Retain the immutable record
                # alongside its bar to prevent object-id reuse across views.
                bar = cached[1]
                if bar.end <= as_of:
                    self._statistics_bars.move_to_end(id(row))
                    target[bar.start].append(_BarCandidate(bar, frozenset({stored.input_source})))
                continue
            values = row.features.get("trades")
            if not isinstance(values, Mapping):
                continue
            coverage = row.native_coverage.get("trades", {})
            if not isinstance(coverage, Mapping):
                continue
            state = coverage.get("state")
            terminal = coverage.get("terminal") is True
            complete = coverage.get("complete") is True
            if coverage.get("known_gap_ids"):
                complete = False
            if state == "provisional" or not terminal:
                continue
            open_price = _decimal(values, "open")
            high_price = _decimal(values, "high")
            low_price = _decimal(values, "low")
            close_price = _decimal(values, "close")
            base_volume = _decimal(values, "base_volume")
            if (
                open_price is None
                or high_price is None
                or low_price is None
                or close_price is None
                or base_volume is None
            ):
                continue
            bucket = _minute(row.start_time)
            canonical_end = bucket + timedelta(minutes=1)
            if canonical_end > as_of:
                continue
            quality = (
                FeatureSourceQuality.VERIFIED
                if state == "verified" and complete
                else FeatureSourceQuality.OBSERVED
            )
            bar = MinuteBar(
                start=bucket,
                end=canonical_end,
                open=open_price,
                high=high_price,
                low=low_price,
                close=close_price,
                vwap=(Decimal(str(values["vwap"])) if values.get("vwap") is not None else None),
                base_volume=base_volume,
                quote_volume=(
                    Decimal(str(values["quote_volume"]))
                    if values.get("quote_volume") is not None
                    else None
                ),
                taker_buy_base_volume=(
                    Decimal(str(values["taker_buy_base_volume"]))
                    if values.get("taker_buy_base_volume") is not None
                    else None
                ),
                taker_sell_base_volume=(
                    Decimal(str(values["taker_sell_base_volume"]))
                    if values.get("taker_sell_base_volume") is not None
                    else None
                ),
                aggregate_event_count=_integer(values, "aggregate_event_count"),
                underlying_trade_count=_integer(values, "underlying_trade_count"),
                first_sequence=_integer(values, "first_sequence"),
                last_sequence=_integer(values, "last_sequence"),
                min_quantity=_decimal(values, "min_quantity"),
                max_quantity=_decimal(values, "max_quantity"),
                mean_quantity=_decimal(values, "mean_quantity"),
                min_notional=_decimal(values, "min_notional"),
                max_notional=_decimal(values, "max_notional"),
                mean_notional=_decimal(values, "mean_notional"),
                coverage_ratio=1.0 if complete else 0.5,
                source_quality=quality,
                source="market_statistics",
            )
            self._statistics_bars[id(row)] = (row, bar)
            if len(self._statistics_bars) > 1024:
                self._statistics_bars.popitem(last=False)
            target[bucket].append(_BarCandidate(bar, frozenset({stored.input_source})))
