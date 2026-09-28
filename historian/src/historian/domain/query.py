"""Immutable public query commands and result records."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Generic, Literal, TypeVar
from uuid import UUID

from historian.domain.errors import RangeLimitError, ValidationError
from historian.domain.market import FeedType, MarketType
from historian.domain.statistics import DurationCode

type JsonScalar = None | bool | int | str
type JsonValue = JsonScalar | list[JsonValue] | dict[str, JsonValue]
type PublicDataType = FeedType | Literal["market_statistics"]
type CursorField = Literal["time", "int", "str", "uuid"]


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValidationError()
    offset = value.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise ValidationError()
    return value.astimezone(UTC)


def _identity(exchange: str, symbol: str) -> tuple[str, str]:
    if not isinstance(exchange, str) or not isinstance(symbol, str):
        raise ValidationError()
    normalized_exchange = exchange.strip().lower()
    if not normalized_exchange:
        raise ValidationError()
    return normalized_exchange, _normalize_symbol(symbol)


def _normalize_symbol(symbol: object) -> str:
    if not isinstance(symbol, str):
        raise ValidationError()
    normalized = symbol.strip().upper()
    if not normalized or "," in normalized:
        raise ValidationError()
    return normalized


class QueryCoverageState(StrEnum):
    COMPLETE = "complete"
    PARTIAL = "partial"
    UNAVAILABLE = "unavailable"
    UNKNOWN = "unknown"


class GapStatus(StrEnum):
    DETECTED = "detected"
    QUEUED = "queued"
    REPAIRING = "repairing"
    RESOLVED = "resolved"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class MarketKey:
    exchange: str
    market_type: MarketType
    symbol: str

    def __post_init__(self) -> None:
        exchange, symbol = _identity(self.exchange, self.symbol)
        object.__setattr__(self, "exchange", exchange)
        object.__setattr__(self, "symbol", symbol)
        if not isinstance(self.market_type, MarketType):
            raise ValidationError()


@dataclass(frozen=True, slots=True)
class TimeRange:
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        start, end = _utc(self.start), _utc(self.end)
        if start >= end:
            raise ValidationError()
        object.__setattr__(self, "start", start)
        object.__setattr__(self, "end", end)


@dataclass(frozen=True, slots=True)
class PageSpec:
    limit: int = 500
    cursor: str | None = None

    def __post_init__(self) -> None:
        if type(self.limit) is not int or not 1 <= self.limit <= 5000:
            raise RangeLimitError()
        if self.cursor is not None and (not isinstance(self.cursor, str) or not self.cursor):
            raise ValidationError()


@dataclass(frozen=True, slots=True)
class CursorState:
    version: Literal[1]
    query_fingerprint: str
    snapshot_cutoff: datetime
    effective_start: datetime | None
    retention_boundary: datetime | None
    last: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class QueryGap:
    gap_id: UUID | None
    feed_type: PublicDataType
    start: datetime
    end: datetime
    first_sequence: int | None
    last_sequence: int | None
    status: GapStatus | Literal["synthetic"]
    reason: str


@dataclass(frozen=True, slots=True)
class CoverageSummary:
    state: QueryCoverageState
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class QueryMeta:
    as_of: datetime
    snapshot_cutoff: datetime
    snapshot_consistency: Literal["bounded_event_time"]
    instrument: MarketKey | None
    next_cursor: str | None
    partial: bool
    coverage: CoverageSummary
    gaps: tuple[QueryGap, ...]
    gaps_truncated: bool
    source_semantics: Mapping[str, JsonValue]
    raw_retained_from: datetime | None
    statistics_retained_from: datetime | None


T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class QueryPage(Generic[T]):  # noqa: UP046 - locked public generic signature
    data: tuple[T, ...]
    meta: QueryMeta


@dataclass(frozen=True, slots=True)
class InstrumentListQuery:
    exchange: str | None = None
    market_type: MarketType | None = None
    symbols: tuple[str, ...] = ()
    status: str | None = None
    page: PageSpec = PageSpec()

    def __post_init__(self) -> None:
        if self.exchange is not None:
            exchange = self.exchange.strip().lower()
            if not exchange:
                raise ValidationError()
            object.__setattr__(self, "exchange", exchange)
        symbols = tuple(sorted({_normalize_symbol(symbol) for symbol in self.symbols}))
        object.__setattr__(self, "symbols", symbols)


@dataclass(frozen=True, slots=True)
class LatestPricesQuery:
    exchange: str
    market_type: MarketType
    symbols: tuple[str, ...]

    def __post_init__(self) -> None:
        exchange, _ = _identity(self.exchange, "placeholder")
        object.__setattr__(self, "exchange", exchange)
        if not isinstance(self.market_type, MarketType):
            raise ValidationError()
        symbols = tuple(_normalize_symbol(symbol) for symbol in self.symbols)
        if not symbols:
            raise ValidationError()
        if len(symbols) > 100:
            raise RangeLimitError()
        if len(set(symbols)) != len(symbols):
            raise ValidationError()
        object.__setattr__(self, "symbols", symbols)


@dataclass(frozen=True, slots=True)
class SeriesQuery:
    key: MarketKey
    time_range: TimeRange
    page: PageSpec

    def __post_init__(self) -> None:
        if (
            not isinstance(self.key, MarketKey)
            or not isinstance(self.time_range, TimeRange)
            or not isinstance(self.page, PageSpec)
        ):
            raise ValidationError()


@dataclass(frozen=True, slots=True)
class CandleQuery(SeriesQuery):
    interval_seconds: int = 60
    include_open: bool = False

    def __post_init__(self) -> None:
        super(CandleQuery, self).__post_init__()
        if (
            type(self.interval_seconds) is not int
            or self.interval_seconds <= 0
            or type(self.include_open) is not bool
        ):
            raise ValidationError()


@dataclass(frozen=True, slots=True)
class OpenInterestQuery(SeriesQuery):
    resolution_seconds: int

    def __post_init__(self) -> None:
        super(OpenInterestQuery, self).__post_init__()
        if type(self.resolution_seconds) is not int or self.resolution_seconds <= 0:
            raise ValidationError()


@dataclass(frozen=True, slots=True)
class StatisticsQuery(SeriesQuery):
    duration_code: DurationCode
    feature_schema_version: int = 1

    def __post_init__(self) -> None:
        super(StatisticsQuery, self).__post_init__()
        if (
            not isinstance(self.duration_code, DurationCode)
            or type(self.feature_schema_version) is not int
            or self.feature_schema_version <= 0
        ):
            raise ValidationError()


@dataclass(frozen=True, slots=True)
class FreshnessQuery:
    key: MarketKey


@dataclass(frozen=True, slots=True)
class GapsQuery(SeriesQuery):
    feed_types: tuple[FeedType, ...] = ()
    statuses: tuple[GapStatus, ...] = ()

    def __post_init__(self) -> None:
        super(GapsQuery, self).__post_init__()
        if any(not isinstance(feed, FeedType) for feed in self.feed_types) or any(
            not isinstance(status, GapStatus) for status in self.statuses
        ):
            raise ValidationError()
        object.__setattr__(self, "feed_types", tuple(sorted(set(self.feed_types))))
        object.__setattr__(self, "statuses", tuple(sorted(set(self.statuses))))


@dataclass(frozen=True, slots=True)
class InstrumentRecord:
    exchange: str
    market_type: MarketType
    symbol: str
    exchange_symbol: str
    base_asset: str
    quote_asset: str
    margin_asset: str | None
    contract_type: str | None
    contract_size: Decimal | None
    status: str
    price_precision: int | None
    quantity_precision: int | None
    tick_size: Decimal | None
    step_size: Decimal | None
    min_qty: Decimal | None
    max_qty: Decimal | None
    min_notional: Decimal | None
    funding_interval_minutes: int | None
    onboard_time: datetime | None
    delivery_time: datetime | None
    metadata_observed_at: datetime | None


@dataclass(frozen=True, slots=True)
class LatestPriceRecord:
    exchange: str
    market_type: MarketType
    symbol: str
    price: Decimal
    price_time: datetime
    source: Literal["agg_trade"]
    age_seconds: int


@dataclass(frozen=True, slots=True)
class TradeRecord:
    event_time: datetime
    native_aggregate_id: int
    first_native_trade_id: int | None
    last_native_trade_id: int | None
    price: Decimal
    quantity: Decimal
    quote_quantity: Decimal
    buyer_is_maker: bool
    source: str
    received_time: datetime


@dataclass(frozen=True, slots=True)
class CandleRecord:
    interval_seconds: int
    open_time: datetime
    close_time: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    base_volume: Decimal
    quote_volume: Decimal | None
    trade_count: int | None
    taker_buy_base_volume: Decimal | None
    taker_buy_quote_volume: Decimal | None
    is_closed: bool
    source: str
    received_time: datetime


@dataclass(frozen=True, slots=True)
class FundingRecord:
    funding_time: datetime
    funding_rate: Decimal
    mark_price: Decimal | None
    index_price: Decimal | None
    funding_interval_minutes: int | None
    source: str
    received_time: datetime


@dataclass(frozen=True, slots=True)
class OpenInterestRecord:
    resolution_seconds: int
    sample_time: datetime
    open_interest: Decimal
    open_interest_value: Decimal | None
    source: str
    received_time: datetime


@dataclass(frozen=True, slots=True)
class StatisticsRecord:
    duration_code: DurationCode
    start_time: datetime
    end_time: datetime
    feature_schema_version: int
    source_cutoff: datetime
    computed_at: datetime
    is_final: bool
    features: Mapping[str, JsonValue]
    coverage: Mapping[str, JsonValue]


@dataclass(frozen=True, slots=True)
class FreshnessRecord:
    feed_type: FeedType
    required_for_ready: bool
    phase: str
    source_watermark: datetime | None
    committed_watermark: datetime | None
    lag_seconds: int | None
    stale: bool
    catchup_complete: bool
    reason_codes: tuple[str, ...]
