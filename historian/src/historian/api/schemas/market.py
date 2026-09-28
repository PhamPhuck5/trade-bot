"""Strict query-parameter models for public market-data routes."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from historian.domain.market import FeedType, MarketType
from historian.domain.query import (
    CandleQuery,
    FreshnessQuery,
    GapsQuery,
    GapStatus,
    InstrumentListQuery,
    LatestPricesQuery,
    MarketKey,
    OpenInterestQuery,
    PageSpec,
    SeriesQuery,
    StatisticsQuery,
    TimeRange,
)
from historian.domain.statistics import DurationCode

PositiveSeconds = Annotated[int, Field(gt=0)]
PageLimit = Annotated[int, Field(ge=1, le=5000)]
LatestSymbols = Annotated[tuple[str, ...], Field(min_length=1, max_length=100)]


class QueryParams(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    @field_validator("exchange", check_fields=False)
    @classmethod
    def normalize_exchange(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = value.strip().lower()
        if not normalized:
            raise ValueError("exchange_must_not_be_empty")
        return normalized

    @field_validator("symbol", check_fields=False)
    @classmethod
    def normalize_symbols(cls, value: str | tuple[str, ...]) -> str | tuple[str, ...]:
        if isinstance(value, str):
            normalized = value.strip().upper()
            if not normalized or "," in normalized:
                raise ValueError("symbol_must_not_be_empty")
            return normalized
        normalized_values = tuple(symbol.strip().upper() for symbol in value)
        if any(not symbol or "," in symbol for symbol in normalized_values):
            raise ValueError("symbol_must_not_be_empty")
        return normalized_values

    @field_validator("start", "end", check_fields=False)
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        if value.utcoffset() is None or value.utcoffset() != timedelta(0):
            raise ValueError("timestamp_must_be_utc")
        return value


class InstrumentParams(QueryParams):
    exchange: str | None = None
    market_type: MarketType | None = None
    symbol: tuple[str, ...] = ()
    status: str | None = None
    limit: PageLimit | None = None
    cursor: Annotated[str | None, Field(min_length=1)] = None

    def to_command(self, default_limit: int = 500) -> InstrumentListQuery:
        return InstrumentListQuery(
            exchange=self.exchange,
            market_type=self.market_type,
            symbols=self.symbol,
            status=self.status,
            page=PageSpec(self.limit if self.limit is not None else default_limit, self.cursor),
        )


class LatestPriceParams(QueryParams):
    exchange: str
    market_type: MarketType
    symbol: LatestSymbols

    def to_command(self) -> LatestPricesQuery:
        return LatestPricesQuery(self.exchange, self.market_type, self.symbol)


class SeriesParams(QueryParams):
    exchange: str
    market_type: MarketType
    symbol: str
    start: datetime
    end: datetime
    limit: PageLimit | None = None
    cursor: Annotated[str | None, Field(min_length=1)] = None

    @model_validator(mode="after")
    def validate_range(self) -> SeriesParams:
        TimeRange(self.start, self.end)
        return self

    def _key(self) -> MarketKey:
        return MarketKey(self.exchange, self.market_type, self.symbol)

    def _range(self) -> TimeRange:
        return TimeRange(self.start, self.end)

    def _page(self, default_limit: int = 500) -> PageSpec:
        return PageSpec(self.limit if self.limit is not None else default_limit, self.cursor)

    def to_command(self, default_limit: int = 500) -> SeriesQuery:
        return SeriesQuery(self._key(), self._range(), self._page(default_limit))


class CandleParams(SeriesParams):
    interval_seconds: PositiveSeconds = 60
    include_open: bool = False

    def to_command(self, default_limit: int = 500) -> CandleQuery:
        return CandleQuery(
            self._key(),
            self._range(),
            self._page(default_limit),
            interval_seconds=self.interval_seconds,
            include_open=self.include_open,
        )


class OpenInterestParams(SeriesParams):
    resolution_seconds: PositiveSeconds

    def to_command(self, default_limit: int = 500) -> OpenInterestQuery:
        return OpenInterestQuery(
            self._key(),
            self._range(),
            self._page(default_limit),
            resolution_seconds=self.resolution_seconds,
        )


class StatisticsParams(SeriesParams):
    duration_code: DurationCode
    feature_schema_version: PositiveSeconds = 1

    def to_command(self, default_limit: int = 500) -> StatisticsQuery:
        return StatisticsQuery(
            self._key(),
            self._range(),
            self._page(default_limit),
            duration_code=self.duration_code,
            feature_schema_version=self.feature_schema_version,
        )


class FreshnessParams(QueryParams):
    exchange: str
    market_type: MarketType
    symbol: str

    def to_command(self) -> FreshnessQuery:
        return FreshnessQuery(MarketKey(self.exchange, self.market_type, self.symbol))


class GapsParams(SeriesParams):
    feed_type: tuple[FeedType, ...] = ()
    status: tuple[GapStatus, ...] = ()

    def to_command(self, default_limit: int = 500) -> GapsQuery:
        return GapsQuery(
            self._key(),
            self._range(),
            self._page(default_limit),
            feed_types=self.feed_type,
            statuses=self.status,
        )
