"""Canonical public response models shared by REST and MCP."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum
from typing import Generic, Literal, TypeVar
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, field_serializer, field_validator

from historian.domain.errors import DataInvariantError, HistorianError, ResponseTooLargeError
from historian.domain.market import FeedType, MarketType
from historian.domain.query import (
    GapStatus,
    JsonValue,
    PublicDataType,
    QueryCoverageState,
    QueryPage,
)
from historian.domain.statistics import DurationCode


class PublicModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    @field_serializer("*", when_used="json", check_fields=False)
    def serialize_public_field(self, value: object) -> object:
        if isinstance(value, datetime):
            return _format_datetime(value)
        return value


class PublicError(PublicModel):
    code: str
    message: str
    retryable: bool
    details: dict[str, JsonValue]


class PublicErrorEnvelope(PublicModel):
    error: PublicError


class PublicMarketKey(PublicModel):
    exchange: str
    market_type: MarketType
    symbol: str


class PublicCoverageSummary(PublicModel):
    state: QueryCoverageState
    reason_codes: tuple[str, ...]

    @field_validator("reason_codes")
    @classmethod
    def sort_reason_codes(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(sorted(set(value)))


class PublicInstrumentRecord(PublicModel):
    exchange: str
    market_type: MarketType
    symbol: str
    exchange_symbol: str
    base_asset: str
    quote_asset: str
    margin_asset: str | None
    contract_type: str | None
    contract_size: str | None
    status: str
    price_precision: int | None
    quantity_precision: int | None
    tick_size: str | None
    step_size: str | None
    min_qty: str | None
    max_qty: str | None
    min_notional: str | None
    funding_interval_minutes: int | None
    onboard_time: datetime | None
    delivery_time: datetime | None
    metadata_observed_at: datetime | None


class PublicLatestPriceRecord(PublicModel):
    exchange: str
    market_type: MarketType
    symbol: str
    price: str
    price_time: datetime
    source: Literal["agg_trade"]
    age_seconds: int


class PublicTradeRecord(PublicModel):
    event_time: datetime
    native_aggregate_id: int
    first_native_trade_id: int | None
    last_native_trade_id: int | None
    price: str
    quantity: str
    quote_quantity: str
    buyer_is_maker: bool
    source: str
    received_time: datetime


class PublicCandleRecord(PublicModel):
    interval_seconds: int
    open_time: datetime
    close_time: datetime
    open: str
    high: str
    low: str
    close: str
    base_volume: str
    quote_volume: str | None
    trade_count: int | None
    taker_buy_base_volume: str | None
    taker_buy_quote_volume: str | None
    is_closed: bool
    source: str
    received_time: datetime


class PublicFundingRecord(PublicModel):
    funding_time: datetime
    funding_rate: str
    mark_price: str | None
    index_price: str | None
    funding_interval_minutes: int | None
    source: str
    received_time: datetime


class PublicOpenInterestRecord(PublicModel):
    resolution_seconds: int
    sample_time: datetime
    open_interest: str
    open_interest_value: str | None
    source: str
    received_time: datetime


class PublicStatisticsRecord(PublicModel):
    duration_code: DurationCode
    start_time: datetime
    end_time: datetime
    feature_schema_version: int
    source_cutoff: datetime
    computed_at: datetime
    is_final: bool
    features: dict[str, JsonValue]
    coverage: dict[str, JsonValue]


class PublicFreshnessRecord(PublicModel):
    feed_type: FeedType
    required_for_ready: bool
    phase: str
    source_watermark: datetime | None
    committed_watermark: datetime | None
    lag_seconds: int | None
    stale: bool
    catchup_complete: bool
    reason_codes: tuple[str, ...]

    @field_validator("reason_codes")
    @classmethod
    def sort_reason_codes(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(sorted(set(value)))


class PublicGapRecord(PublicModel):
    gap_id: UUID | None
    feed_type: PublicDataType
    start: datetime
    end: datetime
    first_sequence: int | None
    last_sequence: int | None
    status: GapStatus | Literal["synthetic"]
    reason: str


class PublicQueryMeta(PublicModel):
    as_of: datetime
    snapshot_cutoff: datetime
    snapshot_consistency: Literal["bounded_event_time"]
    instrument: PublicMarketKey | None
    next_cursor: str | None
    partial: bool
    coverage: PublicCoverageSummary
    gaps: tuple[PublicGapRecord, ...]
    gaps_truncated: bool
    source_semantics: dict[str, JsonValue]
    raw_retained_from: datetime | None
    statistics_retained_from: datetime | None


R = TypeVar("R", bound=PublicModel)
T = TypeVar("T")


class PublicPage(PublicModel, Generic[R]):  # noqa: UP046 - locked public generic signature
    data: tuple[R, ...]
    meta: PublicQueryMeta


def serialize_page(  # noqa: UP047 - locked public generic signature
    page: QueryPage[T], record_type: type[R]
) -> PublicPage[R]:
    data = tuple(record_type.model_validate(_dataclass_payload(record)) for record in page.data)
    meta = PublicQueryMeta.model_validate(_dataclass_payload(page.meta))
    return PublicPage[R](data=data, meta=meta)


def serialize_error(error: HistorianError) -> PublicErrorEnvelope:
    details: dict[str, JsonValue] = {
        key: value
        for key, value in sorted(error.details.items())
        if key in error.allowed_details and (value is None or type(value) in (bool, int, str))
    }
    return PublicErrorEnvelope(
        error=PublicError(
            code=error.code,
            message=error.public_message,
            retryable=error.retryable,
            details=details,
        )
    )


def serialize_unexpected_error(error: BaseException, logger: logging.Logger) -> PublicErrorEnvelope:
    """Log an opaque incident reference without logging native exception text."""

    correlation_id = uuid4().hex
    logger.error(
        "unexpected_historian_error correlation_id=%s exception_type=%s",
        correlation_id,
        type(error).__name__,
    )
    return serialize_error(DataInvariantError({"correlation_id": correlation_id}))


def enforce_response_size(model: BaseModel, max_bytes: int = 8_388_608) -> None:
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("max_response_bytes_must_be_positive")
    if len(model.model_dump_json().encode("utf-8")) > max_bytes:
        raise ResponseTooLargeError({"max_response_bytes": max_bytes}) from None


def _dataclass_payload(value: object) -> dict[str, object]:
    if not is_dataclass(value) or isinstance(value, type):
        raise TypeError("public_serialization_requires_dataclass")
    return {field.name: _normalize_value(getattr(value, field.name)) for field in fields(value)}


def _normalize_value(value: object) -> object:
    if value is None or type(value) in (bool, int, str):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise _serialization_invariant()
        return format(value, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise _serialization_invariant()
        return value.astimezone(UTC)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, UUID):
        return str(value)
    if is_dataclass(value) and not isinstance(value, type):
        return _dataclass_payload(value)
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise _serialization_invariant()
        return {key: _normalize_value(value[key]) for key in sorted(value) if isinstance(key, str)}
    if isinstance(value, (list, tuple)):
        return tuple(_normalize_value(item) for item in value)
    raise _serialization_invariant()


def _format_datetime(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise _serialization_invariant()
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _serialization_invariant() -> HistorianError:
    return DataInvariantError()
