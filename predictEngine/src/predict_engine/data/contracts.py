from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    JsonValue,
    PlainSerializer,
    model_validator,
)


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp_must_be_timezone_aware")
    return value.astimezone(UTC)


UtcDateTime = Annotated[datetime, AfterValidator(_utc)]


def _market_decimal(value: object) -> Decimal:
    if isinstance(value, float):
        raise ValueError("binary_float_not_allowed")
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (str, int)):
        try:
            return Decimal(str(value))
        except InvalidOperation:
            raise ValueError("market_decimal_invalid") from None
    raise ValueError("market_decimal_invalid")


MarketDecimal = Annotated[Decimal, BeforeValidator(_market_decimal)]

type FrozenJsonValue = (
    str
    | int
    | float
    | bool
    | None
    | tuple[FrozenJsonValue, ...]
    | Mapping[str, FrozenJsonValue]
)


def _freeze_json(value: JsonValue) -> FrozenJsonValue:
    if isinstance(value, dict):
        return MappingProxyType({key: _freeze_json(item) for key, item in value.items()})
    if isinstance(value, list):
        return tuple(_freeze_json(item) for item in value)
    return value


def _freeze_json_object(
    value: Mapping[str, JsonValue],
) -> Mapping[str, FrozenJsonValue]:
    return MappingProxyType({key: _freeze_json(item) for key, item in value.items()})


def _thaw_json(value: FrozenJsonValue) -> JsonValue:
    if isinstance(value, Mapping):
        return {key: _thaw_json(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw_json(item) for item in value]
    return value


def _thaw_json_object(
    value: Mapping[str, FrozenJsonValue],
) -> dict[str, JsonValue]:
    return {key: _thaw_json(item) for key, item in value.items()}


FrozenJsonObject = Annotated[
    Mapping[str, JsonValue],
    AfterValidator(_freeze_json_object),
    PlainSerializer(_thaw_json_object, return_type=dict[str, JsonValue]),
]


class FrozenModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class InputSource(StrEnum):
    ARCHIVE_FILE = "archive_file"
    HISTORIAN_SERVICE = "historian_service"
    HISTORIAN_EXPORT = "historian_export"


class MarketType(StrEnum):
    SPOT = "spot"
    USD_M_PERPETUAL = "usd_m_perpetual"


class DataKind(StrEnum):
    AGG_TRADE = "agg_trade"
    CANDLE = "candle"
    FUNDING = "funding"
    OPEN_INTEREST = "open_interest"
    MARKET_STATISTICS = "market_statistics"


class CoverageState(StrEnum):
    COMPLETE = "complete"
    PARTIAL = "partial"
    MISSING = "missing"
    SPARSE = "sparse"
    UNAVAILABLE = "unavailable"
    PROVISIONAL = "provisional"
    VERIFIED = "verified"


class InstrumentKey(FrozenModel):
    exchange: str = Field(min_length=1)
    market_type: MarketType
    symbol: str = Field(min_length=1)


class DataGap(FrozenModel):
    start: UtcDateTime
    end: UtcDateTime
    reason: str = Field(min_length=1)
    gap_id: str | None = None
    known_at: UtcDateTime | None = None

    @model_validator(mode="after")
    def start_precedes_end(self) -> DataGap:
        if self.start >= self.end:
            raise ValueError("gap_start_must_precede_end")
        return self


class AggTradeRecord(FrozenModel):
    kind: Literal[DataKind.AGG_TRADE] = DataKind.AGG_TRADE
    event_time: UtcDateTime
    native_aggregate_id: int = Field(ge=0)
    first_native_trade_id: int | None = Field(default=None, ge=0)
    last_native_trade_id: int | None = Field(default=None, ge=0)
    price: MarketDecimal = Field(gt=0)
    quantity: MarketDecimal = Field(gt=0)
    quote_quantity: MarketDecimal = Field(ge=0)
    buyer_is_maker: bool
    native_source: str = Field(min_length=1)
    received_time: UtcDateTime | None

    @model_validator(mode="after")
    def trade_id_range_is_ordered(self) -> AggTradeRecord:
        if (
            self.first_native_trade_id is not None
            and self.last_native_trade_id is not None
            and self.first_native_trade_id > self.last_native_trade_id
        ):
            raise ValueError("first_trade_id_must_not_exceed_last")
        return self


class CandleRecord(FrozenModel):
    kind: Literal[DataKind.CANDLE] = DataKind.CANDLE
    interval_seconds: int = Field(gt=0)
    open_time: UtcDateTime
    close_time: UtcDateTime
    open: MarketDecimal = Field(gt=0)
    high: MarketDecimal = Field(gt=0)
    low: MarketDecimal = Field(gt=0)
    close: MarketDecimal = Field(gt=0)
    base_volume: MarketDecimal = Field(ge=0)
    quote_volume: MarketDecimal | None = Field(default=None, ge=0)
    trade_count: int | None = Field(default=None, ge=0)
    taker_buy_base_volume: MarketDecimal | None = Field(default=None, ge=0)
    taker_buy_quote_volume: MarketDecimal | None = Field(default=None, ge=0)
    is_closed: bool
    native_source: str = Field(min_length=1)
    received_time: UtcDateTime

    @model_validator(mode="after")
    def values_are_consistent(self) -> CandleRecord:
        if self.open_time >= self.close_time:
            raise ValueError("candle_open_must_precede_close")
        if self.high < max(self.open, self.close, self.low):
            raise ValueError("candle_high_below_price_envelope")
        if self.low > min(self.open, self.close, self.high):
            raise ValueError("candle_low_above_price_envelope")
        if (
            self.taker_buy_base_volume is not None
            and self.taker_buy_base_volume > self.base_volume
        ):
            raise ValueError("taker_buy_base_exceeds_volume")
        if (
            self.taker_buy_quote_volume is not None
            and self.quote_volume is not None
            and self.taker_buy_quote_volume > self.quote_volume
        ):
            raise ValueError("taker_buy_quote_exceeds_volume")
        return self


class FundingRecord(FrozenModel):
    kind: Literal[DataKind.FUNDING] = DataKind.FUNDING
    funding_time: UtcDateTime
    funding_rate: MarketDecimal
    mark_price: MarketDecimal | None = Field(default=None, gt=0)
    index_price: MarketDecimal | None = Field(default=None, gt=0)
    funding_interval_minutes: int | None = Field(default=None, gt=0)
    native_source: str = Field(min_length=1)
    received_time: UtcDateTime


class OpenInterestRecord(FrozenModel):
    kind: Literal[DataKind.OPEN_INTEREST] = DataKind.OPEN_INTEREST
    resolution_seconds: int = Field(gt=0)
    sample_time: UtcDateTime
    open_interest: MarketDecimal = Field(ge=0)
    open_interest_value: MarketDecimal | None = Field(default=None, ge=0)
    native_source: str = Field(min_length=1)
    received_time: UtcDateTime


class MarketStatisticsRecord(FrozenModel):
    kind: Literal[DataKind.MARKET_STATISTICS] = DataKind.MARKET_STATISTICS
    duration_code: Literal["PT1M", "PT1H", "P1D", "P1W", "P1M", "P1Y"]
    start_time: UtcDateTime
    end_time: UtcDateTime
    feature_schema_version: int = Field(gt=0)
    source_cutoff: UtcDateTime
    computed_at: UtcDateTime
    is_final: bool
    features: FrozenJsonObject
    native_coverage: FrozenJsonObject

    @model_validator(mode="after")
    def timeline_is_consistent(self) -> MarketStatisticsRecord:
        if self.start_time >= self.end_time:
            raise ValueError("statistics_start_must_precede_end")
        if self.source_cutoff > self.computed_at:
            raise ValueError("source_cutoff_must_not_exceed_computed_at")
        return self


MarketRecord = Annotated[
    AggTradeRecord | CandleRecord | FundingRecord | OpenInterestRecord | MarketStatisticsRecord,
    Field(discriminator="kind"),
]


class MarketDataBatch(FrozenModel):
    input_source: InputSource
    data_type: DataKind
    instrument: InstrumentKey
    records: tuple[MarketRecord, ...]
    coverage: CoverageState
    gaps: tuple[DataGap, ...] = ()
    source_cutoff: UtcDateTime | None = None
    next_cursor: str | None = None

    @model_validator(mode="after")
    def records_match_data_type(self) -> MarketDataBatch:
        if any(record.kind != self.data_type for record in self.records):
            raise ValueError("record_kind_does_not_match_data_type")
        return self
