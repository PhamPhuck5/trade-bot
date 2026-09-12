"""Canonical market records shared by exchange adapters and repositories."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum


class MarketType(StrEnum):
    SPOT = "spot"
    USD_M_PERPETUAL = "usd_m_perpetual"


class FeedType(StrEnum):
    AGG_TRADE = "agg_trade"
    CANDLE = "candle"
    FUNDING = "funding"
    OPEN_INTEREST = "open_interest"


@dataclass(frozen=True, slots=True)
class InstrumentSnapshot:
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
    metadata: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class AggTrade:
    instrument_id: int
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
class Candle:
    instrument_id: int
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
    source_priority: int
    received_time: datetime


@dataclass(frozen=True, slots=True)
class FundingSettlement:
    instrument_id: int
    funding_time: datetime
    funding_rate: Decimal
    mark_price: Decimal | None
    index_price: Decimal | None
    funding_interval_minutes: int | None
    source: str
    received_time: datetime


@dataclass(frozen=True, slots=True)
class OpenInterestSample:
    instrument_id: int
    resolution_seconds: int
    sample_time: datetime
    open_interest: Decimal
    open_interest_value: Decimal | None
    source: str
    source_priority: int
    received_time: datetime


MarketRecord = AggTrade | Candle | FundingSettlement | OpenInterestSample
