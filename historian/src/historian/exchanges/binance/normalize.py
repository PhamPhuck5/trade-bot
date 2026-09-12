"""Convert typed Binance payloads to canonical market records."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from types import MappingProxyType
from typing import Literal

from historian.domain.market import (
    AggTrade,
    Candle,
    FundingSettlement,
    InstrumentSnapshot,
    MarketType,
    OpenInterestSample,
)
from historian.exchanges.binance.models import (
    BinanceAggTradePayload,
    BinanceExchangeInfoPayload,
    BinanceFilterPayload,
    BinanceFundingPayload,
    BinanceKlinePayload,
    BinanceOpenInterestPayload,
    BinanceSymbolPayload,
)
from historian.exchanges.errors import SourceContractError

TimestampUnit = Literal["milliseconds", "microseconds"]
MAX_NATIVE_ID = 2**63 - 1
CANDLE_SOURCE_PRIORITY = {
    "derived_trade": 5,
    "exchange_ws": 10,
    "exchange_rest": 20,
    "exchange_archive": 20,
}
OPEN_INTEREST_SOURCE_PRIORITY = {"current_poll": 10, "historical_rest": 20}
FUNDING_SOURCE_PRIORITY = MappingProxyType({"funding_rate_rest": 20})
AGG_TRADE_SOURCES = frozenset({"websocket", "rest_repair"})


def utc_from_epoch(value: int, unit: TimestampUnit) -> datetime:
    """Convert an explicitly-unit-tagged nonnegative Unix timestamp to UTC."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise SourceContractError("source_contract_error")
    if unit == "milliseconds":
        microseconds = value * 1_000
    elif unit == "microseconds":
        microseconds = value
    else:
        raise SourceContractError("source_contract_error")
    try:
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=microseconds)
    except OverflowError:
        raise SourceContractError("source_contract_error") from None


def optional_int(value: int | str | None) -> int | None:
    """Parse an optional native sequence constrained to PostgreSQL BIGINT."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise SourceContractError("source_contract_error")
    try:
        parsed = int(value)
    except ValueError:
        raise SourceContractError("source_contract_error") from None
    if parsed < 0 or parsed > MAX_NATIVE_ID:
        raise SourceContractError("source_contract_error")
    return parsed


def require_utc(value: datetime) -> datetime:
    """Require an aware, zero-offset datetime and return canonical UTC."""
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise SourceContractError("source_contract_error")
    if value.utcoffset() != timedelta(0):
        raise SourceContractError("source_contract_error")
    return value.astimezone(UTC)


def funding_source_priority(source: str) -> int:
    """Validate the authoritative Binance funding source and return its priority."""
    try:
        return FUNDING_SOURCE_PRIORITY[source]
    except (KeyError, TypeError):
        raise SourceContractError("source_contract_error") from None


def normalize_instruments(
    payload: BinanceExchangeInfoPayload,
    *,
    market_type: MarketType,
    exchange: str = "binance",
    timestamp_unit: TimestampUnit = "milliseconds",
) -> tuple[InstrumentSnapshot, ...]:
    """Convert exchangeInfo symbols into canonical instrument snapshots."""
    if not isinstance(payload, BinanceExchangeInfoPayload) or not exchange.strip():
        raise SourceContractError("source_contract_error")
    return tuple(
        _normalize_instrument(
            symbol,
            market_type=market_type,
            exchange=exchange,
            timestamp_unit=timestamp_unit,
        )
        for symbol in payload.symbols
    )


def normalize_agg_trade(
    payload: BinanceAggTradePayload,
    instrument_id: int,
    source: str,
    received_time: datetime,
    *,
    timestamp_unit: TimestampUnit = "milliseconds",
) -> AggTrade:
    if not isinstance(payload, BinanceAggTradePayload):
        raise SourceContractError("source_contract_error")
    _require_instrument_id(instrument_id)
    if source not in AGG_TRADE_SOURCES:
        raise SourceContractError("source_contract_error")
    price = _decimal(payload.price, positive=True)
    quantity = _decimal(payload.quantity, positive=True)
    aggregate_id = optional_int(payload.aggregate_id)
    first_trade_id = optional_int(payload.first_trade_id)
    last_trade_id = optional_int(payload.last_trade_id)
    if aggregate_id is None or (
        first_trade_id is not None and last_trade_id is not None and first_trade_id > last_trade_id
    ):
        raise SourceContractError("source_contract_error")
    return AggTrade(
        instrument_id=instrument_id,
        event_time=utc_from_epoch(payload.event_time, unit=timestamp_unit),
        native_aggregate_id=aggregate_id,
        first_native_trade_id=first_trade_id,
        last_native_trade_id=last_trade_id,
        price=price,
        quantity=quantity,
        quote_quantity=price * quantity,
        buyer_is_maker=payload.buyer_is_maker,
        source=source,
        received_time=require_utc(received_time),
    )


def normalize_candle(
    payload: BinanceKlinePayload,
    instrument_id: int,
    interval_seconds: int,
    source: str,
    received_time: datetime,
    *,
    timestamp_unit: TimestampUnit = "milliseconds",
) -> Candle:
    if not isinstance(payload, BinanceKlinePayload):
        raise SourceContractError("source_contract_error")
    _require_instrument_id(instrument_id)
    if isinstance(interval_seconds, bool) or interval_seconds <= 0:
        raise SourceContractError("source_contract_error")
    source_priority = CANDLE_SOURCE_PRIORITY.get(source)
    if source_priority is None:
        raise SourceContractError("source_contract_error")
    open_time = utc_from_epoch(payload.open_time, unit=timestamp_unit)
    close_time = utc_from_epoch(payload.close_time, unit=timestamp_unit)
    open_price = _decimal(payload.open, positive=True)
    high = _decimal(payload.high, positive=True)
    low = _decimal(payload.low, positive=True)
    close = _decimal(payload.close, positive=True)
    base_volume = _decimal(payload.base_volume, nonnegative=True)
    quote_volume = _optional_decimal(payload.quote_volume, nonnegative=True)
    taker_buy_base = _optional_decimal(payload.taker_buy_base_volume, nonnegative=True)
    taker_buy_quote = _optional_decimal(payload.taker_buy_quote_volume, nonnegative=True)
    trade_count = optional_int(payload.trade_count)
    if (
        open_time >= close_time
        or high < max(open_price, close, low)
        or low > min(open_price, close, high)
    ):
        raise SourceContractError("source_contract_error")
    return Candle(
        instrument_id=instrument_id,
        interval_seconds=interval_seconds,
        open_time=open_time,
        close_time=close_time,
        open=open_price,
        high=high,
        low=low,
        close=close,
        base_volume=base_volume,
        quote_volume=quote_volume,
        trade_count=trade_count,
        taker_buy_base_volume=taker_buy_base,
        taker_buy_quote_volume=taker_buy_quote,
        is_closed=payload.is_closed,
        source=source,
        source_priority=source_priority,
        received_time=require_utc(received_time),
    )


def normalize_funding(
    payload: BinanceFundingPayload,
    instrument_id: int,
    source: str,
    received_time: datetime,
    *,
    timestamp_unit: TimestampUnit = "milliseconds",
) -> FundingSettlement:
    if not isinstance(payload, BinanceFundingPayload):
        raise SourceContractError("source_contract_error")
    _require_instrument_id(instrument_id)
    funding_source_priority(source)
    interval = payload.funding_interval_minutes
    if interval is not None and (isinstance(interval, bool) or interval <= 0):
        raise SourceContractError("source_contract_error")
    return FundingSettlement(
        instrument_id=instrument_id,
        funding_time=utc_from_epoch(payload.funding_time, unit=timestamp_unit),
        funding_rate=_decimal(payload.funding_rate),
        mark_price=_optional_decimal(payload.mark_price, positive=True),
        index_price=_optional_decimal(payload.index_price, positive=True),
        funding_interval_minutes=interval,
        source=source,
        received_time=require_utc(received_time),
    )


def normalize_open_interest(
    payload: BinanceOpenInterestPayload,
    instrument_id: int,
    resolution_seconds: int,
    source: str,
    received_time: datetime,
    *,
    timestamp_unit: TimestampUnit = "milliseconds",
) -> OpenInterestSample:
    if not isinstance(payload, BinanceOpenInterestPayload):
        raise SourceContractError("source_contract_error")
    _require_instrument_id(instrument_id)
    if isinstance(resolution_seconds, bool) or resolution_seconds <= 0:
        raise SourceContractError("source_contract_error")
    source_priority = OPEN_INTEREST_SOURCE_PRIORITY.get(source)
    if source_priority is None:
        raise SourceContractError("source_contract_error")
    return OpenInterestSample(
        instrument_id=instrument_id,
        resolution_seconds=resolution_seconds,
        sample_time=utc_from_epoch(payload.sample_time, unit=timestamp_unit),
        open_interest=_decimal(payload.open_interest, nonnegative=True),
        open_interest_value=_optional_decimal(payload.open_interest_value, nonnegative=True),
        source=source,
        source_priority=source_priority,
        received_time=require_utc(received_time),
    )


def _normalize_instrument(
    symbol: BinanceSymbolPayload,
    *,
    market_type: MarketType,
    exchange: str,
    timestamp_unit: TimestampUnit,
) -> InstrumentSnapshot:
    if market_type not in (MarketType.SPOT, MarketType.USD_M_PERPETUAL):
        raise SourceContractError("source_contract_error")
    fields = _instrument_filter_fields(symbol.filters)
    price_precision = _optional_nonnegative_int(symbol.price_precision)
    quantity_precision = _optional_nonnegative_int(symbol.quantity_precision)
    funding_interval = _optional_positive_int(symbol.funding_interval_minutes)
    contract_size = _optional_decimal(symbol.contract_size, positive=True)
    onboard_time = _optional_epoch(symbol.onboard_time, timestamp_unit)
    delivery_time = _optional_epoch(symbol.delivery_time, timestamp_unit)
    if onboard_time is not None and delivery_time is not None and delivery_time <= onboard_time:
        raise SourceContractError("source_contract_error")
    names = (symbol.symbol, symbol.base_asset, symbol.quote_asset, symbol.status)
    if any(not value.strip() for value in names):
        raise SourceContractError("source_contract_error")
    return InstrumentSnapshot(
        exchange=exchange.strip().lower(),
        market_type=market_type,
        symbol=symbol.symbol.upper(),
        exchange_symbol=symbol.symbol.upper(),
        base_asset=symbol.base_asset.upper(),
        quote_asset=symbol.quote_asset.upper(),
        margin_asset=symbol.margin_asset.upper() if symbol.margin_asset else None,
        contract_type=symbol.contract_type,
        contract_size=contract_size,
        status=symbol.status,
        price_precision=price_precision,
        quantity_precision=quantity_precision,
        tick_size=fields.get("tick_size"),
        step_size=fields.get("step_size"),
        min_qty=fields.get("min_qty"),
        max_qty=fields.get("max_qty"),
        min_notional=fields.get("min_notional"),
        funding_interval_minutes=funding_interval,
        onboard_time=onboard_time,
        delivery_time=delivery_time,
        metadata={},
    )


def _instrument_filter_fields(
    filters: tuple[BinanceFilterPayload, ...],
) -> dict[str, Decimal]:
    values: dict[str, Decimal] = {}
    for item in filters:
        if item.filter_type == "PRICE_FILTER" and item.tick_size is not None:
            _set_once(values, "tick_size", _decimal(item.tick_size, positive=True))
        elif item.filter_type == "LOT_SIZE":
            if item.step_size is not None:
                _set_once(values, "step_size", _decimal(item.step_size, positive=True))
            if item.min_qty is not None:
                _set_once(values, "min_qty", _decimal(item.min_qty, nonnegative=True))
            if item.max_qty is not None:
                _set_once(values, "max_qty", _decimal(item.max_qty, nonnegative=True))
        elif item.filter_type in {"MIN_NOTIONAL", "NOTIONAL"} and item.min_notional is not None:
            _set_once(values, "min_notional", _decimal(item.min_notional, nonnegative=True))
    if "min_qty" in values and "max_qty" in values and values["min_qty"] > values["max_qty"]:
        raise SourceContractError("source_contract_error")
    return values


def _set_once(values: dict[str, Decimal], key: str, value: Decimal) -> None:
    if key in values:
        raise SourceContractError("source_contract_error")
    values[key] = value


def _decimal(value: str, *, positive: bool = False, nonnegative: bool = False) -> Decimal:
    try:
        parsed = Decimal(value)
    except (InvalidOperation, ValueError):
        raise SourceContractError("source_contract_error") from None
    if not parsed.is_finite() or (positive and parsed <= 0) or (nonnegative and parsed < 0):
        raise SourceContractError("source_contract_error")
    return parsed


def _optional_decimal(
    value: str | None, *, positive: bool = False, nonnegative: bool = False
) -> Decimal | None:
    if value is None:
        return None
    return _decimal(value, positive=positive, nonnegative=nonnegative)


def _optional_epoch(value: int | None, unit: TimestampUnit) -> datetime | None:
    if value is None:
        return None
    return utc_from_epoch(value, unit=unit)


def _optional_nonnegative_int(value: int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or value < 0:
        raise SourceContractError("source_contract_error")
    return value


def _optional_positive_int(value: int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or value <= 0:
        raise SourceContractError("source_contract_error")
    return value


def _require_instrument_id(value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= MAX_NATIVE_ID:
        raise SourceContractError("source_contract_error")
