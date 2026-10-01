"""Strict Binance source payloads and endpoint-specific decoders."""

from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError

from historian.domain.market import MarketType
from historian.exchanges.errors import SourceContractError

STRICT_SOURCE = ConfigDict(extra="forbid", frozen=True, strict=True)


class BinanceAggTradePayload(BaseModel):
    model_config = STRICT_SOURCE

    aggregate_id: int
    price: str
    quantity: str
    first_trade_id: int | None
    last_trade_id: int | None
    event_time: int
    buyer_is_maker: bool


class BinanceFilterPayload(BaseModel):
    model_config = STRICT_SOURCE

    filter_type: str
    min_price: str | None = None
    tick_size: str | None = None
    min_qty: str | None = None
    max_qty: str | None = None
    step_size: str | None = None
    min_notional: str | None = None


class BinanceSymbolPayload(BaseModel):
    model_config = STRICT_SOURCE

    symbol: str
    status: str
    base_asset: str
    quote_asset: str
    margin_asset: str | None = None
    contract_type: str | None = None
    contract_size: str | None = None
    price_precision: int | None = None
    quantity_precision: int | None = None
    onboard_time: int | None = None
    delivery_time: int | None = None
    funding_interval_minutes: int | None = None
    filters: tuple[BinanceFilterPayload, ...]


class BinanceExchangeInfoPayload(BaseModel):
    model_config = STRICT_SOURCE

    server_time: int
    symbols: tuple[BinanceSymbolPayload, ...]


class BinanceKlinePayload(BaseModel):
    model_config = STRICT_SOURCE

    open_time: int
    close_time: int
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


class BinanceFundingPayload(BaseModel):
    model_config = STRICT_SOURCE

    funding_time: int
    funding_rate: str
    mark_price: str | None = None
    index_price: str | None = None
    funding_interval_minutes: int | None = None


class BinanceOpenInterestPayload(BaseModel):
    model_config = STRICT_SOURCE

    sample_time: int
    open_interest: str
    open_interest_value: str | None = None


def decode_exchange_info(raw: object, market_type: MarketType) -> BinanceExchangeInfoPayload:
    """Decode Spot or USD-M exchangeInfo without leaking its source dictionary."""
    try:
        source = _mapping(raw)
        symbols = _sequence(source["symbols"])
        return BinanceExchangeInfoPayload.model_validate(
            {
                "server_time": source["serverTime"],
                "symbols": tuple(_decode_symbol(item, market_type) for item in symbols),
            }
        )
    except (IndexError, KeyError, TypeError, ValueError, ValidationError):
        raise SourceContractError("source_contract_error") from None


def decode_ws_agg_trade(raw: object) -> BinanceAggTradePayload:
    """Decode Binance's short-key aggTrade WebSocket payload."""
    return _decode_agg_trade(raw)


def decode_rest_agg_trade(raw: object) -> BinanceAggTradePayload:
    """Decode a Binance REST aggTrade row, which uses the same native keys."""
    return _decode_agg_trade(raw)


def decode_ws_kline(raw: object) -> BinanceKlinePayload:
    """Decode the nested short-key kline WebSocket payload."""
    try:
        source = _mapping(raw)
        return _decode_kline_mapping(_mapping(source["k"]))
    except (IndexError, KeyError, TypeError, ValueError, ValidationError):
        raise SourceContractError("source_contract_error") from None


def decode_rest_kline(raw: object) -> BinanceKlinePayload:
    """Decode a Binance REST/archive kline array using its documented indexes."""
    try:
        row = _sequence(raw)
        return BinanceKlinePayload.model_validate(
            {
                "open_time": row[0],
                "open": row[1],
                "high": row[2],
                "low": row[3],
                "close": row[4],
                "base_volume": row[5],
                "close_time": row[6],
                "quote_volume": row[7],
                "trade_count": row[8],
                "taker_buy_base_volume": row[9],
                "taker_buy_quote_volume": row[10],
                "is_closed": True,
            }
        )
    except (IndexError, KeyError, TypeError, ValueError, ValidationError):
        raise SourceContractError("source_contract_error") from None


def decode_rest_funding(raw: object) -> BinanceFundingPayload:
    """Decode one USD-M funding history row."""
    try:
        source = _mapping(raw)
        return BinanceFundingPayload.model_validate(
            {
                "funding_time": source["fundingTime"],
                "funding_rate": source["fundingRate"],
                # Historical settlements can omit the price as an empty string.
                "mark_price": None if source.get("markPrice") == "" else source.get("markPrice"),
                "index_price": source.get("indexPrice"),
                "funding_interval_minutes": source.get("fundingIntervalMinutes"),
            }
        )
    except (KeyError, TypeError, ValueError, ValidationError):
        raise SourceContractError("source_contract_error") from None


def decode_rest_open_interest(raw: object, *, historical: bool) -> BinanceOpenInterestPayload:
    """Decode current or historical USD-M open-interest response explicitly."""
    try:
        source = _mapping(raw)
        if historical:
            values = {
                "sample_time": source["timestamp"],
                "open_interest": source["sumOpenInterest"],
                "open_interest_value": source.get("sumOpenInterestValue"),
            }
        else:
            values = {
                "sample_time": source["time"],
                "open_interest": source["openInterest"],
                "open_interest_value": None,
            }
        return BinanceOpenInterestPayload.model_validate(values)
    except (KeyError, TypeError, ValueError, ValidationError):
        raise SourceContractError("source_contract_error") from None


def _decode_agg_trade(raw: object) -> BinanceAggTradePayload:
    try:
        source = _mapping(raw)
        return BinanceAggTradePayload.model_validate(
            {
                "aggregate_id": source["a"],
                "price": source["p"],
                "quantity": source["q"],
                "first_trade_id": source.get("f"),
                "last_trade_id": source.get("l"),
                "event_time": source["T"],
                "buyer_is_maker": source["m"],
            }
        )
    except (KeyError, TypeError, ValueError, ValidationError):
        raise SourceContractError("source_contract_error") from None


def _decode_symbol(raw: object, market_type: MarketType) -> BinanceSymbolPayload:
    source = _mapping(raw)
    filters = tuple(_decode_filter(item) for item in _sequence(source["filters"]))
    if market_type is MarketType.SPOT:
        price_precision = source.get("quoteAssetPrecision", source.get("quotePrecision"))
        quantity_precision = source.get("baseAssetPrecision")
    elif market_type is MarketType.USD_M_PERPETUAL:
        price_precision = source.get("pricePrecision")
        quantity_precision = source.get("quantityPrecision")
    else:
        raise ValueError("unsupported market type")
    return BinanceSymbolPayload.model_validate(
        {
            "symbol": source["symbol"],
            "status": source["status"],
            "base_asset": source["baseAsset"],
            "quote_asset": source["quoteAsset"],
            "margin_asset": source.get("marginAsset"),
            "contract_type": source.get("contractType"),
            "contract_size": source.get("contractSize"),
            "price_precision": price_precision,
            "quantity_precision": quantity_precision,
            "onboard_time": source.get("onboardDate"),
            "delivery_time": source.get("deliveryDate"),
            "funding_interval_minutes": source.get("fundingIntervalMinutes"),
            "filters": filters,
        }
    )


def _decode_filter(raw: object) -> BinanceFilterPayload:
    source = _mapping(raw)
    return BinanceFilterPayload.model_validate(
        {
            "filter_type": source["filterType"],
            "min_price": source.get("minPrice"),
            "tick_size": source.get("tickSize"),
            "min_qty": source.get("minQty"),
            "max_qty": source.get("maxQty"),
            "step_size": source.get("stepSize"),
            "min_notional": source.get("minNotional", source.get("notional")),
        }
    )


def _decode_kline_mapping(source: Mapping[str, Any]) -> BinanceKlinePayload:
    return BinanceKlinePayload.model_validate(
        {
            "open_time": source["t"],
            "close_time": source["T"],
            "open": source["o"],
            "high": source["h"],
            "low": source["l"],
            "close": source["c"],
            "base_volume": source["v"],
            "quote_volume": source.get("q"),
            "trade_count": source.get("n"),
            "taker_buy_base_volume": source.get("V"),
            "taker_buy_quote_volume": source.get("Q"),
            "is_closed": source["x"],
        }
    )


def _mapping(raw: object) -> Mapping[str, Any]:
    if not isinstance(raw, Mapping):
        raise TypeError("source value is not a mapping")
    return raw


def _sequence(raw: object) -> Sequence[Any]:
    if isinstance(raw, (str, bytes, bytearray)) or not isinstance(raw, Sequence):
        raise TypeError("source value is not a sequence")
    return raw
