from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from historian.domain.market import MarketType
from historian.exchanges.binance.models import (
    BinanceAggTradePayload,
    decode_exchange_info,
    decode_rest_agg_trade,
    decode_rest_funding,
    decode_rest_kline,
    decode_rest_open_interest,
    decode_ws_agg_trade,
    decode_ws_kline,
)
from historian.exchanges.binance.normalize import (
    funding_source_priority,
    normalize_agg_trade,
    normalize_candle,
    normalize_funding,
    normalize_instruments,
    normalize_open_interest,
    optional_int,
    require_utc,
    utc_from_epoch,
)
from historian.exchanges.errors import SourceContractError

FIXTURE_ROOT = Path(__file__).parents[3] / "fixtures"


@pytest.fixture
def load_json() -> Callable[[str], object]:
    def load(name: str) -> object:
        with (FIXTURE_ROOT / name).open(encoding="utf-8") as source:
            return json.load(source)

    return load


@pytest.fixture
def utc() -> Callable[[str], datetime]:
    def parse(value: str) -> datetime:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)

    return parse


@pytest.mark.parametrize(
    ("fixture_name", "instrument_id", "aggregate_id", "price", "quantity", "maker"),
    [
        ("spot_agg_trade.json", 7, 26129, "0.00100000", "100.00000000", True),
        ("usdm_agg_trade.json", 8, 912337203, "97500.12500000", "0.00400000", False),
    ],
)
def test_agg_trade_normalizes_without_float(
    load_json,
    utc,
    fixture_name,
    instrument_id,
    aggregate_id,
    price,
    quantity,
    maker,
):
    payload = decode_ws_agg_trade(load_json(f"binance/{fixture_name}"))
    record = normalize_agg_trade(
        payload,
        instrument_id=instrument_id,
        source="websocket",
        received_time=utc("2026-01-02T03:04:06Z"),
    )
    assert record.instrument_id == instrument_id
    assert record.native_aggregate_id == aggregate_id
    assert record.price == Decimal(price)
    assert record.quantity == Decimal(quantity)
    assert record.quote_quantity == record.price * record.quantity
    assert record.buyer_is_maker is maker
    assert record.first_native_trade_id is not None
    assert record.last_native_trade_id is not None
    assert record.first_native_trade_id <= record.last_native_trade_id
    assert record.event_time.tzinfo is UTC


@pytest.mark.parametrize(
    ("fixture_name", "market_type", "price_precision", "quantity_precision", "tick", "step"),
    [
        ("spot_exchange_info.json", MarketType.SPOT, 8, 8, "0.01000000", "0.00001000"),
        ("usdm_exchange_info.json", MarketType.USD_M_PERPETUAL, 2, 3, "0.10", "0.001"),
    ],
)
def test_instrument_identity_and_filters_are_exact(
    load_json,
    fixture_name,
    market_type,
    price_precision,
    quantity_precision,
    tick,
    step,
):
    payload = decode_exchange_info(load_json(f"binance/{fixture_name}"), market_type)
    (record,) = normalize_instruments(payload, market_type=market_type)

    assert (record.exchange, record.market_type, record.symbol, record.exchange_symbol) == (
        "binance",
        market_type,
        "BTCUSDT",
        "BTCUSDT",
    )
    assert (record.price_precision, record.quantity_precision) == (
        price_precision,
        quantity_precision,
    )
    assert (record.tick_size, record.step_size) == (Decimal(tick), Decimal(step))
    assert record.min_qty == Decimal("0.00001000" if market_type is MarketType.SPOT else "0.001")
    assert record.max_qty == Decimal("9000.00000000" if market_type is MarketType.SPOT else "1000")
    assert record.min_notional == Decimal("5.00000000" if market_type is MarketType.SPOT else "5")


@pytest.mark.parametrize("fixture_name", ["spot_kline.json", "usdm_kline.json"])
def test_ws_candle_has_exchange_priority_and_exact_values(load_json, utc, fixture_name):
    payload = decode_ws_kline(load_json(f"binance/{fixture_name}"))
    record = normalize_candle(
        payload,
        instrument_id=7,
        interval_seconds=60,
        source="exchange_ws",
        received_time=utc("2026-01-02T03:04:06Z"),
    )
    assert record.open_time == utc("2026-01-02T03:04:00Z")
    assert record.close_time == utc("2026-01-02T03:04:59.999000Z")
    assert record.high >= max(record.open, record.close)
    assert record.low <= min(record.open, record.close)
    assert (record.source, record.source_priority) == ("exchange_ws", 10)


def test_rest_kline_array_uses_explicit_indexes(utc):
    payload = decode_rest_kline(
        [
            1767323040000,
            "97500.1",
            "97520.3",
            "97490.0",
            "97510.2",
            "1.25",
            1767323099999,
            "121880.25",
            11,
            "0.75",
            "73132.65",
            "0",
        ]
    )
    record = normalize_candle(
        payload,
        instrument_id=7,
        interval_seconds=60,
        source="exchange_archive",
        received_time=utc("2026-01-02T03:05:00Z"),
    )
    assert record.open == Decimal("97500.1")
    assert record.trade_count == 11
    assert record.is_closed is True
    assert record.source_priority == 20


def test_funding_and_open_interest_keep_authoritative_source_semantics(load_json, utc):
    received = utc("2026-01-02T03:05:00Z")
    funding = normalize_funding(
        decode_rest_funding(load_json("binance/usdm_funding.json")),
        instrument_id=8,
        source="funding_rate_rest",
        received_time=received,
    )
    oi = normalize_open_interest(
        decode_rest_open_interest(load_json("binance/usdm_open_interest.json"), historical=True),
        instrument_id=8,
        resolution_seconds=300,
        source="historical_rest",
        received_time=received,
    )

    assert funding.funding_rate == Decimal("0.00010000")
    assert funding.mark_price == Decimal("97505.50000000")
    assert funding.index_price is None
    assert oi.open_interest == Decimal("81234.56700000")
    assert oi.open_interest_value == Decimal("7921755105.87650000")
    assert (oi.source, oi.source_priority) == ("historical_rest", 20)


def test_historical_funding_without_mark_price_keeps_real_rate(utc):
    payload = decode_rest_funding(
        {
            "symbol": "BTCUSDT",
            "fundingTime": 1577836800000,
            "fundingRate": "-0.00012359",
            "markPrice": "",
            "rateType": "Regular",
        }
    )
    funding = normalize_funding(
        payload,
        instrument_id=8,
        source="funding_rate_rest",
        received_time=utc("2026-10-01T17:25:00Z"),
    )
    assert funding.funding_time == utc("2020-01-01T00:00:00Z")
    assert funding.funding_rate == Decimal("-0.00012359")
    assert funding.mark_price is None


@pytest.mark.parametrize("mark_price", ["garbage", "0", "-1", " "])
def test_funding_invalid_nonempty_mark_price_remains_rejected(utc, mark_price):
    with pytest.raises(SourceContractError):
        normalize_funding(
            decode_rest_funding(
                {"fundingTime": 1577836800000, "fundingRate": "0.0001", "markPrice": mark_price}
            ),
            instrument_id=8,
            source="funding_rate_rest",
            received_time=utc("2026-10-01T17:25:00Z"),
        )


def test_funding_source_has_deterministic_boundary_priority(load_json, utc):
    assert funding_source_priority("funding_rate_rest") == 20
    record = normalize_funding(
        decode_rest_funding(load_json("binance/usdm_funding.json")),
        instrument_id=8,
        source="funding_rate_rest",
        received_time=utc("2026-01-02T03:05:00Z"),
    )
    assert record.source == "funding_rate_rest"


@pytest.mark.parametrize("source", ["", "exchange_rest", "websocket", "funding_estimate"])
def test_unknown_funding_source_is_rejected(load_json, utc, source):
    with pytest.raises(SourceContractError, match="^source_contract_error$"):
        normalize_funding(
            decode_rest_funding(load_json("binance/usdm_funding.json")),
            instrument_id=8,
            source=source,
            received_time=utc("2026-01-02T03:05:00Z"),
        )


def test_current_open_interest_has_lower_priority(utc):
    payload = decode_rest_open_interest(
        {"symbol": "BTCUSDT", "openInterest": "81234.5", "time": 1767323040000},
        historical=False,
    )
    record = normalize_open_interest(
        payload,
        instrument_id=8,
        resolution_seconds=60,
        source="current_poll",
        received_time=utc("2026-01-02T03:05:00Z"),
    )
    assert (record.source_priority, record.open_interest_value) == (10, None)


def test_task4_sparse_fixtures_keep_explicit_millisecond_times(load_json, utc):
    funding_rows = load_json("binance/funding_history.json")
    current_raw = load_json("binance/open_interest_current.json")
    history_rows = load_json("binance/open_interest_history_5m.json")

    funding = normalize_funding(
        decode_rest_funding(funding_rows[0]),
        instrument_id=7,
        source="funding_rate_rest",
        received_time=utc("2026-01-02T00:00:00Z"),
    )
    current = normalize_open_interest(
        decode_rest_open_interest(current_raw, historical=False),
        instrument_id=7,
        resolution_seconds=60,
        source="current_poll",
        received_time=utc("2026-01-02T00:00:00Z"),
    )
    historical = normalize_open_interest(
        decode_rest_open_interest(history_rows[0], historical=True),
        instrument_id=7,
        resolution_seconds=300,
        source="historical_rest",
        received_time=utc("2026-01-02T00:00:00Z"),
    )

    assert funding.funding_time == utc("2026-01-01T00:00:00Z")
    assert current.sample_time == utc("2026-01-01T00:01:00.123Z")
    assert historical.sample_time == utc("2026-01-01T00:00:00Z")


def test_rest_agg_trade_decoder_discards_only_endpoint_envelope(load_json):
    payload = decode_rest_agg_trade(load_json("binance/spot_agg_trade.json"))
    assert payload.aggregate_id == 26129
    assert not hasattr(payload, "symbol")


def test_source_model_rejects_unknown_selected_field():
    with pytest.raises(ValidationError):
        BinanceAggTradePayload.model_validate(
            {
                "aggregate_id": 1,
                "price": "1.0",
                "quantity": "2.0",
                "first_trade_id": 1,
                "last_trade_id": 2,
                "event_time": 1767323045000,
                "buyer_is_maker": True,
                "unknown_selected_field": "must-not-cross-boundary",
            }
        )


@pytest.mark.parametrize(
    ("field", "invalid_id"),
    [("a", True), ("a", 1.0), ("f", False), ("l", 2.0)],
)
def test_decoder_rejects_boolean_and_float_native_ids(field, invalid_id):
    raw = {
        "a": 1,
        "p": "1.0",
        "q": "2.0",
        "f": 1,
        "l": 2,
        "T": 1767323045000,
        "m": True,
        field: invalid_id,
    }
    with pytest.raises(SourceContractError, match="^source_contract_error$"):
        decode_ws_agg_trade(raw)


@pytest.mark.parametrize(
    "raw",
    [
        {},
        {"a": 1, "p": "0", "q": "1", "f": 2, "l": 1, "T": 1767323045000, "m": True},
        {"a": 1, "p": "nan", "q": "1", "f": 1, "l": 1, "T": 1767323045000, "m": True},
    ],
)
def test_malformed_agg_trade_has_stable_source_contract_error(raw, utc):
    with pytest.raises(SourceContractError) as caught:
        payload = decode_ws_agg_trade(raw)
        normalize_agg_trade(
            payload,
            instrument_id=7,
            source="websocket",
            received_time=utc("2026-01-02T03:05:00Z"),
        )
    assert caught.value.code == "source_contract_error"
    assert str(caught.value) == "source_contract_error"


@pytest.mark.parametrize("native_id", [-1, 2**63, True, "not-an-id"])
def test_native_id_outside_bigint_contract_is_rejected(native_id):
    with pytest.raises(SourceContractError, match="^source_contract_error$"):
        optional_int(native_id)


def test_timestamp_units_are_explicit_and_exact(utc):
    expected = utc("2026-01-02T03:04:05.123456Z")
    assert utc_from_epoch(1767323045123456, unit="microseconds") == expected
    assert utc_from_epoch(1767323045123, unit="milliseconds") == expected.replace(
        microsecond=123000
    )
    with pytest.raises(SourceContractError, match="^source_contract_error$"):
        utc_from_epoch(1767323045, unit="seconds")  # type: ignore[arg-type]


def test_received_time_must_already_be_utc(utc):
    assert require_utc(utc("2026-01-02T03:04:05Z")).tzinfo is UTC
    with pytest.raises(SourceContractError, match="^source_contract_error$"):
        require_utc(datetime(2026, 1, 2, 3, 4, 5))
    with pytest.raises(SourceContractError, match="^source_contract_error$"):
        require_utc(datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=7))))
