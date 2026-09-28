from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

import pyarrow as pa
import pytest

from historian.domain.errors import DataInvariantError
from historian.domain.exports import (
    CandleExportSelection,
    ExportDataType,
    ResolvedExportSelection,
    StatisticsExportSelection,
)
from historian.domain.market import MarketType
from historian.domain.query import CandleRecord, InstrumentRecord, MarketKey, StatisticsRecord
from historian.domain.statistics import DurationCode
from historian.exports.schemas import ExportSchemaRegistry


def resolved(selection):
    return ResolvedExportSelection(
        selection,
        7,
        InstrumentRecord(
            "binance",
            selection.instrument.market_type,
            selection.instrument.symbol,
            selection.instrument.symbol,
            "BTC",
            "USDT",
            None,
            None,
            None,
            "TRADING",
            2,
            3,
            Decimal("0.01"),
            Decimal("0.001"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ),
    )


def test_candle_schema_uses_exact_arrow_types_and_metadata() -> None:
    selection = CandleExportSelection(
        ExportDataType.CANDLES,
        MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
        60,
    )
    schema = ExportSchemaRegistry().for_selection(selection).arrow
    assert schema.names == [
        "exchange",
        "market_type",
        "symbol",
        "interval_seconds",
        "open_time",
        "close_time",
        "open",
        "high",
        "low",
        "close",
        "base_volume",
        "quote_volume",
        "trade_count",
        "taker_buy_base_volume",
        "taker_buy_quote_volume",
        "is_closed",
        "source",
        "received_time",
    ]
    assert schema.field("open").type == pa.decimal128(38, 18)
    assert schema.field("open_time").type == pa.timestamp("us", tz="UTC")
    assert schema.metadata[b"historian.schema"] == b"candles.v1"


def test_candle_encoder_repeats_identity_and_rejects_open_rows() -> None:
    selection = resolved(
        CandleExportSelection(
            ExportDataType.CANDLES,
            MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
            60,
        )
    )
    now = datetime(2024, 1, 1, tzinfo=UTC)
    record = CandleRecord(
        60,
        now,
        now,
        Decimal("1"),
        Decimal("1"),
        Decimal("1"),
        Decimal("1"),
        Decimal("1"),
        None,
        None,
        None,
        None,
        True,
        "rest",
        now,
    )
    encoded = ExportSchemaRegistry().encode_row(selection, record)
    assert (encoded["exchange"], encoded["market_type"], encoded["symbol"]) == (
        "binance",
        "spot",
        "BTCUSDT",
    )
    assert "instrument_id" not in encoded
    with pytest.raises(DataInvariantError):
        ExportSchemaRegistry().encode_row(selection, replace(record, is_closed=False))


def test_statistics_json_is_canonical_and_float_is_rejected() -> None:
    selection = resolved(
        StatisticsExportSelection(
            ExportDataType.MARKET_STATISTICS,
            MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
            DurationCode.P1D,
            1,
        )
    )
    now = datetime(2024, 1, 1, tzinfo=UTC)
    record = StatisticsRecord(
        DurationCode.P1D,
        now,
        now,
        1,
        now,
        now,
        True,
        {"z": "1", "a": {"value": "2"}},
        {},
    )
    encoded = ExportSchemaRegistry().encode_row(selection, record)
    assert encoded["features_json"] == '{"a":{"value":"2"},"z":"1"}'
    bad = replace(record, features={"bad": 1.2})  # type: ignore[dict-item]
    with pytest.raises(DataInvariantError):
        ExportSchemaRegistry().encode_row(selection, bad)
