from datetime import UTC
from decimal import Decimal

import pytest

from predict_engine.data.contracts import (
    CandleRecord,
    CoverageState,
    DataKind,
    InputSource,
    MarketStatisticsRecord,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.historian import HistorianServiceSource


def envelope(data_type: str, rows: list[dict[str, object]]) -> dict[str, object]:
    return {
        "data_type": data_type,
        "instrument": {
            "exchange": "binance",
            "market_type": "usd_m_perpetual",
            "symbol": "BTCUSDT",
        },
        "rows": rows,
        "coverage": "partial",
        "gaps": [
            {
                "start": "2026-01-01T00:01:00Z",
                "end": "2026-01-01T00:02:00Z",
                "reason": "known_ingestion_gap",
                "gap_id": "gap-1",
            }
        ],
        "source_cutoff": "2026-01-01T00:03:00Z",
        "next_cursor": "signed-cursor",
    }


def test_normalizes_closed_candle_and_preserves_partial_gap() -> None:
    payload = envelope(
        "candle",
        [
            {
                "interval_seconds": 60,
                "open_time": "2026-01-01T00:00:00Z",
                "close_time": "2026-01-01T00:01:00Z",
                "open": "100",
                "high": "102",
                "low": "99",
                "close": "101",
                "base_volume": "12",
                "quote_volume": "1212",
                "trade_count": 4,
                "taker_buy_base_volume": "7",
                "taker_buy_quote_volume": "707",
                "is_closed": True,
                "source": "exchange_rest",
                "received_time": "2026-01-01T00:01:01Z",
            }
        ],
    )

    batch = next(HistorianServiceSource().iter_batches(payload))

    assert batch.input_source is InputSource.HISTORIAN_SERVICE
    assert batch.data_type is DataKind.CANDLE
    assert batch.coverage is CoverageState.PARTIAL
    assert batch.gaps[0].gap_id == "gap-1"
    assert batch.next_cursor == "signed-cursor"
    assert isinstance(batch.records[0], CandleRecord)
    assert batch.records[0].close == Decimal("101")


def test_normalizes_final_market_statistics_without_flattening_namespaces() -> None:
    payload = envelope(
        "market_statistics",
        [
            {
                "duration_code": "PT1M",
                "start_time": "2026-01-01T00:00:00Z",
                "end_time": "2026-01-01T00:01:00Z",
                "feature_schema_version": 1,
                "source_cutoff": "2026-01-01T00:00:59Z",
                "computed_at": "2026-01-01T00:01:02Z",
                "is_final": True,
                "features": {"trades": {"vwap": "100.5"}},
                "coverage": {"trades": {"state": "verified", "complete": False}},
            }
        ],
    )

    batch = next(HistorianServiceSource().iter_batches(payload))
    record = batch.records[0]

    assert isinstance(record, MarketStatisticsRecord)
    assert record.features == {"trades": {"vwap": "100.5"}}
    assert record.native_coverage["trades"]["complete"] is False


def test_rejects_record_kind_mismatch_and_unordered_rows() -> None:
    mismatch = envelope("funding", [{"open_time": "2026-01-01T00:00:00Z"}])
    with pytest.raises(SourceContractError) as caught:
        list(HistorianServiceSource().iter_batches(mismatch))
    assert caught.value.code == "historian_payload_invalid"

    unordered = envelope(
        "open_interest",
        [
            {
                "resolution_seconds": 300,
                "sample_time": "2026-01-01T00:05:00Z",
                "open_interest": "11",
                "open_interest_value": None,
                "source": "historical_rest",
                "received_time": "2026-01-01T00:05:01Z",
            },
            {
                "resolution_seconds": 300,
                "sample_time": "2026-01-01T00:00:00Z",
                "open_interest": "10",
                "open_interest_value": None,
                "source": "historical_rest",
                "received_time": "2026-01-01T00:00:01Z",
            },
        ],
    )
    with pytest.raises(SourceContractError) as caught:
        list(HistorianServiceSource().iter_batches(unordered))
    assert caught.value.code == "records_not_strictly_ordered"


def test_missing_coverage_with_no_rows_is_still_a_valid_batch() -> None:
    payload = envelope("candle", [])
    payload["coverage"] = "missing"

    batch = next(HistorianServiceSource().iter_batches(payload))

    assert batch.records == ()
    assert batch.coverage is CoverageState.MISSING
    assert batch.gaps[0].reason == "known_ingestion_gap"


def test_malformed_decimal_uses_stable_historian_error() -> None:
    payload = envelope(
        "funding",
        [
            {
                "funding_time": "2026-01-01T00:00:00Z",
                "funding_rate": "not-a-decimal",
                "mark_price": "100",
                "index_price": None,
                "funding_interval_minutes": 480,
                "source": "funding_rate_rest",
                "received_time": "2026-01-01T00:00:01Z",
            }
        ],
    )

    with pytest.raises(SourceContractError) as caught:
        list(HistorianServiceSource().iter_batches(payload))

    assert caught.value.code == "historian_payload_invalid"


@pytest.mark.parametrize(
    ("data_type", "row", "expected_time_field"),
    [
        (
            "agg_trade",
            {
                "event_time": "2026-01-01T00:00:00Z",
                "native_aggregate_id": 1,
                "first_native_trade_id": 1,
                "last_native_trade_id": 1,
                "price": "100",
                "quantity": "2",
                "quote_quantity": "200",
                "buyer_is_maker": True,
                "source": "websocket",
                "received_time": "2026-01-01T00:00:00.100Z",
            },
            "event_time",
        ),
        (
            "funding",
            {
                "funding_time": "2026-01-01T00:00:00Z",
                "funding_rate": "0.0001",
                "mark_price": "100",
                "index_price": None,
                "funding_interval_minutes": 480,
                "source": "funding_rate_rest",
                "received_time": "2026-01-01T00:00:01Z",
            },
            "funding_time",
        ),
        (
            "open_interest",
            {
                "resolution_seconds": 300,
                "sample_time": "2026-01-01T00:00:00Z",
                "open_interest": "10",
                "open_interest_value": "1000",
                "source": "historical_rest",
                "received_time": "2026-01-01T00:00:01Z",
            },
            "sample_time",
        ),
    ],
)
def test_maps_remaining_historian_record_types(
    data_type: str, row: dict[str, object], expected_time_field: str
) -> None:
    batch = next(HistorianServiceSource().iter_batches(envelope(data_type, [row])))
    value = getattr(batch.records[0], expected_time_field)
    assert value.tzinfo is UTC
