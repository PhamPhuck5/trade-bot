from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from historian.domain.errors import (
    CursorExpiredByRetentionError,
    DatabaseUnavailable,
    DataInvariantError,
    HistorianError,
    InvalidCursorError,
    LatestPriceNotFoundError,
    LatestPriceUnavailableError,
    NotFoundError,
    RangeLimitError,
    RangeNotRetainedError,
    RawRetentionStateMissingError,
    ResponseTooLargeError,
    UnsupportedDurationError,
    UnsupportedIntervalError,
    UnsupportedResolutionError,
    UnsupportedSchemaVersionError,
    ValidationError,
)
from historian.domain.market import FeedType, MarketType
from historian.domain.query import (
    CandleQuery,
    CandleRecord,
    CoverageSummary,
    FreshnessQuery,
    FreshnessRecord,
    FundingRecord,
    GapsQuery,
    GapStatus,
    InstrumentListQuery,
    InstrumentRecord,
    LatestPriceRecord,
    LatestPricesQuery,
    MarketKey,
    OpenInterestQuery,
    OpenInterestRecord,
    PageSpec,
    QueryCoverageState,
    QueryGap,
    QueryMeta,
    QueryPage,
    SeriesQuery,
    StatisticsQuery,
    StatisticsRecord,
    TimeRange,
    TradeRecord,
)
from historian.domain.statistics import DurationCode
from historian.services.queries import MarketDataService, MarketQueryService
from historian.services.serialization import (
    PublicCandleRecord,
    PublicError,
    PublicErrorEnvelope,
    PublicFreshnessRecord,
    PublicFundingRecord,
    PublicGapRecord,
    PublicInstrumentRecord,
    PublicLatestPriceRecord,
    PublicOpenInterestRecord,
    PublicStatisticsRecord,
    PublicTradeRecord,
    enforce_response_size,
    serialize_error,
    serialize_page,
    serialize_unexpected_error,
)

NOW = datetime(2026, 9, 10, tzinfo=UTC)
LATER = NOW + timedelta(minutes=1)
KEY = MarketKey("binance", MarketType.SPOT, "BTCUSDT")


def _meta(**overrides: Any) -> QueryMeta:
    values: dict[str, Any] = {
        "as_of": LATER,
        "snapshot_cutoff": LATER,
        "snapshot_consistency": "bounded_event_time",
        "instrument": KEY,
        "next_cursor": None,
        "partial": False,
        "coverage": CoverageSummary(QueryCoverageState.COMPLETE, ("z_reason", "a_reason")),
        "gaps": (),
        "gaps_truncated": False,
        "source_semantics": {"zeta": "last", "alpha": {"b": 2, "a": 1}},
        "raw_retained_from": None,
        "statistics_retained_from": None,
    }
    values.update(overrides)
    return QueryMeta(**values)


def _statistics(start: datetime = NOW) -> StatisticsRecord:
    return StatisticsRecord(
        duration_code=DurationCode.PT1M,
        start_time=start,
        end_time=start + timedelta(minutes=1),
        feature_schema_version=1,
        source_cutoff=start + timedelta(seconds=59),
        computed_at=start + timedelta(minutes=2),
        is_final=True,
        features={
            "trades": {
                "vwap": Decimal("123.450000000000000000"),  # type: ignore[dict-item]
                "count": 7,
                "complete": True,
                "missing": None,
            }
        },
        coverage={"trades": {"reason_codes": ["z", "a"]}},
    )


def test_decimal_time_and_unordered_metadata_are_canonical_without_reordering_data() -> None:
    later_record = _statistics(NOW + timedelta(minutes=1))
    earlier_record = _statistics(NOW)

    body = serialize_page(
        QueryPage((later_record, earlier_record), _meta()), PublicStatisticsRecord
    ).model_dump(mode="json")

    assert body["data"][0]["start_time"] == "2026-09-10T00:01:00.000000Z"
    assert body["data"][1]["start_time"] == "2026-09-10T00:00:00.000000Z"
    assert body["data"][1]["features"]["trades"]["vwap"] == "123.450000000000000000"
    assert body["data"][1]["features"]["trades"]["count"] == 7
    assert body["data"][1]["features"]["trades"]["complete"] is True
    assert body["data"][1]["features"]["trades"]["missing"] is None
    assert list(body["meta"]["source_semantics"]) == ["alpha", "zeta"]
    assert body["meta"]["coverage"]["reason_codes"] == ["a_reason", "z_reason"]


@pytest.mark.parametrize(
    ("record", "public_type", "decimal_fields"),
    [
        (
            InstrumentRecord(
                "binance",
                MarketType.SPOT,
                "BTCUSDT",
                "BTCUSDT",
                "BTC",
                "USDT",
                None,
                None,
                Decimal("1.000"),
                "TRADING",
                8,
                8,
                Decimal("0.0100"),
                Decimal("0.0010"),
                Decimal("0.0010"),
                Decimal("1000.000"),
                Decimal("5.00"),
                None,
                NOW,
                None,
                LATER,
            ),
            PublicInstrumentRecord,
            {"contract_size": "1.000", "tick_size": "0.0100", "min_notional": "5.00"},
        ),
        (
            LatestPriceRecord(
                "binance", MarketType.SPOT, "BTCUSDT", Decimal("123.4500"), NOW, "agg_trade", 1
            ),
            PublicLatestPriceRecord,
            {"price": "123.4500"},
        ),
        (
            TradeRecord(
                NOW,
                7,
                8,
                9,
                Decimal("1.20"),
                Decimal("2.30"),
                Decimal("2.760"),
                False,
                "ws",
                LATER,
            ),
            PublicTradeRecord,
            {"price": "1.20", "quantity": "2.30", "quote_quantity": "2.760"},
        ),
        (
            CandleRecord(
                60,
                NOW,
                LATER,
                Decimal("1.0"),
                Decimal("2.0"),
                Decimal("0.5"),
                Decimal("1.5"),
                Decimal("10.0"),
                Decimal("15.0"),
                2,
                Decimal("6.0"),
                Decimal("9.0"),
                True,
                "archive",
                LATER,
            ),
            PublicCandleRecord,
            {"open": "1.0", "close": "1.5", "base_volume": "10.0"},
        ),
        (
            FundingRecord(
                NOW,
                Decimal("0.000100"),
                Decimal("123.00"),
                Decimal("122.00"),
                480,
                "rest",
                LATER,
            ),
            PublicFundingRecord,
            {"funding_rate": "0.000100", "mark_price": "123.00"},
        ),
        (
            OpenInterestRecord(60, NOW, Decimal("4.500"), Decimal("550.00"), "rest", LATER),
            PublicOpenInterestRecord,
            {"open_interest": "4.500", "open_interest_value": "550.00"},
        ),
        (
            FreshnessRecord(
                FeedType.CANDLE,
                True,
                "live",
                NOW,
                NOW,
                2,
                False,
                True,
                ("z", "a"),
            ),
            PublicFreshnessRecord,
            {},
        ),
        (
            QueryGap(
                UUID("00000000-0000-0000-0000-000000000001"),
                FeedType.CANDLE,
                NOW,
                LATER,
                None,
                None,
                GapStatus.DETECTED,
                "missing_source_rows",
            ),
            PublicGapRecord,
            {},
        ),
    ],
)
def test_each_public_record_is_explicit_and_preserves_decimal_scale(
    record: object, public_type: type[Any], decimal_fields: dict[str, str]
) -> None:
    page = serialize_page(QueryPage((record,), _meta()), public_type)
    item = page.model_dump(mode="json")["data"][0]

    assert isinstance(page.data[0], public_type)
    assert {key: item[key] for key in decimal_fields} == decimal_fields
    assert "instrument_id" not in item
    assert "ingested_time" not in item


def test_recursive_float_is_rejected_instead_of_crossing_transport() -> None:
    bad = _statistics()
    object.__setattr__(bad, "features", {"trades": {"vwap": 1.5}})

    with pytest.raises(DataInvariantError):
        serialize_page(QueryPage((bad,), _meta()), PublicStatisticsRecord)


@pytest.mark.parametrize(
    ("error", "code", "status", "retryable"),
    [
        (ValidationError(), "invalid_request", 422, False),
        (InvalidCursorError(), "invalid_cursor", 422, False),
        (CursorExpiredByRetentionError(), "cursor_expired_by_retention", 410, False),
        (RangeLimitError(), "range_limit", 422, False),
        (UnsupportedIntervalError(), "unsupported_interval", 422, False),
        (UnsupportedResolutionError(), "unsupported_resolution", 422, False),
        (UnsupportedDurationError(), "unsupported_duration", 422, False),
        (UnsupportedSchemaVersionError(), "unsupported_schema_version", 422, False),
        (NotFoundError(), "instrument_not_found", 404, False),
        (LatestPriceNotFoundError(), "latest_price_not_found", 404, False),
        (RangeNotRetainedError(), "range_not_retained", 410, False),
        (LatestPriceUnavailableError(), "latest_price_unavailable", 503, True),
        (DatabaseUnavailable(), "database_unavailable", 503, True),
        (ResponseTooLargeError(), "response_too_large", 422, False),
        (RawRetentionStateMissingError(), "raw_retention_state_missing", 500, False),
        (DataInvariantError(), "internal_error", 500, False),
    ],
)
def test_domain_error_matrix_is_stable(
    error: HistorianError, code: str, status: int, retryable: bool
) -> None:
    envelope = serialize_error(error).model_dump(mode="json")

    assert envelope["error"]["code"] == code
    assert envelope["error"]["retryable"] is retryable
    assert type(error).http_status == status
    assert envelope["error"]["message"] == type(error).public_message


def test_error_details_repr_and_logs_never_expose_unallowlisted_inputs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = "api-key-super-secret"
    error = UnsupportedIntervalError(
        {
            "interval_seconds": 15,
            "dsn": f"postgresql://user:{secret}@localhost/db",
            "sql": "SELECT secret FROM private_table",
            "path": "C:/private/archive.zip",
            "native": RuntimeError(secret),  # type: ignore[dict-item]
        }
    )

    with caplog.at_level(logging.ERROR):
        logging.getLogger("historian.test").error("query_failed=%s", error)
    exposed = serialize_error(error).model_dump_json() + repr(error) + caplog.text

    assert "interval_seconds" in exposed
    assert secret not in exposed
    assert "postgresql://" not in exposed
    assert "SELECT secret" not in exposed
    assert "archive.zip" not in exposed
    with pytest.raises(TypeError):
        error.details["dsn"] = secret  # type: ignore[index]


def test_internal_error_may_expose_only_correlation_id() -> None:
    error = DataInvariantError(
        {
            "correlation_id": "a8fb039019084846997c071031f38ae2",
            "exception": "native failure with API key",
        }
    )

    assert serialize_error(error).model_dump(mode="json")["error"]["details"] == {
        "correlation_id": "a8fb039019084846997c071031f38ae2"
    }


def test_unexpected_exception_logs_only_correlation_id_and_safe_type(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = "postgresql://admin:private@db/historian SELECT token C:/private/key"

    with caplog.at_level(logging.ERROR):
        envelope = serialize_unexpected_error(
            RuntimeError(secret), logging.getLogger("historian.test")
        )
    body = envelope.model_dump(mode="json")
    correlation_id = body["error"]["details"]["correlation_id"]

    assert body["error"]["code"] == "internal_error"
    assert isinstance(correlation_id, str) and len(correlation_id) == 32
    assert correlation_id in caplog.text
    assert "RuntimeError" in caplog.text
    assert secret not in envelope.model_dump_json() + caplog.text


def test_response_size_accepts_exact_cap_and_rejects_one_utf8_byte_over() -> None:
    empty = PublicErrorEnvelope(
        error=PublicError(code="x", message="", retryable=False, details={})
    )
    overhead = len(empty.model_dump_json().encode("utf-8"))
    exact = PublicErrorEnvelope(
        error=PublicError(
            code="x",
            message="a" * (8_388_608 - overhead),
            retryable=False,
            details={},
        )
    )
    assert len(exact.model_dump_json().encode("utf-8")) == 8_388_608

    enforce_response_size(exact)
    with pytest.raises(ResponseTooLargeError) as caught:
        enforce_response_size(exact, max_bytes=8_388_607)

    assert len(serialize_error(caught.value).model_dump_json().encode("utf-8")) < 512


def test_response_size_counts_multibyte_utf8_not_python_characters() -> None:
    model = PublicErrorEnvelope(
        error=PublicError(code="x", message="coin-\u0111\u1ed3ng", retryable=False, details={})
    )
    byte_size = len(model.model_dump_json().encode("utf-8"))
    assert byte_size > len(model.model_dump_json())

    enforce_response_size(model, max_bytes=byte_size)
    with pytest.raises(ResponseTooLargeError):
        enforce_response_size(model, max_bytes=byte_size - 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method_name", "query"),
    [
        ("get_instruments", InstrumentListQuery()),
        ("get_latest_prices", LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT",))),
        ("get_trades", SeriesQuery(KEY, TimeRange(NOW, LATER), PageSpec())),
        ("get_candles", CandleQuery(KEY, TimeRange(NOW, LATER), PageSpec())),
        ("get_funding_history", SeriesQuery(KEY, TimeRange(NOW, LATER), PageSpec())),
        (
            "get_open_interest",
            OpenInterestQuery(KEY, TimeRange(NOW, LATER), PageSpec(), resolution_seconds=60),
        ),
        (
            "get_market_statistics",
            StatisticsQuery(
                KEY,
                TimeRange(NOW, LATER),
                PageSpec(),
                duration_code=DurationCode.PT1M,
            ),
        ),
        ("check_data_freshness", FreshnessQuery(KEY)),
        ("find_data_gaps", GapsQuery(KEY, TimeRange(NOW, LATER), PageSpec())),
    ],
)
async def test_market_data_service_delegates_each_operation_once_and_returns_public_page(
    method_name: str, query: object
) -> None:
    internal = cast(MarketQueryService, AsyncMock(spec=MarketQueryService))
    operation = cast(AsyncMock, getattr(internal, method_name))
    operation.return_value = QueryPage((), _meta())
    service = MarketDataService(internal)

    result = await getattr(service, method_name)(query)

    operation.assert_awaited_once_with(query)
    assert result.model_dump(mode="json")["data"] == []


@pytest.mark.asyncio
async def test_market_data_service_enforces_configured_cap_without_truncating() -> None:
    internal = cast(MarketQueryService, AsyncMock(spec=MarketQueryService))
    internal.get_market_statistics.return_value = QueryPage((_statistics(),), _meta())
    service = MarketDataService(internal, max_response_bytes=64)
    query = StatisticsQuery(KEY, TimeRange(NOW, LATER), PageSpec(), duration_code=DurationCode.PT1M)

    with pytest.raises(ResponseTooLargeError):
        await service.get_market_statistics(query)

    internal.get_market_statistics.assert_awaited_once_with(query)
