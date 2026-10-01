"""Focused Phase-08 MCP transport contract scaffolding."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast
from uuid import UUID

import httpx
import httpx2
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from historian.app import create_app
from historian.config import Settings
from historian.domain.errors import (
    CursorExpiredByRetentionError,
    DatabaseUnavailable,
    InvalidCursorError,
    LatestPriceNotFoundError,
    LatestPriceUnavailableError,
    NotFoundError,
    RangeNotRetainedError,
    ResponseTooLargeError,
    UnsupportedDurationError,
    UnsupportedIntervalError,
    UnsupportedResolutionError,
    UnsupportedSchemaVersionError,
    ValidationError,
)
from historian.domain.market import FeedType, MarketType
from historian.domain.query import CandleQuery, QueryCoverageState, SeriesQuery
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp
from historian.mcp.tools.market import _execute_query
from historian.runtime.models import StreamPhase
from historian.runtime.providers import ProviderRegistry
from historian.runtime.readiness import ReadinessRegistry
from historian.services.queries import MarketDataService
from historian.services.serialization import (
    PublicCandleRecord,
    PublicCoverageSummary,
    PublicFreshnessRecord,
    PublicFundingRecord,
    PublicGapRecord,
    PublicInstrumentRecord,
    PublicLatestPriceRecord,
    PublicMarketKey,
    PublicOpenInterestRecord,
    PublicPage,
    PublicQueryMeta,
    PublicStatisticsRecord,
    PublicTradeRecord,
)


def _settings() -> Settings:
    return Settings.model_validate(
        {
            "database_url": "postgresql://user:password@localhost/historian",
            "api_key": "secret",
            "provider_config_path": Path("providers.json"),
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
        }
    )


def _empty_page() -> PublicPage:  # type: ignore[type-arg]
    now = datetime(2026, 9, 28, tzinfo=UTC)
    return PublicPage(
        data=(),
        meta=PublicQueryMeta(
            as_of=now,
            snapshot_cutoff=now,
            snapshot_consistency="bounded_event_time",
            instrument=None,
            next_cursor=None,
            partial=False,
            coverage=PublicCoverageSummary(
                state=QueryCoverageState.COMPLETE,
                reason_codes=(),
            ),
            gaps=(),
            gaps_truncated=False,
            source_semantics={"sort": "exchange_market_type_symbol_asc"},
            raw_retained_from=None,
            statistics_retained_from=None,
        ),
    )


class _MCPService:
    def __init__(self) -> None:
        self.calls: list[object] = []

    async def get_instruments(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        self.calls.append(query)
        return _empty_page()

    async def get_latest_prices(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        self.calls.append(query)
        return _empty_page()

    async def get_trades(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        self.calls.append(query)
        return _empty_page()

    async def get_open_interest(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        self.calls.append(query)
        raise UnsupportedResolutionError(
            {
                "resolution_seconds": 30,
                "supported_resolution_seconds": "60,300",
                "secret": "database-password",
            }
        ) from RuntimeError("native database-password")


def _meta(*, instrument: bool = True) -> PublicQueryMeta:
    return PublicQueryMeta(
        as_of=datetime(2026, 9, 28, 1, tzinfo=UTC),
        snapshot_cutoff=datetime(2026, 9, 28, tzinfo=UTC),
        snapshot_consistency="bounded_event_time",
        instrument=(
            PublicMarketKey(exchange="binance", market_type="spot", symbol="BTCUSDT")
            if instrument
            else None
        ),
        next_cursor="signed-next-page",
        partial=True,
        coverage=PublicCoverageSummary(
            state=QueryCoverageState.PARTIAL,
            reason_codes=("sequence_gap",),
        ),
        gaps=(
            PublicGapRecord(
                gap_id=UUID(int=1),
                feed_type=FeedType.AGG_TRADE,
                start=datetime(2026, 9, 27, tzinfo=UTC),
                end=datetime(2026, 9, 27, 0, 1, tzinfo=UTC),
                first_sequence=None,
                last_sequence=9,
                status="detected",
                reason="sequence_gap",
            ),
        ),
        gaps_truncated=False,
        source_semantics={"membership_timestamp": "event_time", "fallback": False},
        raw_retained_from=datetime(2026, 9, 20, tzinfo=UTC),
        statistics_retained_from=None,
    )


def _parity_pages() -> dict[str, PublicPage]:  # type: ignore[type-arg]
    instant = datetime(2026, 9, 27, 0, 0, 30, tzinfo=UTC)
    pages: dict[str, PublicPage] = {  # type: ignore[type-arg]
        "get_instruments": PublicPage(
            data=(
                PublicInstrumentRecord(
                    exchange="binance",
                    market_type="spot",
                    symbol="BTCUSDT",
                    exchange_symbol="BTCUSDT",
                    base_asset="BTC",
                    quote_asset="USDT",
                    margin_asset=None,
                    contract_type=None,
                    contract_size=None,
                    status="TRADING",
                    price_precision=2,
                    quantity_precision=6,
                    tick_size="0.010000000000000000",
                    step_size="0.000001000000000000",
                    min_qty=None,
                    max_qty=None,
                    min_notional=None,
                    funding_interval_minutes=None,
                    onboard_time=None,
                    delivery_time=None,
                    metadata_observed_at=instant,
                ),
            ),
            meta=_meta(instrument=False),
        ),
        "get_latest_prices": PublicPage(
            data=(
                PublicLatestPriceRecord(
                    exchange="binance",
                    market_type="spot",
                    symbol="BTCUSDT",
                    price="123.450000000000000000",
                    price_time=instant,
                    source="agg_trade",
                    age_seconds=30,
                ),
            ),
            meta=_meta(instrument=False),
        ),
        "get_trades": PublicPage(
            data=(
                PublicTradeRecord(
                    event_time=instant,
                    native_aggregate_id=7,
                    first_native_trade_id=None,
                    last_native_trade_id=8,
                    price="123.450000000000000000",
                    quantity="0.100000000000000000",
                    quote_quantity="12.345000000000000000",
                    buyer_is_maker=False,
                    source="websocket",
                    received_time=instant + timedelta(milliseconds=1),
                ),
            ),
            meta=_meta(),
        ),
        "get_candles": PublicPage(
            data=(
                PublicCandleRecord(
                    interval_seconds=60,
                    open_time=instant,
                    close_time=instant + timedelta(seconds=60),
                    open="123",
                    high="124",
                    low="122",
                    close="123.45",
                    base_volume="10",
                    quote_volume=None,
                    trade_count=None,
                    taker_buy_base_volume=None,
                    taker_buy_quote_volume=None,
                    is_closed=True,
                    source="exchange_archive",
                    received_time=instant + timedelta(seconds=61),
                ),
            ),
            meta=_meta(),
        ),
        "get_funding_history": PublicPage(
            data=(
                PublicFundingRecord(
                    funding_time=instant,
                    funding_rate="0.000100000000000000",
                    mark_price=None,
                    index_price="123.400000000000000000",
                    funding_interval_minutes=None,
                    source="funding_rate_rest",
                    received_time=instant + timedelta(seconds=1),
                ),
            ),
            meta=_meta(),
        ),
        "get_open_interest": PublicPage(
            data=(
                PublicOpenInterestRecord(
                    resolution_seconds=300,
                    sample_time=instant,
                    open_interest="10.000000000000000000",
                    open_interest_value=None,
                    source="historical_rest",
                    received_time=instant + timedelta(seconds=1),
                ),
            ),
            meta=_meta(),
        ),
        "get_market_statistics": PublicPage(
            data=(
                PublicStatisticsRecord(
                    duration_code="PT1H",
                    start_time=instant,
                    end_time=instant + timedelta(hours=1),
                    feature_schema_version=1,
                    source_cutoff=instant + timedelta(hours=1),
                    computed_at=instant + timedelta(hours=1, seconds=1),
                    is_final=True,
                    features={"trades": {"vwap": "123.45"}},
                    coverage={"trades": {"complete": True}},
                ),
            ),
            meta=_meta(),
        ),
        "check_data_freshness": PublicPage(
            data=(
                PublicFreshnessRecord(
                    feed_type=FeedType.AGG_TRADE,
                    required_for_ready=True,
                    phase=StreamPhase.CURRENT.value,
                    source_watermark=instant,
                    committed_watermark=instant,
                    lag_seconds=30,
                    stale=False,
                    catchup_complete=True,
                    reason_codes=(),
                ),
            ),
            meta=_meta(),
        ),
        "find_data_gaps": PublicPage(
            data=_meta().gaps,
            meta=_meta(),
        ),
    }
    return pages


class _ParityService:
    def __init__(self) -> None:
        self.pages = _parity_pages()
        self.calls: list[str] = []
        self.error: BaseException | None = None

    async def _call(self, name: str, _query: object) -> PublicPage:  # type: ignore[type-arg]
        self.calls.append(name)
        if self.error is not None:
            raise self.error
        return self.pages[name]

    async def get_instruments(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        return await self._call("get_instruments", query)

    async def get_latest_prices(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        return await self._call("get_latest_prices", query)

    async def get_trades(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        return await self._call("get_trades", query)

    async def get_candles(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        assert isinstance(query, CandleQuery)
        page = await self._call("get_candles", query)
        record = page.data[0]
        assert isinstance(record, PublicCandleRecord)
        derived = query.interval_seconds in (300, 900)
        return page.model_copy(
            update={
                "data": (
                    record.model_copy(
                        update={
                            "interval_seconds": query.interval_seconds,
                            "close_time": record.open_time
                            + timedelta(seconds=query.interval_seconds),
                            "source": "derived_1m" if derived else record.source,
                        }
                    ),
                ),
                "meta": page.meta.model_copy(
                    update={
                        "source_semantics": {
                            "membership_timestamp": "open_time",
                            "interval_seconds": query.interval_seconds,
                            "source": "derived_1m" if derived else "stored_1m",
                        }
                    }
                ),
            }
        )

    async def get_funding_history(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        return await self._call("get_funding_history", query)

    async def get_open_interest(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        return await self._call("get_open_interest", query)

    async def get_market_statistics(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        return await self._call("get_market_statistics", query)

    async def check_data_freshness(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        return await self._call("check_data_freshness", query)

    async def find_data_gaps(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        return await self._call("find_data_gaps", query)


class _PagedTradeParityService(_ParityService):
    async def get_trades(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        assert isinstance(query, SeriesQuery)
        self.calls.append("get_trades")
        page = self.pages["get_trades"]
        first = page.data[0]
        assert isinstance(first, PublicTradeRecord)
        later = first.model_copy(update={"native_aggregate_id": first.native_aggregate_id + 1})
        has_cursor = query.page.cursor is None
        return page.model_copy(
            update={
                "data": (first if has_cursor else later,),
                "meta": page.meta.model_copy(
                    update={"next_cursor": "page-two" if has_cursor else None}
                ),
            }
        )


class _EmptyTradeParityService(_ParityService):
    async def get_trades(self, query: object) -> PublicPage:  # type: ignore[type-arg]
        del query
        self.calls.append("get_trades")
        return _empty_page()


PARITY_CASES = (
    (
        "get_instruments",
        "/v1/instruments?exchange=binance&market_type=spot&symbol=BTCUSDT",
        {"exchange": "binance", "market_type": "spot", "symbol": ["BTCUSDT"]},
    ),
    (
        "get_latest_prices",
        "/v1/prices/latest?exchange=binance&market_type=spot&symbol=BTCUSDT",
        {"exchange": "binance", "market_type": "spot", "symbol": ["BTCUSDT"]},
    ),
    (
        "get_trades",
        "/v1/trades?exchange=binance&market_type=spot&symbol=BTCUSDT"
        "&start=2026-09-27T00:00:00Z&end=2026-09-28T00:00:00Z",
        {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "start": "2026-09-27T00:00:00Z",
            "end": "2026-09-28T00:00:00Z",
        },
    ),
    (
        "get_candles",
        "/v1/candles?exchange=binance&market_type=spot&symbol=BTCUSDT"
        "&start=2026-09-27T00:00:00Z&end=2026-09-28T00:00:00Z",
        {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "start": "2026-09-27T00:00:00Z",
            "end": "2026-09-28T00:00:00Z",
        },
    ),
    (
        "get_candles",
        "/v1/candles?exchange=binance&market_type=spot&symbol=BTCUSDT"
        "&interval_seconds=300&start=2026-09-27T00:00:00Z&end=2026-09-28T00:00:00Z",
        {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "interval_seconds": 300,
            "start": "2026-09-27T00:00:00Z",
            "end": "2026-09-28T00:00:00Z",
        },
    ),
    (
        "get_candles",
        "/v1/candles?exchange=binance&market_type=spot&symbol=BTCUSDT"
        "&interval_seconds=900&start=2026-09-27T00:00:00Z&end=2026-09-28T00:00:00Z",
        {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "interval_seconds": 900,
            "start": "2026-09-27T00:00:00Z",
            "end": "2026-09-28T00:00:00Z",
        },
    ),
    (
        "get_funding_history",
        "/v1/funding?exchange=binance&market_type=spot&symbol=BTCUSDT"
        "&start=2026-09-27T00:00:00Z&end=2026-09-28T00:00:00Z",
        {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "start": "2026-09-27T00:00:00Z",
            "end": "2026-09-28T00:00:00Z",
        },
    ),
    (
        "get_open_interest",
        "/v1/open-interest?exchange=binance&market_type=spot&symbol=BTCUSDT"
        "&resolution_seconds=300&start=2026-09-27T00:00:00Z&end=2026-09-28T00:00:00Z",
        {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "resolution_seconds": 300,
            "start": "2026-09-27T00:00:00Z",
            "end": "2026-09-28T00:00:00Z",
        },
    ),
    (
        "get_market_statistics",
        "/v1/market-statistics?exchange=binance&market_type=spot&symbol=BTCUSDT"
        "&duration_code=PT1H&start=2026-09-27T00:00:00Z&end=2026-09-28T00:00:00Z",
        {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "duration_code": "PT1H",
            "start": "2026-09-27T00:00:00Z",
            "end": "2026-09-28T00:00:00Z",
        },
    ),
    (
        "check_data_freshness",
        "/v1/data/freshness?exchange=binance&market_type=spot&symbol=BTCUSDT",
        {"exchange": "binance", "market_type": "spot", "symbol": "BTCUSDT"},
    ),
    (
        "find_data_gaps",
        "/v1/data/gaps?exchange=binance&market_type=spot&symbol=BTCUSDT"
        "&start=2026-09-27T00:00:00Z&end=2026-09-28T00:00:00Z",
        {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "start": "2026-09-27T00:00:00Z",
            "end": "2026-09-28T00:00:00Z",
        },
    ),
)


def _error_payload_from_tool(result: object) -> dict[str, object]:
    content = result.content[0].text  # type: ignore[attr-defined,union-attr]
    return cast(dict[str, object], json.loads(content[content.index("{") :]))


@pytest.mark.asyncio
async def test_all_rest_mcp_success_pairs_have_identical_public_payloads() -> None:
    service = _ParityService()
    readiness = ReadinessRegistry(recovery_stable_seconds=0)
    app = create_app(
        settings=_settings(),
        provider_registry=ProviderRegistry(),
        market_data_service=cast(MarketDataService, service),
    )
    await app.state.readiness.evaluate(datetime(2026, 9, 28, tzinfo=UTC))
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            readiness,
            cast(MarketDataService, service),
        ),
        _settings(),
    )

    async with mounted.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as rest_client:
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=mounted.app),
                base_url="http://testserver",
            ) as mcp_http_client:
                async with streamable_http_client(
                    "http://testserver/", http_client=mcp_http_client
                ) as streams:
                    async with ClientSession(*streams) as mcp_client:
                        await mcp_client.initialize()
                        for operation, rest_url, arguments in PARITY_CASES:
                            rest = await rest_client.get(
                                rest_url,
                                headers={"Authorization": "Bearer secret"},
                            )
                            tool = await mcp_client.call_tool(operation, arguments)

                            assert rest.status_code == 200, (operation, rest.text)
                            assert tool.is_error is False, operation
                            rest_payload = rest.json()
                            mcp_payload = tool.structured_content
                            assert mcp_payload is not None
                            # The clock is deterministic here; compare every public meta field.
                            assert rest_payload == mcp_payload, operation

    assert service.calls == [
        operation for operation, _url, _arguments in PARITY_CASES for _ in range(2)
    ]


@pytest.mark.asyncio
async def test_equal_time_trade_pages_match_across_rest_and_mcp() -> None:
    service = _PagedTradeParityService()
    app = create_app(
        settings=_settings(),
        provider_registry=ProviderRegistry(),
        market_data_service=cast(MarketDataService, service),
    )
    await app.state.readiness.evaluate(datetime(2026, 9, 28, tzinfo=UTC))
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, service),
        ),
        _settings(),
    )
    first_url = PARITY_CASES[2][1] + "&limit=1"
    first_arguments = {**PARITY_CASES[2][2], "limit": 1}

    async with mounted.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as rest:
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=mounted.app), base_url="http://testserver"
            ) as mcp_http:
                async with streamable_http_client(
                    "http://testserver/", http_client=mcp_http
                ) as streams:
                    async with ClientSession(*streams) as mcp:
                        await mcp.initialize()
                        first_rest = await rest.get(
                            first_url, headers={"Authorization": "Bearer secret"}
                        )
                        first_mcp = await mcp.call_tool("get_trades", first_arguments)
                        assert first_rest.json() == first_mcp.structured_content
                        cursor = first_rest.json()["meta"]["next_cursor"]
                        assert cursor == "page-two"

                        second_rest = await rest.get(
                            PARITY_CASES[2][1] + f"&limit=1&cursor={cursor}",
                            headers={"Authorization": "Bearer secret"},
                        )
                        second_mcp = await mcp.call_tool(
                            "get_trades", {**first_arguments, "cursor": cursor}
                        )
                        assert second_rest.json() == second_mcp.structured_content
                        assert second_rest.json()["data"][0]["native_aggregate_id"] == 8
                        assert second_rest.json()["meta"]["next_cursor"] is None


@pytest.mark.asyncio
async def test_empty_trade_page_matches_across_rest_and_mcp() -> None:
    service = _EmptyTradeParityService()
    app = create_app(
        settings=_settings(),
        provider_registry=ProviderRegistry(),
        market_data_service=cast(MarketDataService, service),
    )
    await app.state.readiness.evaluate(datetime(2026, 9, 28, tzinfo=UTC))
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, service),
        ),
        _settings(),
    )
    async with mounted.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as rest:
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=mounted.app), base_url="http://testserver"
            ) as mcp_http:
                async with streamable_http_client(
                    "http://testserver/", http_client=mcp_http
                ) as streams:
                    async with ClientSession(*streams) as mcp:
                        await mcp.initialize()
                        rest_result = await rest.get(
                            PARITY_CASES[2][1],
                            headers={"Authorization": "Bearer secret"},
                        )
                        mcp_result = await mcp.call_tool("get_trades", PARITY_CASES[2][2])

    assert rest_result.status_code == 200
    assert rest_result.json() == mcp_result.structured_content
    assert rest_result.json()["data"] == []
    assert rest_result.json()["meta"]["coverage"]["state"] == "complete"


ERROR_CASES = (
    (ValidationError(), 422, "invalid_request"),
    (InvalidCursorError(), 422, "invalid_cursor"),
    (UnsupportedIntervalError(), 422, "unsupported_interval"),
    (UnsupportedResolutionError(), 422, "unsupported_resolution"),
    (UnsupportedDurationError(), 422, "unsupported_duration"),
    (UnsupportedSchemaVersionError(), 422, "unsupported_schema_version"),
    (CursorExpiredByRetentionError(), 410, "cursor_expired_by_retention"),
    (NotFoundError(), 404, "instrument_not_found"),
    (LatestPriceUnavailableError(), 503, "latest_price_unavailable"),
    (LatestPriceNotFoundError(), 404, "latest_price_not_found"),
    (RangeNotRetainedError(), 410, "range_not_retained"),
    (DatabaseUnavailable(), 503, "database_unavailable"),
    (ResponseTooLargeError({"max_response_bytes": 8_388_608}), 422, "response_too_large"),
)


@pytest.mark.asyncio
@pytest.mark.parametrize(("error", "status", "code"), ERROR_CASES)
async def test_rest_mcp_domain_errors_have_identical_safe_envelopes(
    error: BaseException, status: int, code: str
) -> None:
    service = _ParityService()
    service.error = error
    app = create_app(
        settings=_settings(),
        provider_registry=ProviderRegistry(),
        market_data_service=cast(MarketDataService, service),
    )
    await app.state.readiness.evaluate(datetime(2026, 9, 28, tzinfo=UTC))
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, service),
        ),
        _settings(),
    )
    rest_url = PARITY_CASES[2][1]
    arguments = PARITY_CASES[2][2]

    async with mounted.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://testserver",
        ) as rest_client:
            rest = await rest_client.get(
                rest_url,
                headers={"Authorization": "Bearer secret"},
            )
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=mounted.app, raise_app_exceptions=False),
            base_url="http://testserver",
        ) as mcp_http_client:
            async with streamable_http_client(
                "http://testserver/", http_client=mcp_http_client
            ) as streams:
                async with ClientSession(*streams) as mcp_client:
                    await mcp_client.initialize()
                    tool = await mcp_client.call_tool("get_trades", arguments)

    assert rest.status_code == status
    assert tool.is_error is True
    assert rest.json() == _error_payload_from_tool(tool)
    assert rest.json()["error"]["code"] == code


@pytest.mark.asyncio
async def test_rest_mcp_unexpected_failures_are_sanitized_and_equivalent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("historian.services.serialization.uuid4", lambda: UUID(int=42))
    service = _ParityService()
    service.error = RuntimeError("postgresql://admin:secret@private-host/historian")
    app = create_app(
        settings=_settings(),
        provider_registry=ProviderRegistry(),
        market_data_service=cast(MarketDataService, service),
    )
    await app.state.readiness.evaluate(datetime(2026, 9, 28, tzinfo=UTC))
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, service),
        ),
        _settings(),
    )

    async with mounted.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://testserver",
        ) as rest_client:
            rest = await rest_client.get(
                PARITY_CASES[2][1], headers={"Authorization": "Bearer secret"}
            )
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=mounted.app, raise_app_exceptions=False),
            base_url="http://testserver",
        ) as mcp_http_client:
            async with streamable_http_client(
                "http://testserver/", http_client=mcp_http_client
            ) as streams:
                async with ClientSession(*streams) as mcp_client:
                    await mcp_client.initialize()
                    tool = await mcp_client.call_tool("get_trades", PARITY_CASES[2][2])

    assert rest.status_code == 500
    assert tool.is_error is True
    rest_error = rest.json()["error"]
    mcp_error = _error_payload_from_tool(tool)["error"]
    assert rest_error == mcp_error
    assert rest_error["code"] == "internal_error"
    assert rest_error["retryable"] is False
    assert "private-host" not in rest.text
    assert "private-host" not in tool.content[0].text  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_mcp_query_wrapper_does_not_convert_cancellation_to_internal_error() -> None:
    async def cancelled() -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await _execute_query(cancelled)


@pytest.mark.asyncio
async def test_mcp_official_client_calls_structured_tool_once() -> None:
    service = _MCPService()
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 8),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, service),
        ),
        _settings(),
    )

    async with mounted.server.session_manager.run():
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=mounted.app),
            base_url="http://testserver",
        ) as client:
            async with streamable_http_client("http://testserver/", http_client=client) as streams:
                async with ClientSession(*streams) as session:
                    await session.initialize()
                    result = await session.call_tool(
                        "get_instruments",
                        {"exchange": "binance", "market_type": "spot", "symbol": ["BTCUSDT"]},
                    )

    assert result.is_error is False
    assert result.structured_content == _empty_page().model_dump(mode="json")
    assert len(service.calls) == 1


@pytest.mark.asyncio
async def test_mcp_domain_error_is_compact_public_json_without_exception_chain() -> None:
    service = _MCPService()
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 8),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, service),
        ),
        _settings(),
    )

    async with mounted.server.session_manager.run():
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=mounted.app),
            base_url="http://testserver",
        ) as client:
            async with streamable_http_client("http://testserver/", http_client=client) as streams:
                async with ClientSession(*streams) as session:
                    await session.initialize()
                    result = await session.call_tool(
                        "get_open_interest",
                        {
                            "exchange": "binance",
                            "market_type": MarketType.SPOT.value,
                            "symbol": "BTCUSDT",
                            "resolution_seconds": 30,
                            "start": "2026-09-27T00:00:00Z",
                            "end": "2026-09-28T00:00:00Z",
                        },
                    )

    assert result.is_error is True
    assert len(result.content) == 1
    public_json = result.content[0].text.split(": ", 1)[1]  # type: ignore[union-attr]
    payload = json.loads(public_json)
    assert payload == {
        "error": {
            "code": "unsupported_resolution",
            "message": "Requested open-interest resolution is not supported",
            "retryable": False,
            "details": {
                "resolution_seconds": 30,
                "supported_resolution_seconds": "60,300",
            },
        }
    }
    assert "database-password" not in result.content[0].text  # type: ignore[union-attr]
    assert len(service.calls) == 1


@pytest.mark.asyncio
async def test_mcp_command_validation_uses_same_safe_domain_error() -> None:
    service = _MCPService()
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 8),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, service),
        ),
        _settings(),
    )

    async with mounted.server.session_manager.run():
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=mounted.app),
            base_url="http://testserver",
        ) as client:
            async with streamable_http_client("http://testserver/", http_client=client) as streams:
                async with ClientSession(*streams) as session:
                    await session.initialize()
                    result = await session.call_tool(
                        "get_open_interest",
                        {
                            "exchange": "binance",
                            "market_type": MarketType.SPOT.value,
                            "symbol": "BTCUSDT",
                            "resolution_seconds": 60,
                            "start": "2026-09-28T00:00:00Z",
                            "end": "2026-09-27T00:00:00Z",
                        },
                    )

    assert result.is_error is True
    assert '"code":"invalid_request"' in result.content[0].text  # type: ignore[union-attr]
    assert service.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tool_name", "arguments"),
    (
        (
            "get_instruments",
            {"exchange": "binance", "market_type": "spot", "symbol": ["BTCUSDT,ETHUSDT"]},
        ),
        (
            "get_latest_prices",
            {
                "exchange": "binance",
                "market_type": "spot",
                "symbol": ["BTCUSDT,ETHUSDT"],
            },
        ),
        (
            "get_trades",
            {
                "exchange": "binance",
                "market_type": "spot",
                "symbol": "BTCUSDT,ETHUSDT",
                "start": "2026-09-27T00:00:00Z",
                "end": "2026-09-28T00:00:00Z",
            },
        ),
    ),
)
async def test_mcp_rejects_comma_encoded_symbols_before_facade(
    tool_name: str, arguments: dict[str, object]
) -> None:
    service = _MCPService()
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 8),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, service),
        ),
        _settings(),
    )

    async with mounted.server.session_manager.run():
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=mounted.app),
            base_url="http://testserver",
        ) as client:
            async with streamable_http_client("http://testserver/", http_client=client) as streams:
                async with ClientSession(*streams) as session:
                    await session.initialize()
                    result = await session.call_tool(tool_name, arguments)

    assert result.is_error is True
    content = result.content[0].text  # type: ignore[union-attr]
    assert '"code":"invalid_request"' in content
    assert "BTCUSDT" not in content
    assert service.calls == []
