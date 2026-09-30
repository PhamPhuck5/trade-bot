from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from uuid import UUID

import httpx
import httpx2
import pytest
from fastapi import FastAPI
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
    RangeLimitError,
    RawRetentionStateMissingError,
    ResponseTooLargeError,
    UnsupportedDurationError,
    UnsupportedIntervalError,
    UnsupportedResolutionError,
    UnsupportedSchemaVersionError,
)
from historian.domain.market import FeedType, MarketType
from historian.domain.query import (
    CandleQuery,
    CandleRecord,
    FreshnessQuery,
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
    SeriesQuery,
    StatisticsQuery,
    StatisticsRecord,
    TimeRange,
    TradeRecord,
)
from historian.domain.statistics import DurationCode
from historian.ingestion.base import StreamBinding
from historian.repositories.queries import QueryRepository, ResolvedInstrument
from historian.runtime.bindings import ResolvedBindingCatalog
from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.providers import ProviderRegistry, ProviderTransientError
from historian.runtime.readiness import ReadinessRegistry, StreamStateSnapshot
from historian.services.cursors import CursorCodec, encode_cursor_time, query_fingerprint
from historian.services.queries import MarketDataService, MarketQueryService
from historian.services.serialization import (
    PublicCoverageSummary,
    PublicPage,
    PublicQueryMeta,
)
from tests.helpers.runtime import FakeProvider

BASE = datetime(2026, 9, 1, tzinfo=UTC)


def _record() -> InstrumentRecord:
    return InstrumentRecord(
        exchange="binance",
        market_type=MarketType.SPOT,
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
        tick_size=Decimal("0.01"),
        step_size=Decimal("0.000001"),
        min_qty=None,
        max_qty=None,
        min_notional=None,
        funding_interval_minutes=None,
        onboard_time=None,
        delivery_time=None,
        metadata_observed_at=BASE,
    )


def _trade(minute: int, native_id: int) -> TradeRecord:
    instant = BASE + timedelta(minutes=minute)
    return TradeRecord(
        event_time=instant,
        native_aggregate_id=native_id,
        first_native_trade_id=None,
        last_native_trade_id=None,
        price=Decimal("100"),
        quantity=Decimal("1"),
        quote_quantity=Decimal("100"),
        buyer_is_maker=False,
        source="websocket",
        received_time=instant,
    )


def _candle(minute: int, close: str = "100") -> CandleRecord:
    instant = BASE + timedelta(minutes=minute)
    return CandleRecord(
        interval_seconds=60,
        open_time=instant,
        close_time=instant + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("101"),
        low=Decimal("99"),
        close=Decimal(close),
        base_volume=Decimal("1"),
        quote_volume=Decimal("100"),
        trade_count=1,
        taker_buy_base_volume=Decimal("0.5"),
        taker_buy_quote_volume=Decimal("50"),
        is_closed=True,
        source="exchange_archive",
        received_time=instant,
    )


def _gap(minute: int, identifier: int, reason: str) -> QueryGap:
    return QueryGap(
        gap_id=UUID(int=identifier),
        feed_type=FeedType.AGG_TRADE,
        start=BASE + timedelta(minutes=minute),
        end=BASE + timedelta(minutes=minute + 1),
        first_sequence=None,
        last_sequence=None,
        status=GapStatus.DETECTED,
        reason=reason,
    )


class FakeRepository:
    def __init__(self) -> None:
        self.now_values = [BASE + timedelta(hours=2)]
        self.database_now_calls = 0
        self.calls: list[tuple[str, tuple[object, ...], dict[str, object]]] = []
        self.retention_values: list[datetime | None] = [BASE]
        self.statistics_retention_values: list[datetime | None] = [None]
        self.trades = [_trade(1, 1), _trade(2, 2), _trade(3, 3)]
        self.candles: list[CandleRecord] = []
        self.funding: list[FundingRecord] = []
        self.open_interest: list[OpenInterestRecord] = []
        self.statistics: list[StatisticsRecord] = []
        self.gaps: list[QueryGap] = []
        self.instruments = [ResolvedInstrument(7, _record(), BASE - timedelta(days=1))]
        self.latest_prices: dict[int, LatestPriceRecord] = {}
        self.pending_archive_data_types: set[str] = set()
        self.series_read_count = 0

    async def database_now(self) -> datetime:
        value = self.now_values[min(self.database_now_calls, len(self.now_values) - 1)]
        self.database_now_calls += 1
        return value

    async def resolve_instrument(self, key: MarketKey) -> ResolvedInstrument | None:
        self.calls.append(("resolve", (key,), {}))
        return next(
            (
                item
                for item in self.instruments
                if (
                    item.record.exchange,
                    item.record.market_type,
                    item.record.symbol,
                )
                == (key.exchange, key.market_type, key.symbol)
            ),
            None,
        )

    async def list_instruments(
        self,
        query: InstrumentListQuery,
        cutoff: datetime,
        after_key: tuple[str, str, str] | None,
        fetch_limit: int,
    ) -> list[ResolvedInstrument]:
        self.calls.append(("instruments", (query, cutoff, after_key, fetch_limit), {}))
        rows = [
            item
            for item in self.instruments
            if item.created_at <= cutoff
            and (query.exchange is None or item.record.exchange == query.exchange)
            and (query.market_type is None or item.record.market_type is query.market_type)
            and (not query.symbols or item.record.symbol in query.symbols)
            and (query.status is None or item.record.status == query.status)
            and (
                after_key is None
                or (
                    item.record.exchange,
                    item.record.market_type.value,
                    item.record.symbol,
                )
                > after_key
            )
        ]
        rows.sort(
            key=lambda item: (
                item.record.exchange,
                item.record.market_type.value,
                item.record.symbol,
            )
        )
        return rows[:fetch_limit]

    async def latest_trade_prices(
        self, instruments: list[ResolvedInstrument], as_of: datetime
    ) -> dict[int, LatestPriceRecord]:
        self.calls.append(("latest", (tuple(instruments), as_of), {}))
        return {
            item.instrument_id: self.latest_prices[item.instrument_id]
            for item in instruments
            if item.instrument_id in self.latest_prices
        }

    async def raw_trade_retained_from(self, instrument_id: int) -> datetime | None:
        self.calls.append(("raw_retention", (instrument_id,), {}))
        return (
            self.retention_values.pop(0)
            if len(self.retention_values) > 1
            else self.retention_values[0]
        )

    async def statistics_retained_from(
        self, instrument_id: int, duration_code: DurationCode, feature_schema_version: int
    ) -> datetime | None:
        self.calls.append(
            ("statistics_retention", (instrument_id, duration_code, feature_schema_version), {})
        )
        values = self.statistics_retention_values
        return values.pop(0) if len(values) > 1 else values[0]

    async def archive_coverage_pending(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        *,
        data_types: tuple[str, ...],
    ) -> bool:
        self.calls.append(
            ("archive_coverage", (instrument_id, start, end), {"data_types": data_types})
        )
        return bool(self.pending_archive_data_types.intersection(data_types))

    async def read_trades(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: tuple[datetime, int] | None,
        fetch_limit: int,
    ) -> list[TradeRecord]:
        self.series_read_count += 1
        self.calls.append(("trades", (instrument_id, start, end, cutoff, after, fetch_limit), {}))
        return [
            row
            for row in self.trades
            if start <= row.event_time < end
            and row.event_time < cutoff
            and (after is None or (row.event_time, row.native_aggregate_id) > after)
        ][:fetch_limit]

    async def read_candles(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        interval_seconds: int,
        include_open: bool,
    ) -> list[CandleRecord]:
        self.series_read_count += 1
        self.calls.append(
            (
                "candles",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {"interval_seconds": interval_seconds, "include_open": include_open},
            )
        )
        return [
            row
            for row in self.candles
            if start <= row.open_time < end
            and row.open_time < cutoff
            and (after is None or row.open_time > after)
            and (include_open or row.is_closed)
        ][:fetch_limit]

    async def read_derived_candles(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        interval_seconds: int,
        include_open: bool,
    ) -> list[CandleRecord]:
        self.series_read_count += 1
        self.calls.append(
            (
                "derived_candles",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {"interval_seconds": interval_seconds, "include_open": include_open},
            )
        )
        return [
            row
            for row in self.candles
            if row.interval_seconds == interval_seconds
            and start <= row.open_time < end
            and row.open_time < cutoff
            and (after is None or row.open_time > after)
            and (include_open or row.is_closed)
        ][:fetch_limit]

    async def read_funding(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
    ) -> list[FundingRecord]:
        self.series_read_count += 1
        self.calls.append(("funding", (instrument_id, start, end, cutoff, after, fetch_limit), {}))
        return [
            row
            for row in self.funding
            if start <= row.funding_time < end
            and row.funding_time < cutoff
            and (after is None or row.funding_time > after)
        ][:fetch_limit]

    async def read_open_interest(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        resolution_seconds: int,
    ) -> list[OpenInterestRecord]:
        self.series_read_count += 1
        self.calls.append(
            (
                "open_interest",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {"resolution_seconds": resolution_seconds},
            )
        )
        return [
            row
            for row in self.open_interest
            if start <= row.sample_time < end
            and row.sample_time < cutoff
            and (after is None or row.sample_time > after)
            and row.resolution_seconds == resolution_seconds
        ][:fetch_limit]

    async def read_statistics(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        duration_code: DurationCode,
        feature_schema_version: int,
    ) -> list[StatisticsRecord]:
        self.series_read_count += 1
        self.calls.append(
            (
                "statistics",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {
                    "duration_code": duration_code,
                    "feature_schema_version": feature_schema_version,
                },
            )
        )
        return [
            row
            for row in self.statistics
            if start <= row.start_time < end
            and row.start_time < cutoff
            and (after is None or row.start_time > after)
            and row.duration_code is duration_code
            and row.feature_schema_version == feature_schema_version
        ][:fetch_limit]

    async def read_gaps(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: tuple[datetime, UUID] | None,
        fetch_limit: int,
        *,
        feed_types: tuple[FeedType, ...],
        statuses: tuple[GapStatus, ...],
    ) -> list[QueryGap]:
        self.calls.append(
            (
                "gaps",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {"feed_types": feed_types, "statuses": statuses},
            )
        )
        rows = [
            gap
            for gap in self.gaps
            if gap.start < end
            and gap.end > start
            and gap.start < cutoff
            and (not feed_types or gap.feed_type in feed_types)
            and (not statuses or gap.status in statuses)
            and (after is None or (gap.start, gap.gap_id or UUID(int=0)) > after)
        ]
        return sorted(rows, key=lambda gap: (gap.start, gap.gap_id or UUID(int=0)))[:fetch_limit]


class FakeReadiness:
    def __init__(self, snapshots: tuple[StreamStateSnapshot, ...]) -> None:
        self._snapshots = snapshots

    async def stream_snapshots(self) -> tuple[StreamStateSnapshot, ...]:
        return self._snapshots


def _binding(
    feed: FeedType,
    *,
    current: bool = True,
    watermark: datetime = BASE + timedelta(hours=2),
) -> tuple[StreamBinding, StreamStateSnapshot]:
    key = f"binance:spot:BTCUSDT:{feed.value}"
    requirement = StreamRequirement(key, "binance", False, 120, 30)
    binding = StreamBinding(requirement, 7, MarketType.SPOT, "BTCUSDT", feed)
    progress = StreamProgress(
        phase=StreamPhase.CURRENT if current else StreamPhase.CATCHING_UP,
        subscribed=True,
        first_valid_persisted=current,
        catchup_complete=current,
        source_watermark=watermark,
        committed_watermark=watermark if current else BASE,
        last_success_at=watermark,
        reason_code=None,
    )
    return binding, StreamStateSnapshot(key, requirement, progress)


def _service(
    repository: FakeRepository,
    *,
    feeds: tuple[FeedType, ...] = tuple(FeedType),
    current: bool = True,
    watermark: datetime = BASE + timedelta(hours=2),
    settings: object | None = None,
) -> MarketQueryService:
    pairs = [_binding(feed, current=current, watermark=watermark) for feed in feeds]
    configuration = settings or SimpleNamespace(
        query_default_limit=500,
        query_max_limit=5000,
        query_max_symbols=100,
        cursor_max_bytes=2048,
        query_candle_intervals_seconds=frozenset({60, 300, 900}),
        query_open_interest_resolutions_seconds=frozenset({60, 300}),
        query_statistics_durations=frozenset(DurationCode),
        query_statistics_schema_versions=frozenset({1}),
        query_max_gap_metadata=100,
    )
    return MarketQueryService(
        cast(QueryRepository, repository),
        CursorCodec(b"test-key"),
        cast(ReadinessRegistry, FakeReadiness(tuple(snapshot for _, snapshot in pairs))),
        {binding.requirement.stream_key: binding for binding, _ in pairs},
        cast(Settings, configuration),
    )


def _series(*, limit: int = 2, cursor: str | None = None) -> SeriesQuery:
    return SeriesQuery(
        MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
        TimeRange(BASE, BASE + timedelta(hours=3)),
        PageSpec(limit, cursor),
    )


def _transport_settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "database_url": "postgresql://user:password@localhost/historian",
        "api_key": "secret",
        "provider_config_path": Path("providers.json"),
        "mcp_allowed_hosts": ["testserver"],
        "readiness_recovery_stable_seconds": 0,
    }
    values.update(overrides)
    return Settings.model_validate(values)


def _transport_app(repository: FakeRepository, query_settings: Settings | None = None) -> FastAPI:
    settings = _transport_settings()
    queries = _service(repository, settings=query_settings or settings)
    service = MarketDataService(queries, max_response_bytes=settings.query_max_response_bytes)
    return create_app(
        settings=settings,
        provider_registry=ProviderRegistry(),
        market_data_service=service,
    )


def _mcp_error_payload(result: object) -> dict[str, object]:
    text = result.content[0].text  # type: ignore[attr-defined,union-attr]
    object_start = text.find("{")
    assert object_start >= 0, text
    return cast(dict[str, object], json.loads(text[object_start:]))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("route", "tool", "params", "arguments", "error_code", "settings_update"),
    (
        (
            "/v1/candles",
            "get_candles",
            {"interval_seconds": 90},
            {"interval_seconds": 90},
            "unsupported_interval",
            {},
        ),
        (
            "/v1/open-interest",
            "get_open_interest",
            {"resolution_seconds": 900},
            {"resolution_seconds": 900},
            "unsupported_resolution",
            {},
        ),
        (
            "/v1/market-statistics",
            "get_market_statistics",
            {"duration_code": "PT1H"},
            {"duration_code": "PT1H"},
            "unsupported_duration",
            {"query_statistics_durations": ["PT1M"]},
        ),
        (
            "/v1/market-statistics",
            "get_market_statistics",
            {"duration_code": "PT1M", "feature_schema_version": 2},
            {"duration_code": "PT1M", "feature_schema_version": 2},
            "unsupported_schema_version",
            {},
        ),
    ),
)
async def test_rest_and_official_mcp_reject_disabled_capabilities_before_repository_access(
    route: str,
    tool: str,
    params: dict[str, object],
    arguments: dict[str, object],
    error_code: str,
    settings_update: dict[str, object],
) -> None:
    repository = FakeRepository()
    restricted = _transport_settings(**settings_update)
    app = _transport_app(repository, restricted)
    await app.state.readiness.evaluate(BASE + timedelta(hours=2))
    key_params: dict[str, object] = {
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "start": BASE.isoformat().replace("+00:00", "Z"),
        "end": (BASE + timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
        **params,
    }
    tool_arguments = {
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "start": key_params["start"],
        "end": key_params["end"],
        **arguments,
    }

    async with app.state.mcp.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as rest:
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url="http://testserver",
                headers={"Authorization": "Bearer secret"},
            ) as mcp_http:
                async with streamable_http_client(
                    "http://testserver/mcp", http_client=mcp_http
                ) as streams:
                    async with ClientSession(*streams) as mcp:
                        await mcp.initialize()
                        response = await rest.get(
                            route, params=key_params, headers={"Authorization": "Bearer secret"}
                        )
                        result = await mcp.call_tool(tool, tool_arguments)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == error_code
    assert result.is_error is True
    assert _mcp_error_payload(result)["error"]["code"] == error_code
    assert repository.calls == []


@pytest.mark.asyncio
async def test_rest_and_official_mcp_latest_price_never_falls_back_to_candle() -> None:
    repository = FakeRepository()
    repository.candles = [_candle(1, "999")]
    # With no aggTrade binding, a closed candle cannot be a latest-price source.
    settings = _transport_settings()
    service = MarketDataService(
        _service(repository, feeds=(FeedType.CANDLE,), settings=settings),
        max_response_bytes=settings.query_max_response_bytes,
    )
    app = create_app(
        settings=settings,
        provider_registry=ProviderRegistry(),
        market_data_service=service,
    )
    await app.state.readiness.evaluate(BASE + timedelta(hours=2))
    parameters = {
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
    }

    async with app.state.mcp.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as rest:
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url="http://testserver",
                headers={"Authorization": "Bearer secret"},
            ) as mcp_http:
                async with streamable_http_client(
                    "http://testserver/mcp", http_client=mcp_http
                ) as streams:
                    async with ClientSession(*streams) as mcp:
                        await mcp.initialize()
                        response = await rest.get(
                            "/v1/prices/latest",
                            params=parameters,
                            headers={"Authorization": "Bearer secret"},
                        )
                        result = await mcp.call_tool(
                            "get_latest_prices", {**parameters, "symbol": ["BTCUSDT"]}
                        )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "latest_price_unavailable"
    assert result.is_error is True
    assert _mcp_error_payload(result)["error"]["code"] == "latest_price_unavailable"
    assert sum(call[0] == "latest" for call in repository.calls) == 2
    assert not any(call[0] == "candles" for call in repository.calls)


@pytest.mark.asyncio
async def test_rest_and_official_mcp_exact_unaligned_bounds_membership_and_empty_pages() -> None:
    repository = FakeRepository()
    before = BASE + timedelta(seconds=20)
    inside = BASE + timedelta(minutes=1)
    at_end = BASE + timedelta(minutes=2)
    repository.trades = [
        replace(_trade(1, 1), event_time=before),
        replace(_trade(1, 2), event_time=inside),
        replace(_trade(2, 3), event_time=at_end),
    ]
    repository.candles = [
        replace(_candle(1), open_time=before),
        _candle(1),
        replace(_candle(2), open_time=at_end),
    ]
    repository.funding = [
        FundingRecord(value, Decimal("0.001"), None, None, None, "rest", value)
        for value in (before, inside, at_end)
    ]
    repository.open_interest = [
        OpenInterestRecord(300, value, Decimal("10"), None, "rest", value)
        for value in (before, inside, at_end)
    ]
    repository.statistics = [
        StatisticsRecord(
            DurationCode.PT1M,
            value,
            value + timedelta(minutes=1),
            1,
            value + timedelta(minutes=1),
            value + timedelta(minutes=1),
            True,
            {"value": "1"},
            {"complete": True},
        )
        for value in (before, inside, at_end)
    ]
    app = _transport_app(repository)
    await app.state.readiness.evaluate(BASE + timedelta(hours=2))
    start = BASE + timedelta(seconds=30)
    end = at_end
    wire_start = start.isoformat().replace("+00:00", "Z")
    wire_end = end.isoformat().replace("+00:00", "Z")
    cases = (
        ("/v1/trades", "get_trades", {}, {}, "event_time"),
        (
            "/v1/candles",
            "get_candles",
            {"interval_seconds": 60},
            {"interval_seconds": 60},
            "open_time",
        ),
        ("/v1/funding", "get_funding_history", {}, {}, "funding_time"),
        (
            "/v1/open-interest",
            "get_open_interest",
            {"resolution_seconds": 300},
            {"resolution_seconds": 300},
            "sample_time",
        ),
        (
            "/v1/market-statistics",
            "get_market_statistics",
            {"duration_code": "PT1M"},
            {"duration_code": "PT1M"},
            "start_time",
        ),
    )
    calls_before = len(repository.calls)

    async with app.state.mcp.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as rest:
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url="http://testserver",
                headers={"Authorization": "Bearer secret"},
            ) as mcp_http:
                async with streamable_http_client(
                    "http://testserver/mcp", http_client=mcp_http
                ) as streams:
                    async with ClientSession(*streams) as mcp:
                        await mcp.initialize()
                        for route, tool, extra_params, extra_args, timestamp_name in cases:
                            common = {
                                "exchange": "binance",
                                "market_type": "spot",
                                "symbol": "BTCUSDT",
                                "start": wire_start,
                                "end": wire_end,
                            }
                            response = await rest.get(
                                route,
                                params={**common, **extra_params},
                                headers={"Authorization": "Bearer secret"},
                            )
                            result = await mcp.call_tool(tool, {**common, **extra_args})
                            assert response.status_code == 200
                            assert response.json() == result.structured_content
                            assert response.json()["data"][0][timestamp_name] == (
                                inside.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                            )

                        repository.trades = []
                        repository.funding = []
                        for route, tool in (
                            ("/v1/trades", "get_trades"),
                            ("/v1/funding", "get_funding_history"),
                        ):
                            common = {
                                "exchange": "binance",
                                "market_type": "spot",
                                "symbol": "BTCUSDT",
                                "start": wire_start,
                                "end": wire_end,
                            }
                            response = await rest.get(
                                route,
                                params=common,
                                headers={"Authorization": "Bearer secret"},
                            )
                            result = await mcp.call_tool(tool, common)
                            assert response.status_code == 200
                            assert response.json() == result.structured_content
                            assert response.json()["data"] == []
                            assert response.json()["meta"]["coverage"]["state"] == "complete"

    series_calls = repository.calls[calls_before:]
    for name in ("trades", "candles", "funding", "open_interest", "statistics"):
        matching = [call for call in series_calls if call[0] == name]
        assert len(matching) == (4 if name in {"trades", "funding"} else 2)
        assert all(call[1][1:3] == (start, end) for call in matching)


@pytest.mark.asyncio
async def test_rest_and_mcp_auth_readiness_reject_before_facade_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repository = FakeRepository()
    app = _transport_app(repository)
    facade_calls: list[str] = []
    service = app.state.market_data_service
    original_get_trades = service.get_trades

    async def observe_get_trades(query: SeriesQuery) -> object:
        facade_calls.append("get_trades")
        return await original_get_trades(query)

    monkeypatch.setattr(service, "get_trades", observe_get_trades)
    rest_payload = {
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "start": BASE.isoformat().replace("+00:00", "Z"),
        "end": (BASE + timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
    }
    mcp_payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "get_trades", "arguments": rest_payload},
    }

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as rest:
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app), base_url="http://testserver"
        ) as mcp:
            for authorization, expected_status in (
                (None, 401),
                ("Bearer wrong", 401),
                ("Bearer secret", 503),
            ):
                headers = {} if authorization is None else {"Authorization": authorization}
                response = await rest.get("/v1/trades", params=rest_payload, headers=headers)
                tool_response = await mcp.post("/mcp", json=mcp_payload, headers=headers)
                assert response.status_code == expected_status
                assert tool_response.status_code == expected_status
                assert response.json()["error"]["code"] == tool_response.json()["error"]["code"]
    assert facade_calls == []
    assert repository.calls == []


@pytest.mark.asyncio
async def test_trade_pagination_pins_cutoff_and_refreshes_as_of() -> None:
    repository = FakeRepository()
    repository.now_values = [BASE + timedelta(hours=1), BASE + timedelta(hours=1, seconds=5)]
    service = _service(repository)

    first = await service.get_trades(_series())
    second = await service.get_trades(_series(cursor=first.meta.next_cursor))

    assert [(row.event_time, row.native_aggregate_id) for row in first.data + second.data] == [
        (BASE + timedelta(minutes=1), 1),
        (BASE + timedelta(minutes=2), 2),
        (BASE + timedelta(minutes=3), 3),
    ]
    assert repository.database_now_calls == 2
    assert first.meta.snapshot_cutoff == second.meta.snapshot_cutoff == BASE + timedelta(hours=1)
    assert second.meta.as_of == BASE + timedelta(hours=1, seconds=5)
    assert first.meta.snapshot_consistency == "bounded_event_time"


@pytest.mark.asyncio
async def test_partial_retention_cursor_fingerprint_keeps_original_range() -> None:
    repository = FakeRepository()
    repository.retention_values = [BASE + timedelta(minutes=1)]
    codec = CursorCodec(b"test-key")
    service = _service(repository)
    query = _series(limit=1)

    page = await service.get_trades(query)
    expected = query_fingerprint(
        "trades",
        {
            "instrument_id": 7,
            "range": {
                "start": encode_cursor_time(query.time_range.start),
                "end": encode_cursor_time(query.time_range.end),
            },
            "membership_timestamp": "event_time",
            "sort": "event_time_native_id_asc",
        },
    )
    state = codec.decode(
        page.meta.next_cursor or "",
        expected_fingerprint=expected,
        tuple_schema=("time", "int"),
        last_time_bounds=query.time_range,
    )

    assert state.effective_start == BASE + timedelta(minutes=1)
    assert state.retention_boundary == BASE + timedelta(minutes=1)
    assert page.meta.raw_retained_from == BASE + timedelta(minutes=1)
    assert page.meta.gaps[0].start == query.time_range.start


@pytest.mark.asyncio
async def test_retention_advance_expires_cursor_before_series_reader() -> None:
    repository = FakeRepository()
    repository.retention_values = [BASE + timedelta(minutes=1), BASE + timedelta(minutes=2)]
    service = _service(repository)
    first = await service.get_trades(_series(limit=1))
    reads = repository.series_read_count

    with pytest.raises(CursorExpiredByRetentionError, match="cursor_expired_by_retention"):
        await service.get_trades(_series(limit=1, cursor=first.meta.next_cursor))

    assert repository.series_read_count == reads


@pytest.mark.asyncio
async def test_current_trade_stream_requires_authoritative_retention_state() -> None:
    repository = FakeRepository()
    repository.retention_values = [None]

    with pytest.raises(RawRetentionStateMissingError, match="raw_retention_state_missing"):
        await _service(repository).get_trades(_series())

    assert repository.series_read_count == 0


@pytest.mark.asyncio
async def test_unconfigured_feed_returns_unavailable_without_series_read() -> None:
    repository = FakeRepository()
    page = await _service(repository, feeds=(FeedType.CANDLE,)).get_trades(_series())

    assert page.data == ()
    assert page.meta.coverage.state is QueryCoverageState.UNAVAILABLE
    assert page.meta.coverage.reason_codes == ("feed_not_configured",)
    assert page.meta.partial is True
    assert repository.series_read_count == 0


@pytest.mark.asyncio
async def test_optional_feed_catching_up_returns_rows_with_partial_coverage() -> None:
    repository = FakeRepository()
    page = await _service(repository, current=False).get_trades(_series())

    assert page.data
    assert page.meta.coverage.state is QueryCoverageState.PARTIAL
    assert "feed_not_current" in page.meta.coverage.reason_codes
    assert "bootstrap_in_progress" in page.meta.coverage.reason_codes


@pytest.mark.asyncio
async def test_current_optional_feed_with_stale_watermark_is_partial_at_database_as_of() -> None:
    repository = FakeRepository()
    repository.now_values = [BASE + timedelta(hours=2)]
    service = _service(
        repository,
        feeds=(FeedType.AGG_TRADE,),
        watermark=BASE + timedelta(hours=1, minutes=57, seconds=29),
    )

    page = await service.get_trades(_series())

    assert page.data
    assert page.meta.as_of == BASE + timedelta(hours=2)
    assert page.meta.partial is True
    assert page.meta.coverage.state is QueryCoverageState.PARTIAL
    assert page.meta.coverage.reason_codes == ("feed_not_current",)


@pytest.mark.asyncio
async def test_series_gap_metadata_is_sorted_capped_and_marks_partial() -> None:
    repository = FakeRepository()
    repository.gaps = [
        _gap(3, 3, "third_gap"),
        _gap(1, 1, "first_gap"),
        _gap(2, 2, "second_gap"),
    ]
    settings = SimpleNamespace(
        query_candle_intervals_seconds=frozenset({60}),
        query_open_interest_resolutions_seconds=frozenset({60, 300}),
        query_statistics_durations=frozenset(DurationCode),
        query_statistics_schema_versions=frozenset({1}),
        query_max_gap_metadata=2,
    )

    page = await _service(repository, settings=settings).get_trades(_series(limit=5))

    assert [gap.reason for gap in page.meta.gaps] == ["first_gap", "second_gap"]
    assert page.meta.gaps_truncated is True
    assert page.meta.partial is True
    assert page.meta.coverage.reason_codes == ("first_gap", "second_gap", "third_gap")
    gap_call = next(call for call in repository.calls if call[0] == "gaps")
    assert gap_call[1][-1] == 3
    assert gap_call[2]["statuses"] == (
        GapStatus.DETECTED,
        GapStatus.QUEUED,
        GapStatus.REPAIRING,
        GapStatus.FAILED,
    )


@pytest.mark.asyncio
async def test_capability_validation_happens_before_repository_access() -> None:
    repository = FakeRepository()
    service = _service(repository)
    base = _series()

    with pytest.raises(UnsupportedIntervalError) as interval:
        await service.get_candles(CandleQuery(base.key, base.time_range, base.page, 90, False))
    with pytest.raises(UnsupportedResolutionError) as resolution:
        await service.get_open_interest(
            OpenInterestQuery(base.key, base.time_range, base.page, 900)
        )
    limited = SimpleNamespace(
        query_candle_intervals_seconds=frozenset({60}),
        query_open_interest_resolutions_seconds=frozenset({60, 300}),
        query_statistics_durations=frozenset({DurationCode.PT1M}),
        query_statistics_schema_versions=frozenset({1}),
        query_max_gap_metadata=100,
    )
    limited_service = _service(repository, settings=limited)
    with pytest.raises(UnsupportedDurationError) as duration:
        await limited_service.get_market_statistics(
            StatisticsQuery(base.key, base.time_range, base.page, DurationCode.PT1H, 1)
        )
    with pytest.raises(UnsupportedSchemaVersionError) as schema:
        await service.get_market_statistics(
            StatisticsQuery(base.key, base.time_range, base.page, DurationCode.PT1M, 2)
        )

    assert repository.calls == []
    assert interval.value.details == {
        "interval_seconds": 90,
        "supported_interval_seconds": "60,300,900",
    }
    assert resolution.value.details["supported_resolution_seconds"] == "60,300"
    assert duration.value.details["supported_duration_codes"] == "PT1M"
    assert schema.value.details["supported_schema_versions"] == "1"


@pytest.mark.asyncio
async def test_exact_series_methods_pass_requested_capabilities_and_semantics() -> None:
    repository = FakeRepository()
    service = _service(repository)
    base = _series(limit=5)

    candle = await service.get_candles(CandleQuery(base.key, base.time_range, base.page, 60, False))
    funding = await service.get_funding_history(base)
    oi = await service.get_open_interest(
        OpenInterestQuery(base.key, base.time_range, base.page, 300)
    )
    statistics = await service.get_market_statistics(
        StatisticsQuery(base.key, base.time_range, base.page, DurationCode.P1W, 1)
    )

    assert candle.meta.source_semantics["interval_seconds"] == 60
    assert candle.meta.source_semantics["open_rows_included"] is False
    assert funding.meta.source_semantics["estimates_included"] is False
    assert oi.meta.source_semantics["resolution_seconds"] == 300
    assert oi.meta.source_semantics["interpolated"] is False
    assert statistics.meta.source_semantics["duration_code"] == "P1W"
    calls = {name: kwargs for name, _, kwargs in repository.calls}
    assert calls["candles"] == {"interval_seconds": 60, "include_open": False}
    assert calls["open_interest"] == {"resolution_seconds": 300}
    assert calls["statistics"] == {
        "duration_code": DurationCode.P1W,
        "feature_schema_version": 1,
    }


@pytest.mark.asyncio
async def test_candle_service_dispatches_derived_intervals_and_isolates_cursor() -> None:
    repository = FakeRepository()
    repository.candles = [
        replace(_candle(0), interval_seconds=300, source="derived_1m"),
        replace(_candle(5), interval_seconds=300, source="derived_1m"),
    ]
    service = _service(repository)
    base = _series(limit=1)
    derived_query = CandleQuery(base.key, base.time_range, base.page, 300, True)

    first = await service.get_candles(derived_query)
    await service.get_candles(CandleQuery(base.key, base.time_range, PageSpec(5), 60, False))

    assert first.data[0].source == "derived_1m"
    assert first.meta.source_semantics["source"] == "derived_1m"
    assert first.meta.source_semantics["derived_from_interval_seconds"] == 60
    calls = {name: kwargs for name, _, kwargs in repository.calls}
    assert calls["derived_candles"] == {
        "interval_seconds": 300,
        "include_open": True,
    }
    assert calls["candles"] == {"interval_seconds": 60, "include_open": False}

    reads = repository.series_read_count
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        await service.get_candles(
            CandleQuery(
                base.key,
                base.time_range,
                PageSpec(1, first.meta.next_cursor),
                900,
                True,
            )
        )
    assert repository.series_read_count == reads


@pytest.mark.asyncio
async def test_unaligned_half_open_bounds_use_each_series_membership_timestamp_unchanged() -> None:
    repository = FakeRepository()
    inside = BASE + timedelta(minutes=1)
    before = BASE + timedelta(seconds=20)
    at_end = BASE + timedelta(minutes=2)
    repository.trades = [
        replace(_trade(1, 1), event_time=before),
        _trade(1, 2),
        _trade(2, 3),
    ]
    repository.candles = [
        replace(_candle(1), open_time=before),
        _candle(1),
        _candle(2),
    ]
    repository.funding = [
        FundingRecord(value, Decimal("0.001"), None, None, None, "rest", value)
        for value in (before, inside, at_end)
    ]
    repository.open_interest = [
        OpenInterestRecord(300, value, Decimal("10"), None, "rest", value)
        for value in (before, inside, at_end)
    ]
    repository.statistics = [
        StatisticsRecord(
            DurationCode.PT1M,
            value,
            value + timedelta(minutes=1),
            1,
            value + timedelta(minutes=1),
            value + timedelta(minutes=1),
            True,
            {"value": "1"},
            {"complete": True},
        )
        for value in (before, inside, at_end)
    ]
    bounds = TimeRange(BASE + timedelta(seconds=30), at_end)
    base = SeriesQuery(MarketKey("binance", MarketType.SPOT, "BTCUSDT"), bounds, PageSpec(10))
    service = _service(repository)

    trades = await service.get_trades(base)
    candles = await service.get_candles(CandleQuery(base.key, bounds, base.page, 60, False))
    funding = await service.get_funding_history(base)
    open_interest = await service.get_open_interest(
        OpenInterestQuery(base.key, bounds, base.page, 300)
    )
    statistics = await service.get_market_statistics(
        StatisticsQuery(base.key, bounds, base.page, DurationCode.PT1M, 1)
    )

    assert [row.event_time for row in trades.data] == [inside]
    assert [row.open_time for row in candles.data] == [inside]
    assert [row.funding_time for row in funding.data] == [inside]
    assert [row.sample_time for row in open_interest.data] == [inside]
    assert [row.start_time for row in statistics.data] == [inside]
    series_calls = [
        call
        for call in repository.calls
        if call[0] in {"trades", "candles", "funding", "open_interest", "statistics"}
    ]
    assert all(call[1][1:3] == (bounds.start, bounds.end) for call in series_calls)


@pytest.mark.asyncio
async def test_valid_empty_trade_and_funding_ranges_are_complete_pages() -> None:
    repository = FakeRepository()
    repository.trades = []
    repository.funding = []
    service = _service(repository)

    trade = await service.get_trades(_series())
    funding = await service.get_funding_history(_series())

    for page in (trade, funding):
        assert page.data == ()
        assert page.meta.coverage.state is QueryCoverageState.COMPLETE
        assert page.meta.partial is False


@pytest.mark.asyncio
async def test_pending_archive_marks_only_archive_backed_series_partial() -> None:
    repository = FakeRepository()
    repository.trades = []
    repository.candles = []
    repository.pending_archive_data_types = {"aggTrades"}
    service = _service(repository)

    trades = await service.get_trades(_series())
    candles = await service.get_candles(
        CandleQuery(
            _series().key,
            _series().time_range,
            _series().page,
            interval_seconds=60,
        )
    )

    assert trades.meta.coverage.state is QueryCoverageState.PARTIAL
    assert trades.meta.coverage.reason_codes == ("archive_bootstrap_pending",)
    assert candles.meta.coverage.state is QueryCoverageState.COMPLETE


@pytest.mark.asyncio
async def test_repair_between_pages_remains_bounded_event_time_not_snapshot() -> None:
    repository = FakeRepository()
    service = _service(repository)
    first = await service.get_trades(_series(limit=1))
    repository.trades.insert(1, _trade(1, 9))
    repository.trades.append(_trade(60, 99))

    second = await service.get_trades(_series(limit=3, cursor=first.meta.next_cursor))

    assert [row.native_aggregate_id for row in second.data] == [9, 2, 3]
    assert second.meta.snapshot_consistency == "bounded_event_time"
    assert all(row.event_time < second.meta.snapshot_cutoff for row in second.data)


@pytest.mark.asyncio
async def test_replaced_candle_between_pages_keeps_bounded_event_time_label() -> None:
    repository = FakeRepository()
    repository.candles = [_candle(1), _candle(2)]
    service = _service(repository)
    base = _series(limit=1)
    query = CandleQuery(base.key, base.time_range, base.page, 60, False)
    first = await service.get_candles(query)
    repository.candles[0] = replace(repository.candles[0], close=Decimal("105"))

    second = await service.get_candles(replace(query, page=PageSpec(1, first.meta.next_cursor)))

    assert first.data[0].close == Decimal("100")
    assert second.data[0].open_time == BASE + timedelta(minutes=2)
    assert second.meta.snapshot_consistency == "bounded_event_time"


def _instrument(
    instrument_id: int,
    symbol: str,
    *,
    exchange: str = "binance",
    market_type: MarketType = MarketType.SPOT,
    status: str = "TRADING",
    created_at: datetime = BASE - timedelta(days=1),
) -> ResolvedInstrument:
    return ResolvedInstrument(
        instrument_id,
        replace(
            _record(),
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            exchange_symbol=symbol,
            status=status,
            metadata_observed_at=BASE + timedelta(minutes=instrument_id),
        ),
        created_at,
    )


@pytest.mark.asyncio
async def test_instruments_filter_public_fields_and_page_by_natural_key() -> None:
    repository = FakeRepository()
    repository.now_values = [BASE, BASE + timedelta(hours=1)]
    repository.instruments = [
        _instrument(9, "ETHUSDT"),
        _instrument(8, "BTCUSDT"),
        _instrument(10, "BTCUSDT", market_type=MarketType.USD_M_PERPETUAL),
        _instrument(11, "SOLUSDT", status="BREAK"),
        _instrument(12, "XRPUSDT", created_at=BASE + timedelta(microseconds=1)),
    ]
    service = _service(repository)
    query = InstrumentListQuery(
        exchange=" BINANCE ",
        market_type=MarketType.SPOT,
        symbols=("xrpUSDT", "ethusdt", "BTCUSDT", "btcusdt"),
        status="TRADING",
        page=PageSpec(1),
    )

    first = await service.get_instruments(query)
    second = await service.get_instruments(replace(query, page=PageSpec(2, first.meta.next_cursor)))

    assert [row.symbol for row in first.data + second.data] == ["BTCUSDT", "ETHUSDT"]
    assert first.data[0].metadata_observed_at == BASE + timedelta(minutes=8)
    assert not hasattr(first.data[0], "metadata")
    assert first.meta.instrument is None
    assert first.meta.source_semantics == {
        "raw_exchange_metadata_included": False,
        "sort": "exchange_market_type_symbol_asc",
    }
    assert second.meta.snapshot_cutoff == BASE
    assert second.meta.as_of == BASE + timedelta(hours=1)
    assert second.meta.next_cursor is None


@pytest.mark.asyncio
async def test_instrument_cursor_rejects_changed_filters_and_empty_page_is_valid() -> None:
    repository = FakeRepository()
    repository.instruments = [_instrument(8, "BTCUSDT"), _instrument(9, "ETHUSDT")]
    service = _service(repository)
    first = await service.get_instruments(InstrumentListQuery(page=PageSpec(1)))

    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        await service.get_instruments(
            InstrumentListQuery(status="TRADING", page=PageSpec(1, first.meta.next_cursor))
        )

    empty = await service.get_instruments(InstrumentListQuery(symbols=("NONE",)))
    assert empty.data == ()
    assert empty.meta.coverage.state is QueryCoverageState.COMPLETE


def _latest(record: ResolvedInstrument, price_time: datetime) -> LatestPriceRecord:
    return LatestPriceRecord(
        record.record.exchange,
        record.record.market_type,
        record.record.symbol,
        Decimal("123.45"),
        price_time,
        "agg_trade",
        max(0, int(((BASE + timedelta(hours=2)) - price_time).total_seconds())),
    )


@pytest.mark.asyncio
async def test_latest_prices_are_agg_trade_only_atomic_and_keep_request_order() -> None:
    repository = FakeRepository()
    btc = _instrument(7, "BTCUSDT")
    eth = _instrument(8, "ETHUSDT")
    repository.instruments = [btc, eth]
    repository.latest_prices = {
        7: _latest(btc, BASE),
        8: _latest(eth, BASE + timedelta(seconds=1)),
    }
    repository.candles = [_candle(119, "999")]
    btc_binding, btc_snapshot = _binding(FeedType.AGG_TRADE)
    eth_requirement = StreamRequirement("binance:spot:ETHUSDT:agg_trade", "binance", False, 120, 30)
    eth_binding = StreamBinding(eth_requirement, 8, MarketType.SPOT, "ETHUSDT", FeedType.AGG_TRADE)
    eth_snapshot = StreamStateSnapshot(
        eth_requirement.stream_key, eth_requirement, btc_snapshot.progress
    )
    service = MarketQueryService(
        cast(QueryRepository, repository),
        CursorCodec(b"test-key"),
        cast(ReadinessRegistry, FakeReadiness((btc_snapshot, eth_snapshot))),
        {
            btc_binding.requirement.stream_key: btc_binding,
            eth_binding.requirement.stream_key: eth_binding,
        },
        cast(Settings, SimpleNamespace(query_max_gap_metadata=100)),
    )

    page = await service.get_latest_prices(
        LatestPricesQuery("binance", MarketType.SPOT, ("ETHUSDT", "BTCUSDT"))
    )

    assert [row.symbol for row in page.data] == ["ETHUSDT", "BTCUSDT"]
    assert all(row.source == "agg_trade" for row in page.data)
    assert not any(call[0] == "candles" for call in repository.calls)
    assert sum(call[0] == "latest" for call in repository.calls) == 1
    assert page.meta.next_cursor is None


@pytest.mark.asyncio
async def test_latest_rejects_unknown_or_missing_member_without_partial_batch() -> None:
    repository = FakeRepository()
    btc = _instrument(7, "BTCUSDT")
    eth = _instrument(8, "ETHUSDT")
    repository.instruments = [btc, eth]
    repository.latest_prices = {7: _latest(btc, BASE)}
    btc_binding, btc_snapshot = _binding(FeedType.AGG_TRADE)
    eth_requirement = StreamRequirement("binance:spot:ETHUSDT:agg_trade", "binance", False, 120, 30)
    eth_binding = StreamBinding(eth_requirement, 8, MarketType.SPOT, "ETHUSDT", FeedType.AGG_TRADE)
    eth_snapshot = StreamStateSnapshot(
        eth_requirement.stream_key, eth_requirement, btc_snapshot.progress
    )
    service = MarketQueryService(
        cast(QueryRepository, repository),
        CursorCodec(b"test-key"),
        cast(ReadinessRegistry, FakeReadiness((btc_snapshot, eth_snapshot))),
        {
            btc_binding.requirement.stream_key: btc_binding,
            eth_binding.requirement.stream_key: eth_binding,
        },
        cast(Settings, SimpleNamespace(query_max_gap_metadata=100)),
    )

    with pytest.raises(NotFoundError, match="instrument_not_found"):
        await service.get_latest_prices(
            LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT", "UNKNOWN"))
        )
    assert not any(call[0] == "latest" for call in repository.calls)

    with pytest.raises(LatestPriceNotFoundError, match="latest_price_not_found"):
        await service.get_latest_prices(
            LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT", "ETHUSDT"))
        )


@pytest.mark.asyncio
async def test_latest_missing_trade_distinguishes_noncurrent_and_retention_invariant() -> None:
    repository = FakeRepository()
    repository.instruments = [_instrument(7, "BTCUSDT")]
    repository.retention_values = [None]

    with pytest.raises(LatestPriceUnavailableError, match="latest_price_unavailable"):
        await _service(repository, current=False).get_latest_prices(
            LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT",))
        )

    with pytest.raises(RawRetentionStateMissingError, match="raw_retention_state_missing"):
        await _service(repository).get_latest_prices(
            LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT",))
        )


@pytest.mark.asyncio
async def test_latest_rejects_retained_price_when_agg_trade_feed_is_not_current() -> None:
    repository = FakeRepository()
    btc = _instrument(7, "BTCUSDT")
    repository.instruments = [btc]
    repository.latest_prices = {7: _latest(btc, BASE)}

    with pytest.raises(LatestPriceUnavailableError, match="latest_price_unavailable"):
        await _service(repository, current=False).get_latest_prices(
            LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT",))
        )


@pytest.mark.asyncio
async def test_runtime_query_limits_reject_before_repository_access() -> None:
    repository = FakeRepository()
    settings = SimpleNamespace(
        query_default_limit=1,
        query_max_limit=1,
        query_max_symbols=1,
        cursor_max_bytes=32,
        query_candle_intervals_seconds=frozenset({60}),
        query_open_interest_resolutions_seconds=frozenset({60, 300}),
        query_statistics_durations=frozenset(DurationCode),
        query_statistics_schema_versions=frozenset({1}),
        query_max_gap_metadata=100,
    )
    service = _service(repository, settings=settings)

    with pytest.raises(RangeLimitError, match="range_limit"):
        await service.get_trades(_series(limit=2))
    with pytest.raises(RangeLimitError, match="range_limit"):
        await service.get_latest_prices(
            LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT", "ETHUSDT"))
        )
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        await service.get_trades(_series(limit=1, cursor="x" * 33))

    assert repository.database_now_calls == 0
    assert repository.calls == []


@pytest.mark.asyncio
async def test_latest_future_timestamp_is_zero_age_and_partial() -> None:
    repository = FakeRepository()
    btc = _instrument(7, "BTCUSDT")
    repository.instruments = [btc]
    repository.latest_prices = {7: _latest(btc, BASE + timedelta(hours=3))}

    page = await _service(repository).get_latest_prices(
        LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT",))
    )

    assert page.data[0].age_seconds == 0
    assert page.meta.partial is True
    assert page.meta.coverage.reason_codes == ("source_time_ahead",)


@pytest.mark.asyncio
async def test_freshness_projects_only_public_instrument_stream_state() -> None:
    repository = FakeRepository()
    other_requirement = StreamRequirement("private:other", "secret-provider", True, 30, 5)
    other_binding = StreamBinding(
        other_requirement, 99, MarketType.SPOT, "OTHER", FeedType.AGG_TRADE
    )
    other_progress = StreamProgress(
        StreamPhase.FAILED, False, False, False, None, None, None, "upstream-secret"
    )
    candle_binding, candle_snapshot = _binding(
        FeedType.CANDLE, watermark=BASE + timedelta(hours=1, minutes=59, seconds=58)
    )
    trade_binding, trade_snapshot = _binding(FeedType.AGG_TRADE)
    service = MarketQueryService(
        cast(QueryRepository, repository),
        CursorCodec(b"test-key"),
        cast(
            ReadinessRegistry,
            FakeReadiness(
                (
                    StreamStateSnapshot("private:other", other_requirement, other_progress),
                    candle_snapshot,
                    trade_snapshot,
                )
            ),
        ),
        {
            candle_binding.requirement.stream_key: candle_binding,
            trade_binding.requirement.stream_key: trade_binding,
            other_binding.requirement.stream_key: other_binding,
        },
        cast(Settings, SimpleNamespace(query_max_gap_metadata=100)),
    )

    page = await service.check_data_freshness(
        FreshnessQuery(MarketKey("binance", MarketType.SPOT, "BTCUSDT"))
    )

    assert [row.feed_type for row in page.data] == [FeedType.AGG_TRADE, FeedType.CANDLE]
    assert page.data[0].required_for_ready is False
    assert page.data[0].phase == StreamPhase.CURRENT.value
    assert page.data[0].source_watermark == BASE + timedelta(hours=2)
    assert page.data[0].committed_watermark == BASE + timedelta(hours=2)
    assert page.data[0].catchup_complete is True
    assert page.data[0].reason_codes == ()
    assert page.data[1].lag_seconds == 2
    assert page.data[1].stale is False
    assert page.meta.instrument == MarketKey("binance", MarketType.SPOT, "BTCUSDT")
    assert page.meta.source_semantics == {
        "runtime_registry": True,
        "internal_stream_keys_included": False,
    }
    assert all(
        not hasattr(row, "provider_id") and not hasattr(row, "stream_key") for row in page.data
    )


@pytest.mark.asyncio
async def test_freshness_without_watermark_is_stale_with_sanitized_reason() -> None:
    repository = FakeRepository()
    requirement = StreamRequirement("private-key", "private-provider", True, 30, 5)
    binding = StreamBinding(requirement, 7, MarketType.SPOT, "BTCUSDT", FeedType.AGG_TRADE)
    progress = StreamProgress(
        StreamPhase.CONNECTING,
        False,
        False,
        False,
        None,
        None,
        None,
        "raw-upstream-exception",
    )
    service = MarketQueryService(
        cast(QueryRepository, repository),
        CursorCodec(b"test-key"),
        cast(
            ReadinessRegistry,
            FakeReadiness((StreamStateSnapshot("private-key", requirement, progress),)),
        ),
        {"private-key": binding},
        cast(Settings, SimpleNamespace(query_max_gap_metadata=100)),
    )

    page = await service.check_data_freshness(
        FreshnessQuery(MarketKey("binance", MarketType.SPOT, "BTCUSDT"))
    )

    assert page.data[0].lag_seconds is None
    assert page.data[0].stale is True
    assert page.data[0].reason_codes == ("diagnostic_redacted",)


@pytest.mark.asyncio
async def test_durable_gaps_overlap_filter_keyset_and_do_not_duplicate_meta() -> None:
    repository = FakeRepository()
    start = BASE + timedelta(minutes=10)
    end = BASE + timedelta(minutes=20)
    repository.gaps = [
        replace(_gap(9, 2, "overlap-left"), end=start),
        replace(_gap(10, 3, "first"), end=start + timedelta(minutes=2)),
        replace(_gap(10, 4, "second"), end=start + timedelta(minutes=3)),
        replace(_gap(20, 5, "touch-right"), end=end + timedelta(minutes=1)),
        replace(
            _gap(11, 6, "resolved"),
            end=start + timedelta(minutes=4),
            status=GapStatus.RESOLVED,
        ),
    ]
    service = _service(repository)
    query = GapsQuery(
        MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
        TimeRange(start, end),
        PageSpec(1),
        (FeedType.AGG_TRADE, FeedType.AGG_TRADE),
        (GapStatus.DETECTED, GapStatus.DETECTED),
    )

    first = await service.find_data_gaps(query)
    second = await service.find_data_gaps(replace(query, page=PageSpec(2, first.meta.next_cursor)))

    assert [gap.reason for gap in first.data + second.data] == ["first", "second"]
    assert first.meta.gaps == ()
    assert first.meta.gaps_truncated is False
    assert first.meta.coverage.state is QueryCoverageState.COMPLETE
    assert first.meta.partial is False
    assert first.meta.source_semantics == {
        "durable_gap_rows": True,
        "synthetic_gaps_in_meta": True,
        "sort": "gap_start_id_asc",
    }

    all_statuses = await service.find_data_gaps(replace(query, statuses=(), page=PageSpec(10)))
    assert [gap.reason for gap in all_statuses.data] == ["first", "second", "resolved"]


@pytest.mark.asyncio
async def test_gap_cursor_rejects_changed_filters() -> None:
    repository = FakeRepository()
    repository.gaps = [_gap(1, 1, "one"), _gap(2, 2, "two")]
    service = _service(repository)
    query = GapsQuery(
        MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
        TimeRange(BASE, BASE + timedelta(hours=1)),
        PageSpec(1),
    )
    first = await service.find_data_gaps(query)

    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        await service.find_data_gaps(
            replace(
                query,
                statuses=(GapStatus.RESOLVED,),
                page=PageSpec(1, first.meta.next_cursor),
            )
        )


class RouteServiceSpy:
    def __init__(self) -> None:
        self.calls: list[tuple[str, object]] = []
        self.error: BaseException | None = None

    async def _call(self, name: str, query: object) -> PublicPage[object]:
        self.calls.append((name, query))
        if self.error is not None:
            raise self.error
        return cast(PublicPage[object], _empty_public_page())

    async def get_instruments(self, query: InstrumentListQuery) -> PublicPage[object]:
        return await self._call("get_instruments", query)

    async def get_latest_prices(self, query: LatestPricesQuery) -> PublicPage[object]:
        return await self._call("get_latest_prices", query)

    async def get_trades(self, query: SeriesQuery) -> PublicPage[object]:
        return await self._call("get_trades", query)

    async def get_candles(self, query: CandleQuery) -> PublicPage[object]:
        return await self._call("get_candles", query)

    async def get_funding_history(self, query: SeriesQuery) -> PublicPage[object]:
        return await self._call("get_funding_history", query)

    async def get_open_interest(self, query: OpenInterestQuery) -> PublicPage[object]:
        return await self._call("get_open_interest", query)

    async def get_market_statistics(self, query: StatisticsQuery) -> PublicPage[object]:
        return await self._call("get_market_statistics", query)

    async def check_data_freshness(self, query: FreshnessQuery) -> PublicPage[object]:
        return await self._call("check_data_freshness", query)

    async def find_data_gaps(self, query: GapsQuery) -> PublicPage[object]:
        return await self._call("find_data_gaps", query)


def _empty_public_page() -> PublicPage[object]:
    return PublicPage[object](
        data=(),
        meta=PublicQueryMeta(
            as_of=BASE,
            snapshot_cutoff=BASE,
            snapshot_consistency="bounded_event_time",
            instrument=None,
            next_cursor=None,
            partial=False,
            coverage=PublicCoverageSummary(state=QueryCoverageState.COMPLETE, reason_codes=()),
            gaps=(),
            gaps_truncated=False,
            source_semantics={},
            raw_retained_from=None,
            statistics_retained_from=None,
        ),
    )


def _route_app(service: object, **settings_overrides: object) -> FastAPI:
    values: dict[str, object] = {
        "database_url": "postgresql://u:p@localhost/db",
        "api_key": "route-secret",
        "provider_config_path": __file__,
        "mcp_allowed_hosts": ["testserver"],
        "readiness_recovery_stable_seconds": 0,
    }
    values.update(settings_overrides)
    settings = Settings.model_validate(values)
    return create_app(
        settings=settings,
        provider_registry=ProviderRegistry(),
        market_data_service=cast(MarketDataService, service),
    )


async def _ready_route_app(service: object, **settings_overrides: object) -> FastAPI:
    app = _route_app(service, **settings_overrides)
    await app.state.readiness.evaluate(BASE)
    return app


AUTH = {"Authorization": "Bearer route-secret"}
SERIES_RANGE = "start=2026-09-01T00%3A00%3A00Z&end=2026-09-01T01%3A00%3A00Z"
KEY = "exchange=binance&market_type=spot&symbol=BTCUSDT"
ROUTE_CASES = (
    ("get_instruments", "/v1/instruments?symbol=ETHUSDT&symbol=BTCUSDT&limit=2"),
    ("get_latest_prices", "/v1/prices/latest?exchange=binance&market_type=spot&symbol=BTCUSDT"),
    ("get_trades", f"/v1/trades?{KEY}&{SERIES_RANGE}"),
    ("get_candles", f"/v1/candles?{KEY}&{SERIES_RANGE}"),
    ("get_funding_history", f"/v1/funding?{KEY}&{SERIES_RANGE}"),
    (
        "get_open_interest",
        f"/v1/open-interest?{KEY}&resolution_seconds=300&{SERIES_RANGE}",
    ),
    (
        "get_market_statistics",
        f"/v1/market-statistics?{KEY}&duration_code=PT1H&{SERIES_RANGE}",
    ),
    ("check_data_freshness", f"/v1/data/freshness?{KEY}"),
    (
        "find_data_gaps",
        f"/v1/data/gaps?{KEY}&{SERIES_RANGE}&feed_type=candle&feed_type=agg_trade"
        "&status=failed&status=detected",
    ),
)


@pytest.mark.asyncio
async def test_rest_discovery_exposes_exact_phase_9_routes_and_models() -> None:
    app = await _ready_route_app(RouteServiceSpy())
    schema = app.openapi()
    paths = {
        path: tuple(sorted(operation.upper() for operation in operations))
        for path, operations in schema["paths"].items()
        if path.startswith("/v1/")
    }

    assert paths == {
        "/v1/candles": ("GET",),
        "/v1/data/freshness": ("GET",),
        "/v1/data/gaps": ("GET",),
        "/v1/datasets/exports": ("POST",),
        "/v1/datasets/exports/profiles/training-full-v1": ("POST",),
        "/v1/datasets/exports/{export_id}": ("GET",),
        "/v1/datasets/exports/{export_id}/artifacts/{artifact_id}": ("GET",),
        "/v1/datasets/exports/{export_id}/manifest": ("GET",),
        "/v1/funding": ("GET",),
        "/v1/instruments": ("GET",),
        "/v1/market-statistics": ("GET",),
        "/v1/open-interest": ("GET",),
        "/v1/prices/latest": ("GET",),
        "/v1/trades": ("GET",),
    }
    assert all(not path.endswith("/") for path in paths)
    assert sum(path.startswith("/v1/datasets") for path in schema["paths"]) == 5
    assert app.state.export_service._capabilities.candle_intervals_seconds == frozenset({60})
    assert "PublicQueryMeta" in schema["components"]["schemas"]


@pytest.mark.asyncio
@pytest.mark.parametrize(("method", "url"), ROUTE_CASES)
async def test_rest_routes_call_shared_facade_once(method: str, url: str) -> None:
    service = RouteServiceSpy()
    app = await _ready_route_app(service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.get(url, headers=AUTH)

    assert response.status_code == 200
    assert [name for name, _ in service.calls] == [method]
    assert response.json()["meta"]["as_of"] == "2026-09-01T00:00:00.000000Z"


@pytest.mark.asyncio
async def test_rest_uses_configured_default_page_limit_when_limit_is_omitted() -> None:
    service = RouteServiceSpy()
    app = await _ready_route_app(service, query_default_limit=7)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.get(ROUTE_CASES[2][1], headers=AUTH)

    assert response.status_code == 200
    query = cast(SeriesQuery, service.calls[0][1])
    assert query.page.limit == 7


@pytest.mark.asyncio
async def test_rest_query_models_normalize_repeated_keys_and_hyphenated_routes() -> None:
    service = RouteServiceSpy()
    app = await _ready_route_app(service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        instruments = await client.get(
            "/v1/instruments?exchange=%20BINANCE%20&market_type=spot"
            "&symbol=ethusdt&symbol=BTCUSDT&status=TRADING&limit=2",
            headers=AUTH,
        )
        await client.get(ROUTE_CASES[-1][1], headers=AUTH)

    assert instruments.status_code == 200
    instrument_query = cast(InstrumentListQuery, service.calls[0][1])
    assert instrument_query.exchange == "binance"
    assert instrument_query.symbols == ("BTCUSDT", "ETHUSDT")
    gap_query = cast(GapsQuery, service.calls[1][1])
    assert gap_query.feed_types == (FeedType.AGG_TRADE, FeedType.CANDLE)
    assert gap_query.statuses == (GapStatus.DETECTED, GapStatus.FAILED)


@pytest.mark.asyncio
@pytest.mark.parametrize(("_method", "url"), ROUTE_CASES)
async def test_rest_authentication_and_readiness_precede_route_validation(
    _method: str, url: str
) -> None:
    service = RouteServiceSpy()
    app = _route_app(service)
    path = url.split("?", 1)[0]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        unauthorized = await client.get(path)
        unready = await client.get(path, headers=AUTH)

    assert unauthorized.status_code == 401
    assert unauthorized.json() == {
        "error": {
            "code": "authentication_failed",
            "message": "Authentication failed",
            "retryable": False,
            "details": {},
        }
    }
    assert "Retry-After" not in unauthorized.headers
    assert unready.status_code == 503
    assert unready.headers["Retry-After"] == "5"
    assert unready.json() == {
        "error": {
            "code": "historian_not_ready",
            "message": "Historian data is not ready",
            "retryable": True,
            "details": {},
        }
    }
    assert service.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url",
    (
        f"/v1/trades?{KEY}&{SERIES_RANGE}&unexpected=1",
        f"/v1/trades?{KEY}&start=2026-09-01T00%3A00%3A00&end=2026-09-01T01%3A00%3A00Z",
        f"/v1/open-interest?{KEY}&resolution_seconds=0&{SERIES_RANGE}",
        "/v1/prices/latest?exchange=binance&market_type=spot",
        f"/v1/candles?{KEY}&interval_seconds=60&interval_seconds=300&{SERIES_RANGE}",
        "/v1/instruments?status=TRADING&status=BREAK",
        "/v1/instruments?symbol=BTCUSDT,ETHUSDT",
        "/v1/prices/latest?exchange=binance&market_type=spot&symbol=BTCUSDT,ETHUSDT",
        f"/v1/trades?exchange=binance&market_type=spot&symbol=BTCUSDT,ETHUSDT&{SERIES_RANGE}",
    ),
)
async def test_rest_request_validation_is_normalized_before_service(url: str) -> None:
    service = RouteServiceSpy()
    app = await _ready_route_app(service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.get(url, headers=AUTH)

    assert response.status_code == 422
    assert response.json()["error"] == {
        "code": "invalid_request",
        "message": "Request is invalid",
        "retryable": False,
        "details": {},
    }
    assert "Retry-After" not in response.headers
    assert service.calls == []


@pytest.mark.asyncio
async def test_rest_get_rejects_request_body_before_service() -> None:
    service = RouteServiceSpy()
    app = await _ready_route_app(service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.request(
            "GET",
            "/v1/instruments",
            headers=AUTH,
            json={"exchange": "binance"},
        )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_request"
    assert service.calls == []


@pytest.mark.asyncio
async def test_rest_get_rejects_unframed_asgi_body_before_service() -> None:
    service = RouteServiceSpy()
    app = await _ready_route_app(service)
    requests = [{"type": "http.request", "body": b"{}", "more_body": False}]
    responses: list[dict[str, object]] = []

    async def receive() -> dict[str, object]:
        return requests.pop(0)

    async def send(message: dict[str, object]) -> None:
        responses.append(message)

    await app(
        {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/v1/instruments",
            "raw_path": b"/v1/instruments",
            "query_string": b"",
            "headers": [(b"authorization", b"Bearer route-secret")],
            "client": ("127.0.0.1", 1),
            "server": ("testserver", 80),
            "root_path": "",
        },
        receive,  # type: ignore[arg-type]
        send,  # type: ignore[arg-type]
    )

    start_message = next(
        message for message in responses if message["type"] == "http.response.start"
    )
    assert start_message["status"] == 422
    assert service.calls == []


@pytest.mark.asyncio
async def test_rest_maps_domain_and_unexpected_errors_without_leaking_text() -> None:
    service = RouteServiceSpy()
    app = await _ready_route_app(service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
        base_url="http://testserver",
    ) as client:
        service.error = NotFoundError()
        missing = await client.get(ROUTE_CASES[2][1], headers=AUTH)
        service.error = RuntimeError("private database detail")
        failed = await client.get(ROUTE_CASES[2][1], headers=AUTH)

    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "instrument_not_found"
    assert failed.status_code == 500
    assert failed.json()["error"]["code"] == "internal_error"
    assert "private database detail" not in failed.text


@pytest.mark.asyncio
async def test_unexpected_rest_error_does_not_escape_to_server_logger(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = "postgresql://admin:sentinel-secret@private-host/historian"
    service = RouteServiceSpy()
    service.error = RuntimeError(secret)
    app = await _ready_route_app(service)
    responses: list[dict[str, object]] = []
    requests = [{"type": "http.request", "body": b"", "more_body": False}]

    async def receive() -> dict[str, object]:
        return requests.pop(0)

    async def send(message: dict[str, object]) -> None:
        responses.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/v1/trades",
        "raw_path": b"/v1/trades",
        "query_string": f"{KEY}&{SERIES_RANGE}".encode(),
        "headers": [(b"authorization", b"Bearer route-secret")],
        "client": ("127.0.0.1", 1),
        "server": ("testserver", 80),
        "root_path": "",
    }

    with caplog.at_level(logging.ERROR, logger="uvicorn.error"):
        try:
            await app(scope, receive, send)  # type: ignore[arg-type]
        except BaseException as error:
            logging.getLogger("uvicorn.error").error(
                "Exception in ASGI application", exc_info=error
            )

    start = next(message for message in responses if message["type"] == "http.response.start")
    assert start["status"] == 500
    assert secret not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "status", "code", "retryable"),
    (
        (DatabaseUnavailable(), 503, "database_unavailable", True),
        (LatestPriceUnavailableError(), 503, "latest_price_unavailable", True),
        (LatestPriceNotFoundError(), 404, "latest_price_not_found", False),
        (ResponseTooLargeError({"max_response_bytes": 1}), 422, "response_too_large", False),
    ),
)
async def test_rest_maps_stable_transport_errors_without_retry_after(
    error: BaseException, status: int, code: str, retryable: bool
) -> None:
    service = RouteServiceSpy()
    service.error = error
    app = await _ready_route_app(service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.get(ROUTE_CASES[2][1], headers=AUTH)

    assert response.status_code == status
    assert response.json()["error"]["code"] == code
    assert response.json()["error"]["retryable"] is retryable
    assert "Retry-After" not in response.headers


@pytest.mark.asyncio
async def test_rest_real_facade_serializes_decimal_time_cursor_and_partial_retention() -> None:
    repository = FakeRepository()
    repository.retention_values = [BASE + timedelta(minutes=1)]
    service = MarketDataService(_service(repository))
    app = await _ready_route_app(service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.get(f"/v1/trades?{KEY}&{SERIES_RANGE}&limit=1", headers=AUTH)

    payload = response.json()
    assert response.status_code == 200
    assert payload["data"][0]["price"] == "100"
    assert payload["data"][0]["event_time"] == "2026-09-01T00:01:00.000000Z"
    assert payload["meta"]["next_cursor"] is not None
    assert payload["meta"]["partial"] is True
    assert payload["meta"]["coverage"] == {
        "state": "partial",
        "reason_codes": ["raw_trade_eol"],
    }
    assert payload["meta"]["raw_retained_from"] == "2026-09-01T00:01:00.000000Z"


@pytest.mark.asyncio
async def test_rest_real_facade_maps_eol_capability_latest_and_size_boundaries() -> None:
    class UnavailableRepository(FakeRepository):
        async def database_now(self) -> datetime:
            raise DatabaseUnavailable()

    eol_repository = FakeRepository()
    eol_repository.retention_values = [BASE + timedelta(hours=2)]
    capability_repository = FakeRepository()
    capability_settings = SimpleNamespace(
        query_candle_intervals_seconds=frozenset({60}),
        query_open_interest_resolutions_seconds=frozenset({60}),
        query_statistics_durations=frozenset({DurationCode.PT1M}),
        query_statistics_schema_versions=frozenset({1}),
        query_max_gap_metadata=100,
    )
    latest_missing_repository = FakeRepository()
    latest_unavailable_repository = FakeRepository()
    cases = (
        (
            MarketDataService(_service(UnavailableRepository())),
            f"/v1/trades?{KEY}&{SERIES_RANGE}",
            503,
            "database_unavailable",
        ),
        (
            MarketDataService(_service(eol_repository)),
            f"/v1/trades?{KEY}&{SERIES_RANGE}",
            410,
            "range_not_retained",
        ),
        (
            MarketDataService(_service(capability_repository, settings=capability_settings)),
            f"/v1/candles?{KEY}&{SERIES_RANGE}&interval_seconds=300",
            422,
            "unsupported_interval",
        ),
        (
            MarketDataService(_service(latest_missing_repository)),
            ROUTE_CASES[1][1],
            404,
            "latest_price_not_found",
        ),
        (
            MarketDataService(_service(latest_unavailable_repository, current=False)),
            ROUTE_CASES[1][1],
            503,
            "latest_price_unavailable",
        ),
        (
            MarketDataService(_service(FakeRepository()), max_response_bytes=1),
            f"/v1/trades?{KEY}&{SERIES_RANGE}",
            422,
            "response_too_large",
        ),
    )

    for service, url, expected_status, expected_code in cases:
        app = await _ready_route_app(service)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            response = await client.get(url, headers=AUTH)
        assert response.status_code == expected_status
        assert response.json()["error"]["code"] == expected_code

    assert capability_repository.series_read_count == 0
    assert capability_repository.calls == []


@pytest.mark.database
@pytest.mark.asyncio
async def test_default_app_publishes_resolved_bindings_before_ready_queries() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    import asyncpg

    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await connection.close()

    frontier = datetime.now(UTC)
    provider = FakeProvider(frontier=frontier)
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "route-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "readiness_recovery_stable_seconds": 0,
            "mcp_allowed_hosts": ["testserver"],
        }
    )
    app = create_app(settings=settings, provider_registry=registry)

    async with app.router.lifespan_context(app):
        for _ in range(200):
            if app.state.readiness.snapshot().ready:
                break
            await asyncio.sleep(0.01)
        assert app.state.readiness.snapshot().ready is True
        async with app.state.database.acquire() as db:
            instrument_id = await db.fetchval(
                "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,"
                "base_asset,quote_asset,status) VALUES('fake','spot','BTCUSDT','BTCUSDT',"
                "'BTC','USDT','TRADING') RETURNING id"
            )
            assert instrument_id == 1
            await db.execute(
                "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,"
                "quantity,quote_quantity,buyer_is_maker,source,received_time) "
                "VALUES(1,$1,1,123.450000000000000000,1,123.45,false,'websocket',$1)",
                frontier,
            )
            await db.execute(
                "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) VALUES(1,$1)",
                frontier - timedelta(hours=1),
            )
        start = (frontier - timedelta(minutes=1)).isoformat().replace("+00:00", "Z")
        end = (frontier + timedelta(minutes=1)).isoformat().replace("+00:00", "Z")
        fake_key = "exchange=fake&market_type=spot&symbol=BTCUSDT"
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            freshness = await client.get(f"/v1/data/freshness?{fake_key}", headers=AUTH)
            trades = await client.get(
                f"/v1/trades?{fake_key}&start={start}&end={end}", headers=AUTH
            )

    assert freshness.status_code == 200
    assert [item["feed_type"] for item in freshness.json()["data"]] == ["agg_trade"]
    assert trades.status_code == 200
    assert trades.json()["data"][0]["price"] == "123.450000000000000000"


@pytest.mark.database
@pytest.mark.asyncio
async def test_optional_unavailable_provider_does_not_hide_configured_freshness_binding(
    tmp_path: Path,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    import asyncpg

    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await connection.close()
    provider_path = tmp_path / "providers.json"
    provider_path.write_text(
        json.dumps(
            {
                "config_version": 1,
                "providers": [
                    {
                        "id": "fake_required",
                        "adapter": "fake",
                        "enabled": True,
                        "required_for_ready": True,
                        "environment": "test",
                        "disconnect_grace_seconds": 5,
                        "credential_env": {},
                        "markets": [
                            {
                                "type": "spot",
                                "symbols": ["BTCUSDT"],
                                "feeds": {
                                    "agg_trade": {
                                        "enabled": True,
                                        "required_for_ready": True,
                                        "max_lag_seconds": 30,
                                        "poll_seconds": None,
                                    }
                                },
                            }
                        ],
                    },
                    {
                        "id": "fake_optional",
                        "adapter": "fake",
                        "enabled": True,
                        "required_for_ready": False,
                        "environment": "test",
                        "disconnect_grace_seconds": 5,
                        "credential_env": {},
                        "markets": [
                            {
                                "type": "spot",
                                "symbols": ["BTCUSDT"],
                                "feeds": {
                                    "candle": {
                                        "enabled": True,
                                        "required_for_ready": False,
                                        "max_lag_seconds": 30,
                                        "poll_seconds": None,
                                    }
                                },
                            }
                        ],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    frontier = datetime.now(UTC)
    providers = {
        "fake_required": FakeProvider(
            provider_id="fake_required", frontier=frontier, feed_type=FeedType.AGG_TRADE
        ),
        "fake_optional": FakeProvider(
            provider_id="fake_optional",
            frontier=frontier,
            feed_type=FeedType.CANDLE,
            required_for_ready=False,
            live_unavailable=True,
        ),
    }
    registry = ProviderRegistry()
    registry.register("fake", lambda spec, _credentials: providers[spec.id])
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "route-secret",
            "provider_config_path": provider_path,
            "readiness_recovery_stable_seconds": 0,
            "provider_retry_initial_seconds": 1,
            "provider_retry_max_seconds": 1,
            "mcp_allowed_hosts": ["testserver"],
        }
    )
    app = create_app(settings=settings, provider_registry=registry)

    async with app.router.lifespan_context(app):
        for _ in range(200):
            snapshots = await app.state.readiness.stream_snapshots()
            if app.state.readiness.snapshot().ready and any(
                item.requirement.provider_id == "fake_optional"
                and item.progress.phase is StreamPhase.FAILED
                for item in snapshots
            ):
                break
            await asyncio.sleep(0.01)
        assert app.state.readiness.snapshot().ready is True
        async with app.state.database.acquire() as db:
            instrument_id = await db.fetchval(
                "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,"
                "base_asset,quote_asset,status) VALUES('fake','spot','BTCUSDT','BTCUSDT',"
                "'BTC','USDT','TRADING') RETURNING id"
            )
            assert instrument_id == 1
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            response = await client.get(
                "/v1/data/freshness?exchange=fake&market_type=spot&symbol=BTCUSDT",
                headers=AUTH,
            )

    assert response.status_code == 200
    records = {item["feed_type"]: item for item in response.json()["data"]}
    assert set(records) == {"agg_trade", "candle"}
    assert records["agg_trade"]["catchup_complete"] is True
    assert records["candle"]["catchup_complete"] is False
    assert records["candle"]["reason_codes"] == ["provider_unavailable"]


@pytest.mark.database
@pytest.mark.asyncio
async def test_optional_binding_resolution_retries_without_blocking_ready_queries(
    tmp_path: Path,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    import asyncpg

    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await connection.close()
    provider_path = tmp_path / "providers.json"
    provider_path.write_text(
        json.dumps(
            {
                "config_version": 1,
                "providers": [
                    {
                        "id": "fake_required",
                        "adapter": "fake",
                        "enabled": True,
                        "required_for_ready": True,
                        "environment": "test",
                        "disconnect_grace_seconds": 5,
                        "credential_env": {},
                        "markets": [
                            {
                                "type": "spot",
                                "symbols": ["BTCUSDT"],
                                "feeds": {
                                    "agg_trade": {
                                        "enabled": True,
                                        "required_for_ready": True,
                                        "max_lag_seconds": 30,
                                        "poll_seconds": None,
                                    }
                                },
                            }
                        ],
                    },
                    {
                        "id": "fake_optional",
                        "adapter": "fake",
                        "enabled": True,
                        "required_for_ready": False,
                        "environment": "test",
                        "disconnect_grace_seconds": 5,
                        "credential_env": {},
                        "markets": [
                            {
                                "type": "spot",
                                "symbols": ["BTCUSDT"],
                                "feeds": {
                                    "candle": {
                                        "enabled": True,
                                        "required_for_ready": False,
                                        "max_lag_seconds": 30,
                                        "poll_seconds": None,
                                    }
                                },
                            }
                        ],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    optional_resolution_allowed = asyncio.Event()

    class RecoveringOptionalProvider(FakeProvider):
        resolve_calls: int

        async def resolve_bindings(self) -> tuple[StreamBinding, ...]:
            self.resolve_calls += 1
            if self.resolve_calls == 1:
                raise ProviderTransientError("metadata_temporarily_unavailable")
            await optional_resolution_allowed.wait()
            return await super().resolve_bindings()

    frontier = datetime.now(UTC)
    required = FakeProvider(
        provider_id="fake_required", frontier=frontier, feed_type=FeedType.AGG_TRADE
    )
    optional = RecoveringOptionalProvider(
        provider_id="fake_optional",
        frontier=frontier,
        feed_type=FeedType.CANDLE,
        required_for_ready=False,
    )
    optional.resolve_calls = 0
    providers = {"fake_required": required, "fake_optional": optional}
    registry = ProviderRegistry()
    registry.register("fake", lambda spec, _credentials: providers[spec.id])
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "route-secret",
            "provider_config_path": provider_path,
            "readiness_recovery_stable_seconds": 0,
            "provider_retry_initial_seconds": 1,
            "provider_retry_max_seconds": 1,
            "mcp_allowed_hosts": ["testserver"],
        }
    )
    app = create_app(settings=settings, provider_registry=registry)

    async with app.router.lifespan_context(app):
        for _ in range(300):
            if app.state.readiness.snapshot().ready and optional.resolve_calls >= 2:
                break
            await asyncio.sleep(0.01)
        assert app.state.readiness.snapshot().ready is True
        assert optional.resolve_calls >= 2
        assert app.state.supervisor.critical_failure is None
        assert {binding.feed_type for binding in app.state.binding_catalog.values()} == {
            FeedType.AGG_TRADE
        }

        async with app.state.database.acquire() as db:
            instrument_id = await db.fetchval(
                "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,"
                "base_asset,quote_asset,status) VALUES('fake','spot','BTCUSDT','BTCUSDT',"
                "'BTC','USDT','TRADING') RETURNING id"
            )
            assert instrument_id == 1
            await db.execute(
                "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,"
                "quantity,quote_quantity,buyer_is_maker,source,received_time) "
                "VALUES(1,$1,1,123.450000000000000000,1,123.45,false,'websocket',$1)",
                frontier,
            )
            await db.execute(
                "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) VALUES(1,$1)",
                frontier - timedelta(hours=1),
            )
        start = (frontier - timedelta(minutes=1)).isoformat().replace("+00:00", "Z")
        end = (frontier + timedelta(minutes=1)).isoformat().replace("+00:00", "Z")
        key = "exchange=fake&market_type=spot&symbol=BTCUSDT"
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            trades = await client.get(f"/v1/trades?{key}&start={start}&end={end}", headers=AUTH)
            assert trades.status_code == 200
            assert trades.json()["data"][0]["price"] == "123.450000000000000000"

            optional_resolution_allowed.set()
            for _ in range(300):
                if {binding.feed_type for binding in app.state.binding_catalog.values()} == {
                    FeedType.AGG_TRADE,
                    FeedType.CANDLE,
                }:
                    break
                await asyncio.sleep(0.01)
            freshness = await client.get(f"/v1/data/freshness?{key}", headers=AUTH)

    assert freshness.status_code == 200
    assert {item["feed_type"] for item in freshness.json()["data"]} == {
        "agg_trade",
        "candle",
    }


@pytest.mark.asyncio
async def test_binding_catalog_atomically_adds_complete_provider_snapshots() -> None:
    first, _ = _binding(FeedType.AGG_TRADE)
    second, _ = _binding(FeedType.CANDLE)
    third, _ = _binding(FeedType.FUNDING)
    catalog = ResolvedBindingCatalog()
    await catalog.configure(
        {
            "market-provider": frozenset(
                {first.requirement.stream_key, second.requirement.stream_key}
            ),
            "funding-provider": frozenset({third.requirement.stream_key}),
        }
    )

    with pytest.raises(ValueError, match="resolved_binding_provider_mismatch"):
        await catalog.publish("market-provider", (first,))
    assert catalog.snapshot() == {}
    await catalog.publish("market-provider", (first, second))
    market_snapshot = catalog.snapshot()

    assert tuple(market_snapshot) == tuple(
        sorted((first.requirement.stream_key, second.requirement.stream_key))
    )
    with pytest.raises(TypeError):
        market_snapshot[first.requirement.stream_key] = second  # type: ignore[index]
    await catalog.publish("funding-provider", (third,))
    complete_snapshot = catalog.snapshot()
    assert tuple(complete_snapshot) == tuple(
        sorted(
            (
                first.requirement.stream_key,
                second.requirement.stream_key,
                third.requirement.stream_key,
            )
        )
    )
    assert market_snapshot is not complete_snapshot
    await catalog.publish("market-provider", (first, second))
    assert catalog.snapshot() is complete_snapshot
    with pytest.raises(ValueError, match="resolved_binding_snapshot_changed"):
        await catalog.publish("market-provider", (replace(first, instrument_id=999), second))


@pytest.mark.database
@pytest.mark.asyncio
async def test_parallel_and_cancelled_repository_reads_release_pool_without_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    import asyncpg

    setup = await asyncpg.connect(dsn)
    try:
        await setup.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await setup.close()
    provider = FakeProvider(frontier=datetime.now(UTC))
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "parallel-query-test-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
            "db_pool_min_size": 1,
            "db_pool_max_size": 10,
            "db_command_timeout_seconds": 60,
        }
    )
    app = create_app(
        settings=settings,
        provider_registry=registry,
        background_jobs_factory=lambda *_args: (),
    )
    start = datetime.now(UTC) - timedelta(minutes=5)
    end = datetime.now(UTC) + timedelta(minutes=1)
    parameters = {
        "exchange": "fake",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "start": start.isoformat(),
        "end": end.isoformat(),
    }
    auth = {"Authorization": "Bearer parallel-query-test-secret"}
    tables = (
        "schema_migrations",
        "instruments",
        "instrument_metadata_observations",
        "collector_checkpoints",
        "ingestion_gaps",
        "archive_imports",
        "statistics_retention_state",
        "raw_trade_retention_state",
        "dataset_exports",
        "dataset_artifacts",
        "market_trades",
        "market_candles",
        "funding_rates",
        "open_interest",
        "market_statistics",
    )

    async def mutation_snapshot(connection: asyncpg.Connection) -> tuple[tuple[str, int, int], ...]:
        result: list[tuple[str, int, int]] = []
        for table in tables:
            row = await connection.fetchrow(
                "SELECT count(*) AS row_count, "
                "coalesce(bit_xor(hashtextextended(to_jsonb(t)::text, 0)), 0) AS row_digest "
                f"FROM {table} AS t"
            )
            result.append((table, row["row_count"], row["row_digest"]))
        return tuple(result)

    try:
        async with app.router.lifespan_context(app):
            for _ in range(200):
                if app.state.readiness.snapshot().ready:
                    break
                await asyncio.sleep(0.01)
            assert app.state.readiness.snapshot().ready is True
            async with app.state.database.acquire() as connection:
                instrument_id = await connection.fetchval(
                    "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,"
                    "base_asset,quote_asset,status) VALUES('fake','spot','BTCUSDT','BTCUSDT',"
                    "'BTC','USDT','TRADING') RETURNING id"
                )
                await connection.execute(
                    "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) "
                    "VALUES($1,$2)",
                    instrument_id,
                    start - timedelta(minutes=1),
                )
                await connection.executemany(
                    "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,"
                    "quantity,quote_quantity,buyer_is_maker,source,received_time) "
                    "VALUES($1,$2,$3,123.45,1,123.45,false,'websocket',$2)",
                    [
                        (instrument_id, start + timedelta(seconds=1), 1),
                        (instrument_id, start + timedelta(seconds=2), 2),
                    ],
                )
                writes_before = await mutation_snapshot(connection)

            pool = app.state.database._pool
            assert pool is not None
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://testserver"
            ) as client:
                responses = await asyncio.gather(
                    *(client.get("/v1/trades", params=parameters, headers=auth) for _ in range(20))
                )
                assert all(response.status_code == 200 for response in responses)
                assert all(len(response.json()["data"]) == 2 for response in responses)
                assert pool.get_size() <= 10
                assert pool.get_idle_size() == pool.get_size()

                locker = await asyncpg.connect(dsn)
                try:
                    await locker.execute("BEGIN")
                    await locker.execute("LOCK TABLE market_trades IN ACCESS EXCLUSIVE MODE")
                    repository_read_started = asyncio.Event()
                    repository = app.state.market_data_service._queries._repository
                    original_read_trades = repository.read_trades

                    async def observe_repository_read(*args: object, **kwargs: object):
                        repository_read_started.set()
                        return await original_read_trades(*args, **kwargs)  # type: ignore[arg-type]

                    monkeypatch.setattr(repository, "read_trades", observe_repository_read)
                    cancelled = asyncio.create_task(
                        client.get("/v1/trades", params=parameters, headers=auth)
                    )
                    await asyncio.wait_for(repository_read_started.wait(), timeout=2)
                    for _ in range(200):
                        if pool.get_idle_size() < pool.get_size():
                            break
                        await asyncio.sleep(0.01)
                    assert pool.get_idle_size() < pool.get_size()
                    cancelled.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await cancelled
                finally:
                    await locker.execute("ROLLBACK")
                    await locker.close()

                for _ in range(100):
                    if pool.get_idle_size() == pool.get_size():
                        break
                    await asyncio.sleep(0.01)
                assert pool.get_idle_size() == pool.get_size()
                async with app.state.database.acquire() as connection:
                    assert await connection.fetchval("SELECT 1") == 1
                    writes_after = await mutation_snapshot(connection)
                assert writes_after == writes_before
    finally:
        if app.state.database._pool is not None:
            await app.state.database.close()


@pytest.mark.database
@pytest.mark.asyncio
async def test_phase08_representative_asgi_smoke_is_offline_and_contract_complete(
    caplog: pytest.LogCaptureFixture,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    import asyncpg

    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await connection.close()

    frontier = datetime.now(UTC)
    provider = FakeProvider(frontier=frontier)
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "smoke-route-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "readiness_recovery_stable_seconds": 0,
            "mcp_allowed_hosts": ["testserver"],
        }
    )
    app = create_app(settings=settings, provider_registry=registry)
    auth = {"Authorization": "Bearer smoke-route-secret"}
    start = frontier - timedelta(minutes=2)
    end = frontier + timedelta(minutes=1)
    key_params = {
        "exchange": "fake",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "start": start.isoformat().replace("+00:00", "Z"),
        "end": end.isoformat().replace("+00:00", "Z"),
    }

    async with app.router.lifespan_context(app):
        for _ in range(200):
            if app.state.readiness.snapshot().ready:
                break
            await asyncio.sleep(0.01)
        assert app.state.readiness.snapshot().ready is True
        async with app.state.database.acquire() as db:
            instrument_id = await db.fetchval(
                "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,"
                "base_asset,quote_asset,status) VALUES('fake','spot','BTCUSDT','BTCUSDT',"
                "'BTC','USDT','TRADING') RETURNING id"
            )
            assert instrument_id == 1
            await db.execute(
                "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) VALUES(1,$1)",
                start - timedelta(minutes=1),
            )
            await db.executemany(
                "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,"
                "quantity,quote_quantity,buyer_is_maker,source,received_time) "
                "VALUES(1,$1,$2,$3,1,$3,false,'websocket',$1)",
                [
                    (frontier - timedelta(minutes=1), 1, Decimal("123.45")),
                    (frontier - timedelta(seconds=30), 2, Decimal("124.00")),
                ],
            )
            await db.execute(
                "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,"
                "open,high,low,close,base_volume,is_closed,source,source_priority,received_time) "
                "VALUES(1,60,$1,$1::timestamptz + interval '1 minute',999,999,999,999,1,true,"
                "'exchange_archive',20,$1)",
                frontier - timedelta(minutes=1),
            )
            await db.execute(
                "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
                "feature_schema_version,source_cutoff,computed_at,is_final,features,coverage) "
                "VALUES(1,'PT1M',$1,$1::timestamptz + interval '1 minute',1,"
                "$1::timestamptz + interval '1 minute',clock_timestamp(),true,"
                '\'{"trades":{"vwap":"123.45"}}\','
                '\'{"trades":{"complete":true}}\')',
                frontier - timedelta(minutes=1),
            )

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as rest:
            first = await rest.get("/v1/trades", params={**key_params, "limit": 1}, headers=auth)
            statistics = await rest.get(
                "/v1/market-statistics",
                params={**key_params, "duration_code": "PT1M"},
                headers=auth,
            )
            unsupported = await rest.get(
                "/v1/open-interest",
                params={**key_params, "resolution_seconds": 30},
                headers=auth,
            )
            assert first.status_code == statistics.status_code == 200
            assert first.json()["data"][0]["price"] == "123.450000000000000000"
            assert statistics.json()["data"][0]["features"]["trades"]["vwap"] == "123.45"
            assert unsupported.status_code == 422
            assert unsupported.json()["error"]["code"] == "unsupported_resolution"

            cursor = first.json()["meta"]["next_cursor"]
            assert cursor
            replacement = "A" if cursor[-1] != "A" else "B"
            tampered = await rest.get(
                "/v1/trades",
                params={**key_params, "limit": 1, "cursor": cursor[:-1] + replacement},
                headers=auth,
            )
            assert tampered.status_code == 422
            assert tampered.json()["error"]["code"] == "invalid_cursor"

            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url="http://testserver",
                headers=auth,
            ) as mcp_http:
                async with streamable_http_client(
                    "http://testserver/mcp", http_client=mcp_http
                ) as streams:
                    async with ClientSession(*streams) as mcp:
                        await mcp.initialize()
                        tools = await mcp.list_tools()
                        trade_tool = await mcp.call_tool("get_trades", {**key_params, "limit": 1})
                        statistics_tool = await mcp.call_tool(
                            "get_market_statistics",
                            {**key_params, "duration_code": "PT1M"},
                        )
                        assert len(tools.tools) == 13
                        assert trade_tool.is_error is False
                        assert statistics_tool.is_error is False
                        assert trade_tool.structured_content["data"][0]["price"] == (
                            "123.450000000000000000"
                        )

            async with app.state.database.acquire() as db:
                await db.execute(
                    "UPDATE raw_trade_retention_state SET retained_from=$1 WHERE instrument_id=1",
                    start + timedelta(seconds=1),
                )
            expired = await rest.get(
                "/v1/trades",
                params={**key_params, "limit": 1, "cursor": cursor},
                headers=auth,
            )
            assert expired.status_code == 410
            assert expired.json()["error"]["code"] == "cursor_expired_by_retention"

            async with app.state.database.acquire() as db:
                await db.execute("DELETE FROM market_trades WHERE instrument_id=1")
            latest = await rest.get(
                "/v1/prices/latest",
                params={"exchange": "fake", "market_type": "spot", "symbol": "BTCUSDT"},
                headers=auth,
            )
            assert latest.status_code == 404
            assert latest.json()["error"]["code"] == "latest_price_not_found"

            await app.state.readiness.set_component(
                "database", healthy=False, reason_code="database_unavailable"
            )
            await app.state.readiness.evaluate(datetime.now(UTC))
            unready = await rest.get("/v1/trades", params=key_params, headers=auth)
            assert unready.status_code == 503
            assert unready.json()["error"]["code"] == "historian_not_ready"

    assert provider.live_active is False
    assert app.state.supervisor.pending_count == 0
    assert "smoke-route-secret" not in caplog.text
    assert "phase7-test-only" not in caplog.text
