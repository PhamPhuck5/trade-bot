"""Focused Phase-08 MCP transport contract scaffolding."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx2
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from historian.config import Settings
from historian.domain.errors import UnsupportedResolutionError
from historian.domain.market import MarketType
from historian.domain.query import QueryCoverageState
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp
from historian.runtime.readiness import ReadinessRegistry
from historian.services.queries import MarketDataService
from historian.services.serialization import (
    PublicCoverageSummary,
    PublicPage,
    PublicQueryMeta,
)


def _settings() -> Settings:
    return Settings.model_validate(
        {
            "database_url": "postgresql://user:password@localhost/historian",
            "api_key": "secret",
            "provider_config_path": Path("providers.json"),
            "mcp_allowed_hosts": ["testserver"],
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
