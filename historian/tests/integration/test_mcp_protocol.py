import asyncio
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import asyncpg
import httpx2
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from historian.app import create_app
from historian.config import Settings
from historian.runtime.providers import ProviderRegistry
from historian.services.queries import MarketDataService

from ..helpers.runtime import FakeProvider


@pytest.mark.database
@pytest.mark.asyncio
async def test_official_client_lists_and_calls_only_system_tools() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await connection.close()

    now = datetime.now(UTC)
    provider = FakeProvider(frontier=now)
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "protocol-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "readiness_recovery_stable_seconds": 0,
            "mcp_allowed_hosts": ["testserver"],
        }
    )
    app = create_app(settings=settings, provider_registry=registry)

    async with app.router.lifespan_context(app):
        for _ in range(100):
            if app.state.readiness.snapshot().ready:
                break
            await asyncio.sleep(0.001)
        assert app.state.readiness.snapshot().ready is True

        client = httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app),
            base_url="http://testserver",
            headers={"Authorization": "Bearer protocol-secret"},
        )
        async with client:
            canonical = await client.post(
                "/mcp",
                headers={"Content-Type": "application/json"},
                content=b"{}",
            )
            assert canonical.status_code != 307
            assert canonical.headers.get("location") is None
            async with streamable_http_client(
                "http://testserver/mcp", http_client=client
            ) as streams:
                async with ClientSession(*streams) as session:
                    discovery = await session.discover()
                    assert discovery.supported_versions
                    tools = await session.list_tools()
                    assert [tool.name for tool in tools.tools] == [
                        "server_info",
                        "server_status",
                        "get_latest_prices",
                        "get_candles",
                        "get_trades",
                        "get_funding_history",
                        "get_open_interest",
                        "get_market_statistics",
                        "get_instruments",
                        "check_data_freshness",
                        "find_data_gaps",
                        "request_training_export",
                        "request_training_export_profile",
                        "get_training_export",
                    ]
                    result = await session.call_tool("server_info", {})
                    assert result.is_error is False
                    assert result.structured_content["schema_version"] == 10
                    status = await session.call_tool("server_status", {})
                    assert status.structured_content["status"] == "ready"
                    unknown = await session.call_tool("compare_assets", {})
                    assert unknown.is_error is True

            async with streamable_http_client(
                "http://testserver/mcp", http_client=client
            ) as compatibility_streams:
                async with ClientSession(*compatibility_streams) as compatibility_session:
                    initialized = await compatibility_session.initialize()
                    assert initialized.protocol_version
                    repeated = await compatibility_session.call_tool("server_info", {})
                    assert repeated.structured_content["schema_version"] == 10


@pytest.mark.asyncio
async def test_mcp_transport_security_and_body_limit() -> None:
    from historian.mcp.context import BuildInfo, MCPApplicationContext
    from historian.mcp.server import create_mcp
    from historian.runtime.readiness import ReadinessRegistry

    settings = Settings.model_validate(
        {
            "database_url": "postgresql://u:p@localhost/db",
            "api_key": "secret",
            "provider_config_path": "providers.json",
            "mcp_allowed_hosts": ["allowed.test"],
            "mcp_allowed_origins": ["https://allowed.test"],
            "mcp_max_request_bytes": 64,
        }
    )
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 6),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, object()),
        ),
        settings,
    )
    async with mounted.server.session_manager.run():
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=mounted.app), base_url="http://allowed.test"
        ) as client:
            assert (
                await client.post(
                    "/",
                    headers={"Host": "denied.test", "Content-Type": "application/json"},
                )
            ).status_code == 421
            response = await client.post(
                "/",
                headers={
                    "Origin": "https://denied.test",
                    "Content-Type": "application/json",
                },
                content=b"{}",
            )
            assert response.status_code == 403
            response = await client.post(
                "/", headers={"Content-Type": "application/json"}, content=b"x" * 65
            )
            assert response.status_code == 413
