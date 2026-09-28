import importlib.metadata
import inspect
from pathlib import Path
from typing import cast

import pytest
from mcp.server import MCPServer
from starlette.requests import Request

from historian.api.router import get_market_data_service
from historian.app import create_app
from historian.config import Settings
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp
from historian.runtime.readiness import ReadinessRegistry
from historian.services.queries import MarketDataService


def mcp_settings() -> Settings:
    return Settings.model_validate(
        {
            "database_url": "postgresql://user:password@localhost/historian",
            "api_key": "secret",
            "provider_config_path": Path("providers.json"),
            "mcp_allowed_hosts": ["testserver"],
        }
    )


def test_sdk_v2_surface() -> None:
    assert importlib.metadata.version("mcp") == "2.2.0"
    parameters = inspect.signature(MCPServer.streamable_http_app).parameters
    assert {
        "streamable_http_path",
        "stateless_http",
        "max_request_body_size",
        "transport_security",
    } <= set(parameters)


@pytest.mark.asyncio
async def test_factory_registers_exact_phase08_tools_with_structured_closed_schemas() -> None:
    readiness = ReadinessRegistry(recovery_stable_seconds=0)
    context = MCPApplicationContext(
        BuildInfo("historian", "0.1.0", 6),
        readiness,
        cast(MarketDataService, object()),
    )
    mounted = create_mcp(context, mcp_settings())

    tools = await mounted.server.list_tools()
    assert [tool.name for tool in tools] == [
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
    ]
    forbidden = {
        "compare_assets",
        "get_market_snapshot",
        "request_training_export",
        "get_training_export",
        "ping",
    }
    assert forbidden.isdisjoint(tool.name for tool in tools)
    for tool in tools[2:]:
        assert tool.input_schema["type"] == "object"
        assert tool.output_schema is not None
        assert tool.output_schema["type"] == "object"
        assert tool.annotations is not None
        assert tool.annotations.read_only_hint is True
        assert tool.annotations.destructive_hint is False
        assert tool.annotations.idempotent_hint is True
        assert tool.annotations.open_world_hint is False
    assert len(mounted.app.routes) == 1


def test_app_composes_one_market_data_service_for_rest_and_mcp() -> None:
    service = cast(MarketDataService, object())
    app = create_app(settings=mcp_settings(), market_data_service=service)
    request = Request({"type": "http", "app": app})

    assert get_market_data_service(request) is service
    assert app.state.mcp_context.queries is service
