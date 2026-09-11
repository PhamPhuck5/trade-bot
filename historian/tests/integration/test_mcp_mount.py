import importlib.metadata
import inspect
from pathlib import Path

import pytest
from mcp.server import MCPServer

from historian.config import Settings
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp
from historian.runtime.readiness import ReadinessRegistry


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
async def test_factory_registers_only_phase04_tools() -> None:
    readiness = ReadinessRegistry(recovery_stable_seconds=0)
    context = MCPApplicationContext(BuildInfo("historian", "0.1.0", 6), readiness)
    mounted = create_mcp(context, mcp_settings())

    tools = await mounted.server.list_tools()
    assert {tool.name for tool in tools} == {"server_info", "server_status"}
    assert len(mounted.app.routes) == 1
