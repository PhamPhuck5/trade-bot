"""Bounded, public-safe system tools."""

from datetime import UTC, datetime
from typing import Literal

from mcp.server import MCPServer
from pydantic import BaseModel

from historian.mcp.context import MCPApplicationContext

MCP_CAPABILITIES = (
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
)


class ServerInfoResult(BaseModel):
    service: str
    version: str
    schema_version: int
    capabilities: tuple[str, ...]


class ServerStatusResult(BaseModel):
    status: Literal["ready", "degraded"]
    server_time: datetime
    required_streams_current: int
    required_streams_total: int
    optional_streams_failed: int


def register_system_tools(server: MCPServer[object], context: MCPApplicationContext) -> None:
    @server.tool(name="server_info", structured_output=True)
    async def server_info() -> ServerInfoResult:
        """Return service build information and registered capabilities."""

        return ServerInfoResult(
            service=context.build.service_name,
            version=context.build.service_version,
            schema_version=context.build.schema_version,
            capabilities=MCP_CAPABILITIES,
        )

    @server.tool(name="server_status", structured_output=True)
    async def server_status() -> ServerStatusResult:
        """Return the current public-safe data readiness summary."""

        snapshot = context.readiness.snapshot()
        return ServerStatusResult(
            status="ready" if snapshot.ready else "degraded",
            server_time=datetime.now(UTC),
            required_streams_current=snapshot.required_streams_current,
            required_streams_total=snapshot.required_streams_total,
            optional_streams_failed=snapshot.optional_streams_failed,
        )
