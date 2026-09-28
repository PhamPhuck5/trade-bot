"""Fresh MCP server and root-path Streamable HTTP transport factory."""

from dataclasses import dataclass
from typing import Any

from mcp.server import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.datastructures import URLPath
from starlette.routing import BaseRoute, Match, NoMatchFound
from starlette.types import Receive, Scope, Send

from historian.config import Settings
from historian.mcp.context import MCPApplicationContext
from historian.mcp.tools.data import register_data_tools
from historian.mcp.tools.exports import register_export_tools
from historian.mcp.tools.market import register_market_tools
from historian.mcp.tools.system import register_system_tools


@dataclass(frozen=True, slots=True)
class MountedMCP:
    server: MCPServer[object]
    app: Starlette


class _ExactMCPRoute(BaseRoute):
    """Forward the mount root without Starlette's trailing-slash redirect."""

    def __init__(self, path: str, app: Starlette, *, name: str) -> None:
        self.path = path
        self.app = app
        self.name = name

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        if scope["type"] != "http" or scope.get("path") != self.path:
            return Match.NONE, {}
        root_path = f"{scope.get('root_path', '')}{self.path}"
        return Match.FULL, {
            "path": f"{self.path}/",
            "raw_path": self.path.encode(),
            "root_path": root_path,
            "endpoint": self.app,
        }

    def url_path_for(self, name: str, /, **path_params: Any) -> URLPath:
        if name == self.name and not path_params:
            return URLPath(self.path, protocol="http")
        raise NoMatchFound(name, path_params)

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        await self.app(scope, receive, send)


def create_mcp(context: MCPApplicationContext, settings: Settings) -> MountedMCP:
    server: MCPServer[object] = MCPServer(
        "Historian",
        version=context.build.service_version,
    )
    register_system_tools(server, context)
    register_market_tools(server, context)
    register_data_tools(server, context)
    register_export_tools(server, context)
    transport = server.streamable_http_app(
        streamable_http_path="/",
        stateless_http=True,
        max_request_body_size=settings.mcp_max_request_bytes,
        transport_security=TransportSecuritySettings(
            allowed_hosts=list(settings.mcp_allowed_hosts),
            allowed_origins=list(settings.mcp_allowed_origins),
        ),
    )
    return MountedMCP(server, transport)


def mount_mcp(host: Starlette, mounted: MountedMCP) -> None:
    host.router.routes.append(_ExactMCPRoute("/mcp", mounted.app, name="mcp-root"))
    host.mount("/mcp", mounted.app, name="mcp")
