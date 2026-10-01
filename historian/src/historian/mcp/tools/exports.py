"""Structured MCP tools for durable finalized training exports."""

from __future__ import annotations

from uuid import UUID

from mcp.server import MCPServer
from mcp.types import ToolAnnotations

from historian.api.schemas.exports import (
    PublicExportStatus,
    PublicTrainingExportRequest,
    PublicTrainingProfileExportRequest,
    serialize_export_status,
)
from historian.mcp.context import MCPApplicationContext
from historian.mcp.tools.market import READ_ONLY_TOOL, _execute_query
from historian.services.serialization import enforce_response_size

CREATE_EXPORT_TOOL = ToolAnnotations(
    read_only_hint=False,
    destructive_hint=False,
    idempotent_hint=False,
    open_world_hint=False,
)


def register_export_tools(server: MCPServer[object], context: MCPApplicationContext) -> None:
    if context.exports is None:
        return
    service = context.exports

    @server.tool(annotations=CREATE_EXPORT_TOOL, structured_output=True)
    async def request_training_export(
        request: PublicTrainingExportRequest,
    ) -> PublicExportStatus:
        """Create a finalized DB snapshot export; preserve gaps and exclude raw aggTrade."""

        result = await _execute_query(lambda: service.request_export(request.to_domain()))
        public = serialize_export_status(result)
        enforce_response_size(public, context.max_response_bytes)
        return public

    @server.tool(annotations=CREATE_EXPORT_TOOL, structured_output=True)
    async def request_training_export_profile(
        request: PublicTrainingProfileExportRequest,
    ) -> PublicExportStatus:
        """Create the canonical static-cutoff training export profile."""

        result = await _execute_query(lambda: service.request_profile_export(request.to_domain()))
        public = serialize_export_status(result)
        enforce_response_size(public, context.max_response_bytes)
        return public

    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def get_training_export(export_id: UUID) -> PublicExportStatus:
        """Read export progress and relative artifact URLs without file bytes or advice."""

        result = await _execute_query(lambda: service.get_export(export_id))
        public = serialize_export_status(result)
        enforce_response_size(public, context.max_response_bytes)
        return public
