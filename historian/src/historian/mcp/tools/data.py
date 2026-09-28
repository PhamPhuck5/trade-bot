"""Structured, read-only MCP tools for public data state."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from mcp.server import MCPServer
from pydantic import Field

from historian.domain.market import FeedType, MarketType
from historian.domain.query import (
    FreshnessQuery,
    GapsQuery,
    GapStatus,
    MarketKey,
    PageSpec,
    TimeRange,
)
from historian.mcp.context import MCPApplicationContext
from historian.mcp.tools.market import READ_ONLY_TOOL, Cursor, _execute_query
from historian.services.serialization import PublicFreshnessRecord, PublicGapRecord, PublicPage

PageLimit = Annotated[int, Field(ge=1, le=5000)]


def register_data_tools(server: MCPServer[object], context: MCPApplicationContext) -> None:
    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def check_data_freshness(
        exchange: str,
        market_type: MarketType,
        symbol: str,
    ) -> PublicPage[PublicFreshnessRecord]:
        """Read sanitized runtime freshness for configured feeds of one instrument."""

        return await _execute_query(
            lambda: context.queries.check_data_freshness(
                FreshnessQuery(MarketKey(exchange, market_type, symbol))
            )
        )

    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def find_data_gaps(
        exchange: str,
        market_type: MarketType,
        symbol: str,
        start: datetime,
        end: datetime,
        feed_type: tuple[FeedType, ...] = (),
        status: tuple[GapStatus, ...] = (),
        limit: PageLimit | None = None,
        cursor: Cursor = None,
    ) -> PublicPage[PublicGapRecord]:
        """Read overlapping durable gaps without provider, retry, or exception internals."""

        return await _execute_query(
            lambda: context.queries.find_data_gaps(
                GapsQuery(
                    key=MarketKey(exchange, market_type, symbol),
                    time_range=TimeRange(start, end),
                    page=PageSpec(context.query_default_limit if limit is None else limit, cursor),
                    feed_types=feed_type,
                    statuses=status,
                )
            )
        )
