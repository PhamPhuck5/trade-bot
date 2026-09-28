"""Structured, read-only MCP tools for public market data."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Annotated

from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from historian.domain.errors import HistorianError
from historian.domain.market import MarketType
from historian.domain.query import (
    CandleQuery,
    InstrumentListQuery,
    LatestPricesQuery,
    MarketKey,
    OpenInterestQuery,
    PageSpec,
    SeriesQuery,
    StatisticsQuery,
    TimeRange,
)
from historian.domain.statistics import DurationCode
from historian.mcp.context import MCPApplicationContext
from historian.services.serialization import (
    PublicCandleRecord,
    PublicFundingRecord,
    PublicInstrumentRecord,
    PublicLatestPriceRecord,
    PublicOpenInterestRecord,
    PublicPage,
    PublicStatisticsRecord,
    PublicTradeRecord,
    serialize_error,
    serialize_unexpected_error,
)

logger = logging.getLogger(__name__)

READ_ONLY_TOOL = ToolAnnotations(
    read_only_hint=True,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=False,
)

PageLimit = Annotated[int, Field(ge=1, le=5000)]
PositiveSeconds = Annotated[int, Field(gt=0)]
LatestSymbols = Annotated[tuple[str, ...], Field(min_length=1, max_length=100)]
Cursor = Annotated[str | None, Field(min_length=1)]


async def _execute_query[T](operation: Callable[[], Awaitable[T]]) -> T:
    try:
        return await operation()
    except HistorianError as error:
        envelope = serialize_error(error)
        raise ToolError(envelope.model_dump_json()) from None
    except Exception as error:
        envelope = serialize_unexpected_error(error, logger)
        raise ToolError(envelope.model_dump_json()) from None


def register_market_tools(server: MCPServer[object], context: MCPApplicationContext) -> None:
    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def get_latest_prices(
        exchange: str,
        market_type: MarketType,
        symbol: LatestSymbols,
    ) -> PublicPage[PublicLatestPriceRecord]:
        """Read latest retained aggTrade prices; no candle fallback or trading advice."""

        return await _execute_query(
            lambda: context.queries.get_latest_prices(
                LatestPricesQuery(
                    exchange=exchange,
                    market_type=market_type,
                    symbols=symbol,
                )
            )
        )

    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def get_candles(
        exchange: str,
        market_type: MarketType,
        symbol: str,
        start: datetime,
        end: datetime,
        interval_seconds: PositiveSeconds = 60,
        include_open: bool = False,
        limit: PageLimit | None = None,
        cursor: Cursor = None,
    ) -> PublicPage[PublicCandleRecord]:
        """Read one configured candle interval in the retained half-open UTC range."""

        return await _execute_query(
            lambda: context.queries.get_candles(
                CandleQuery(
                    key=MarketKey(exchange=exchange, market_type=market_type, symbol=symbol),
                    time_range=TimeRange(start=start, end=end),
                    page=PageSpec(
                        limit=context.query_default_limit if limit is None else limit,
                        cursor=cursor,
                    ),
                    interval_seconds=interval_seconds,
                    include_open=include_open,
                )
            )
        )

    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def get_trades(
        exchange: str,
        market_type: MarketType,
        symbol: str,
        start: datetime,
        end: datetime,
        limit: PageLimit | None = None,
        cursor: Cursor = None,
    ) -> PublicPage[PublicTradeRecord]:
        """Read retained raw aggTrade events; older intentional EOL remains visible."""

        return await _execute_query(
            lambda: context.queries.get_trades(
                SeriesQuery(
                    key=MarketKey(exchange=exchange, market_type=market_type, symbol=symbol),
                    time_range=TimeRange(start=start, end=end),
                    page=PageSpec(
                        limit=context.query_default_limit if limit is None else limit,
                        cursor=cursor,
                    ),
                )
            )
        )

    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def get_funding_history(
        exchange: str,
        market_type: MarketType,
        symbol: str,
        start: datetime,
        end: datetime,
        limit: PageLimit | None = None,
        cursor: Cursor = None,
    ) -> PublicPage[PublicFundingRecord]:
        """Read settled funding observations exactly as retained by the historian."""

        return await _execute_query(
            lambda: context.queries.get_funding_history(
                SeriesQuery(
                    key=MarketKey(exchange=exchange, market_type=market_type, symbol=symbol),
                    time_range=TimeRange(start=start, end=end),
                    page=PageSpec(
                        limit=context.query_default_limit if limit is None else limit,
                        cursor=cursor,
                    ),
                )
            )
        )

    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def get_open_interest(
        exchange: str,
        market_type: MarketType,
        symbol: str,
        resolution_seconds: PositiveSeconds,
        start: datetime,
        end: datetime,
        limit: PageLimit | None = None,
        cursor: Cursor = None,
    ) -> PublicPage[PublicOpenInterestRecord]:
        """Read one configured native OI resolution exactly; never interpolate or substitute."""

        return await _execute_query(
            lambda: context.queries.get_open_interest(
                OpenInterestQuery(
                    key=MarketKey(exchange=exchange, market_type=market_type, symbol=symbol),
                    time_range=TimeRange(start=start, end=end),
                    page=PageSpec(
                        limit=context.query_default_limit if limit is None else limit,
                        cursor=cursor,
                    ),
                    resolution_seconds=resolution_seconds,
                )
            )
        )

    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def get_market_statistics(
        exchange: str,
        market_type: MarketType,
        symbol: str,
        duration_code: DurationCode,
        start: datetime,
        end: datetime,
        feature_schema_version: PositiveSeconds = 1,
        limit: PageLimit | None = None,
        cursor: Cursor = None,
    ) -> PublicPage[PublicStatisticsRecord]:
        """Read one materialized duration and feature schema without rebuilding EOL data."""

        return await _execute_query(
            lambda: context.queries.get_market_statistics(
                StatisticsQuery(
                    key=MarketKey(exchange=exchange, market_type=market_type, symbol=symbol),
                    time_range=TimeRange(start=start, end=end),
                    page=PageSpec(
                        limit=context.query_default_limit if limit is None else limit,
                        cursor=cursor,
                    ),
                    duration_code=duration_code,
                    feature_schema_version=feature_schema_version,
                )
            )
        )

    @server.tool(annotations=READ_ONLY_TOOL, structured_output=True)
    async def get_instruments(
        exchange: str | None = None,
        market_type: MarketType | None = None,
        symbol: tuple[str, ...] = (),
        status: str | None = None,
        limit: PageLimit | None = None,
        cursor: Cursor = None,
    ) -> PublicPage[PublicInstrumentRecord]:
        """List public instrument metadata without raw exchange metadata or internal IDs."""

        return await _execute_query(
            lambda: context.queries.get_instruments(
                InstrumentListQuery(
                    exchange=exchange,
                    market_type=market_type,
                    symbols=symbol,
                    status=status,
                    page=PageSpec(
                        limit=context.query_default_limit if limit is None else limit,
                        cursor=cursor,
                    ),
                )
            )
        )
