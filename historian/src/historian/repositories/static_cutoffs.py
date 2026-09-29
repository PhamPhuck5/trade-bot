"""Terminal maxima used to resolve reproducible training-data cutoffs."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from datetime import datetime
from typing import Protocol, cast

import asyncpg

from historian.domain.exports import CandleExportSelection, StatisticsExportSelection


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class StaticCutoffRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    async def latest_closed_candle_end(
        self,
        selection: CandleExportSelection,
        cutoff: datetime,
    ) -> datetime | None:
        key = selection.instrument
        async with self._pool.acquire() as connection:
            value = await connection.fetchval(
                """
                SELECT max(candle.close_time)
                FROM market_candles AS candle
                JOIN instruments AS instrument ON instrument.id = candle.instrument_id
                WHERE instrument.exchange=$1 AND instrument.market_type=$2
                  AND instrument.symbol=$3 AND candle.interval_seconds=$4
                  AND candle.is_closed AND candle.close_time <= $5
                """,
                key.exchange,
                key.market_type.value,
                key.symbol,
                selection.interval_seconds,
                cutoff,
            )
        return cast(datetime | None, value)

    async def latest_final_statistics_end(
        self,
        selection: StatisticsExportSelection,
        cutoff: datetime,
    ) -> datetime | None:
        key = selection.instrument
        async with self._pool.acquire() as connection:
            value = await connection.fetchval(
                """
                SELECT max(statistics.end_time)
                FROM market_statistics AS statistics
                JOIN instruments AS instrument ON instrument.id = statistics.instrument_id
                WHERE instrument.exchange=$1 AND instrument.market_type=$2
                  AND instrument.symbol=$3 AND statistics.duration_code=$4
                  AND statistics.feature_schema_version=$5 AND statistics.is_final
                  AND statistics.end_time <= $6
                """,
                key.exchange,
                key.market_type.value,
                key.symbol,
                selection.duration_code.value,
                selection.feature_schema_version,
                cutoff,
            )
        return cast(datetime | None, value)
