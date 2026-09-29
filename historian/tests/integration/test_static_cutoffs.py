import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.exports import (
    CandleExportSelection,
    ExportDataType,
    FundingExportSelection,
    OpenInterestExportSelection,
    StatisticsExportSelection,
)
from historian.domain.lifecycle import StaticPolicy
from historian.domain.market import MarketType
from historian.domain.query import MarketKey
from historian.domain.statistics import DurationCode
from historian.repositories.static_cutoffs import StaticCutoffRepository
from historian.services.static_cutoffs import StaticCutoffService, selection_key


class PoolAdapter:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        async with self.pool.acquire() as connection:
            yield cast(asyncpg.Connection, connection)


@pytest.fixture
async def cutoff_db() -> AsyncIterator[tuple[asyncpg.Pool, int]]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    instrument_id = await connection.fetchval(
        "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
        "quote_asset,status) VALUES('binance','usd_m_perpetual','BTCUSDT','BTCUSDT',"
        "'BTC','USDT','TRADING') RETURNING id"
    )
    await connection.close()
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    assert pool is not None
    try:
        yield pool, cast(int, instrument_id)
    finally:
        await pool.close()


@pytest.mark.database
@pytest.mark.asyncio
async def test_repository_resolves_terminal_maxima_without_gap_density(
    cutoff_db: tuple[asyncpg.Pool, int],
) -> None:
    pool, instrument_id = cutoff_db
    evaluation = datetime(2026, 9, 30, 12, 35, 50, tzinfo=UTC)
    async with pool.acquire() as connection:
        await connection.executemany(
            "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,"
            "open,high,low,close,base_volume,is_closed,source,source_priority,received_time) "
            "VALUES($1,60,$2,$3,100,101,99,100,1,true,'exchange_archive',20,$3)",
            [
                (
                    instrument_id,
                    datetime(2026, 9, 30, 12, 20, tzinfo=UTC),
                    datetime(2026, 9, 30, 12, 21, tzinfo=UTC),
                ),
                (
                    instrument_id,
                    datetime(2026, 9, 30, 12, 34, tzinfo=UTC),
                    datetime(2026, 9, 30, 12, 35, tzinfo=UTC),
                ),
            ],
        )
        await connection.executemany(
            "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
            "feature_schema_version,source_cutoff,computed_at,is_final) "
            "VALUES($1,'PT1M',$2,$3,1,$3,$3,$4)",
            [
                (
                    instrument_id,
                    datetime(2026, 9, 30, 12, 10, tzinfo=UTC),
                    datetime(2026, 9, 30, 12, 11, tzinfo=UTC),
                    True,
                ),
                (
                    instrument_id,
                    datetime(2026, 9, 30, 12, 30, tzinfo=UTC),
                    datetime(2026, 9, 30, 12, 31, tzinfo=UTC),
                    True,
                ),
                (
                    instrument_id,
                    datetime(2026, 9, 30, 12, 31, tzinfo=UTC),
                    datetime(2026, 9, 30, 12, 32, tzinfo=UTC),
                    False,
                ),
            ],
        )

    key = MarketKey("binance", MarketType.USD_M_PERPETUAL, "BTCUSDT")
    candle = CandleExportSelection(ExportDataType.CANDLES, key, 60)
    statistics = StatisticsExportSelection(
        ExportDataType.MARKET_STATISTICS,
        key,
        DurationCode.PT1M,
        1,
    )
    funding = FundingExportSelection(ExportDataType.FUNDING, key)
    oi = OpenInterestExportSelection(ExportDataType.OPEN_INTEREST, key, 60)
    zero = timedelta(0)
    policy = StaticPolicy(zero, zero, zero, zero, timedelta(hours=72), timedelta(days=10))

    snapshot = await StaticCutoffService(
        StaticCutoffRepository(PoolAdapter(pool)),
        policy,
        clock=lambda: evaluation,
    ).resolve((candle, statistics, funding, oi))

    assert snapshot.common_static_end == datetime(2026, 9, 30, 12, 31, tzinfo=UTC)
    entries = {item.selection_key: item for item in snapshot.by_selection}
    assert entries[selection_key(candle)].static_end == datetime(2026, 9, 30, 12, 35, tzinfo=UTC)
    assert entries[selection_key(statistics)].static_end == datetime(
        2026, 9, 30, 12, 31, tzinfo=UTC
    )
    assert entries[selection_key(funding)].static_end == datetime(2026, 9, 30, 12, 35, tzinfo=UTC)
    assert entries[selection_key(oi)].static_end == datetime(2026, 9, 30, 12, 35, tzinfo=UTC)
