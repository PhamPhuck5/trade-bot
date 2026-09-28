import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.errors import RangeNotFinalizedError, RangeNotRetainedError
from historian.domain.exports import (
    CandleExportSelection,
    ExportDataType,
    ResolvedExportSelection,
    StatisticsExportSelection,
)
from historian.domain.market import MarketType
from historian.domain.query import InstrumentRecord, MarketKey
from historian.domain.statistics import DurationCode
from historian.repositories.export_data import ExportDataRepository


@pytest.fixture
async def snapshot_db() -> AsyncIterator[tuple[asyncpg.Connection, ResolvedExportSelection]]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    instrument_id = await connection.fetchval(
        "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
        "quote_asset,status) VALUES('binance','spot','BTCUSDT','BTCUSDT','BTC','USDT',"
        "'TRADING') RETURNING id"
    )
    metadata = InstrumentRecord(
        exchange="binance",
        market_type=MarketType.SPOT,
        symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        base_asset="BTC",
        quote_asset="USDT",
        margin_asset=None,
        contract_type=None,
        contract_size=None,
        status="TRADING",
        price_precision=2,
        quantity_precision=3,
        tick_size=Decimal("0.01"),
        step_size=Decimal("0.001"),
        min_qty=None,
        max_qty=None,
        min_notional=None,
        funding_interval_minutes=None,
        onboard_time=None,
        delivery_time=None,
        metadata_observed_at=None,
    )
    selection = ResolvedExportSelection(
        CandleExportSelection(
            ExportDataType.CANDLES,
            MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
            60,
        ),
        instrument_id,
        metadata,
    )
    try:
        yield connection, selection
    finally:
        await connection.close()


@pytest.mark.database
@pytest.mark.asyncio
async def test_snapshot_cutoff_finality_and_ordered_closed_candles(
    snapshot_db: tuple[asyncpg.Connection, ResolvedExportSelection],
) -> None:
    connection, selection = snapshot_db
    repository = ExportDataRepository()
    start = datetime(2024, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=2)
    await connection.execute(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,"
        "open,high,low,close,base_volume,is_closed,source,source_priority,received_time) "
        "VALUES($1,60,$2::timestamptz,$2::timestamptz + interval '1 minute',"
        "1,1,1,1,1,true,'exchange_archive',20,$2::timestamptz),"
        "($1,60,$2::timestamptz + interval '1 minute',"
        "$2::timestamptz + interval '2 minute',1,1,1,1,1,true,"
        "'exchange_archive',20,$2::timestamptz)",
        selection.instrument_id,
        start,
    )
    async with connection.transaction(isolation="repeatable_read", readonly=True):
        context = await repository.snapshot_context(connection, end)
        await repository.assert_finalized(connection, selection, start, end)
        rows = [
            row async for row in repository.stream_candles(connection, selection, start, end, 1)
        ]
    assert context.snapshot_started_at >= end
    assert [row.open_time for row in rows] == [start, start + timedelta(minutes=1)]

    with pytest.raises(RangeNotFinalizedError):
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            await repository.snapshot_context(connection, datetime.now(UTC) + timedelta(days=1))


@pytest.mark.database
@pytest.mark.asyncio
async def test_statistics_retention_overlap_is_rejected(
    snapshot_db: tuple[asyncpg.Connection, ResolvedExportSelection],
) -> None:
    connection, candle = snapshot_db
    repository = ExportDataRepository()
    selection = ResolvedExportSelection(
        StatisticsExportSelection(
            ExportDataType.MARKET_STATISTICS,
            candle.selection.instrument,
            DurationCode.P1D,
            1,
        ),
        candle.instrument_id,
        candle.instrument_metadata,
    )
    boundary = datetime(2024, 2, 1, tzinfo=UTC)
    await connection.execute(
        "INSERT INTO statistics_retention_state(instrument_id,duration_code,"
        "feature_schema_version,eol_through) VALUES($1,'P1D',1,$2)",
        selection.instrument_id,
        boundary,
    )
    retained_from = await repository.statistics_retained_from(connection, selection)
    assert retained_from == boundary
    with pytest.raises(RangeNotRetainedError):
        repository.assert_retained(selection, datetime(2024, 1, 1, tzinfo=UTC), retained_from)
