from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.repositories.queries import QueryRepository

BASE = datetime(2026, 1, 1, tzinfo=UTC)


class PoolAdapter:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        yield self.connection


@pytest.fixture
async def derived_repository() -> AsyncIterator[tuple[QueryRepository, asyncpg.Connection, int]]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    instrument_id = cast(
        int,
        await connection.fetchval(
            "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
            "quote_asset,status) VALUES('binance','spot','BTCUSDT','BTCUSDT','BTC','USDT',"
            "'TRADING') RETURNING id"
        ),
    )
    try:
        yield QueryRepository(PoolAdapter(connection)), connection, instrument_id
    finally:
        await connection.close()


async def insert_candles(
    connection: asyncpg.Connection,
    instrument_id: int,
    minutes: tuple[int, ...],
    *,
    nullable_quote_minute: int | None = None,
    open_minute: int | None = None,
) -> None:
    await connection.executemany(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,open,"
        "high,low,close,base_volume,quote_volume,trade_count,taker_buy_base_volume,"
        "taker_buy_quote_volume,is_closed,source,source_priority,received_time) "
        "VALUES($1,60,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'exchange_archive',20,$14)",
        [
            (
                instrument_id,
                BASE + timedelta(minutes=minute),
                BASE + timedelta(minutes=minute + 1),
                Decimal(100 + minute),
                Decimal(110 + minute),
                Decimal(90 - minute),
                Decimal(101 + minute),
                Decimal(minute + 1),
                None if minute == nullable_quote_minute else Decimal(10 * (minute + 1)),
                minute + 1,
                Decimal("0.5") * (minute + 1),
                Decimal(5 * (minute + 1)),
                minute != open_minute,
                BASE + timedelta(minutes=minute, seconds=30),
            )
            for minute in minutes
        ],
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_closed_derived_candles_preserve_ohlc_nullability_and_keyset(
    derived_repository: tuple[QueryRepository, asyncpg.Connection, int],
) -> None:
    repository, connection, instrument_id = derived_repository
    await insert_candles(
        connection,
        instrument_id,
        (0, 1, 2, 3, 4),
        nullable_quote_minute=2,
    )
    await insert_candles(connection, instrument_id, (5, 6, 8, 9))
    await insert_candles(connection, instrument_id, (10, 11, 12, 13, 14))
    end = BASE + timedelta(minutes=15)

    first_page = await repository.read_derived_candles(
        instrument_id,
        BASE,
        end,
        end,
        None,
        1,
        interval_seconds=300,
        include_open=False,
    )
    second_page = await repository.read_derived_candles(
        instrument_id,
        BASE,
        end,
        end,
        first_page[0].open_time,
        2,
        interval_seconds=300,
        include_open=False,
    )

    assert len(first_page) == 1
    first = first_page[0]
    assert first.interval_seconds == 300
    assert first.open_time == BASE
    assert first.close_time == BASE + timedelta(minutes=5)
    assert (first.open, first.high, first.low, first.close) == (
        Decimal(100),
        Decimal(114),
        Decimal(86),
        Decimal(105),
    )
    assert first.base_volume == Decimal(15)
    assert first.quote_volume is None
    assert first.trade_count == 15
    assert first.taker_buy_base_volume == Decimal("7.5")
    assert first.taker_buy_quote_volume == Decimal(75)
    assert first.is_closed is True
    assert first.source == "derived_1m"
    assert first.received_time == BASE + timedelta(minutes=4, seconds=30)
    assert [item.open_time for item in second_page] == [BASE + timedelta(minutes=10)]
    assert BASE + timedelta(minutes=5) not in {
        item.open_time for item in (*first_page, *second_page)
    }

    unaligned = await repository.read_derived_candles(
        instrument_id,
        BASE + timedelta(minutes=1),
        end,
        end,
        None,
        10,
        interval_seconds=300,
        include_open=False,
    )
    assert [item.open_time for item in unaligned] == [BASE + timedelta(minutes=10)]


@pytest.mark.database
@pytest.mark.asyncio
async def test_fifteen_minute_derived_candle_is_utc_epoch_aligned(
    derived_repository: tuple[QueryRepository, asyncpg.Connection, int],
) -> None:
    repository, connection, instrument_id = derived_repository
    await insert_candles(connection, instrument_id, tuple(range(30, 45)))
    end = BASE + timedelta(minutes=45)

    rows = await repository.read_derived_candles(
        instrument_id,
        BASE + timedelta(minutes=29),
        end,
        end,
        None,
        10,
        interval_seconds=900,
        include_open=False,
    )

    assert len(rows) == 1
    assert rows[0].interval_seconds == 900
    assert rows[0].open_time == BASE + timedelta(minutes=30)
    assert rows[0].close_time == end


@pytest.mark.database
@pytest.mark.asyncio
async def test_open_derived_bucket_requires_every_elapsed_child(
    derived_repository: tuple[QueryRepository, asyncpg.Connection, int],
) -> None:
    repository, connection, instrument_id = derived_repository
    await insert_candles(connection, instrument_id, (20, 21, 22, 23), open_minute=23)
    cutoff = BASE + timedelta(minutes=23, seconds=30)
    end = BASE + timedelta(minutes=25)

    open_rows = await repository.read_derived_candles(
        instrument_id,
        BASE + timedelta(minutes=20),
        end,
        cutoff,
        None,
        10,
        interval_seconds=300,
        include_open=True,
    )
    closed_only = await repository.read_derived_candles(
        instrument_id,
        BASE + timedelta(minutes=20),
        end,
        cutoff,
        None,
        10,
        interval_seconds=300,
        include_open=False,
    )

    assert len(open_rows) == 1
    assert open_rows[0].open_time == BASE + timedelta(minutes=20)
    assert open_rows[0].close_time == end
    assert open_rows[0].is_closed is False
    assert closed_only == ()

    await connection.execute(
        "DELETE FROM market_candles WHERE instrument_id=$1 AND open_time=$2",
        instrument_id,
        BASE + timedelta(minutes=22),
    )
    incomplete = await repository.read_derived_candles(
        instrument_id,
        BASE + timedelta(minutes=20),
        end,
        cutoff,
        None,
        10,
        interval_seconds=300,
        include_open=True,
    )
    assert incomplete == ()
