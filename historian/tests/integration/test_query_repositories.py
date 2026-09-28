from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from uuid import UUID

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.errors import DatabaseUnavailable, DataInvariantError
from historian.domain.market import FeedType, MarketType
from historian.domain.query import GapStatus, InstrumentListQuery, MarketKey, PageSpec
from historian.domain.statistics import DurationCode
from historian.repositories.queries import QueryRepository


class _Pool:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        yield self.connection


class _RecordingConnection:
    def __init__(self, rows: list[dict[str, object]] | None = None) -> None:
        self.rows = rows or []
        self.calls: list[tuple[str, tuple[object, ...]]] = []

    async def fetch(self, sql: str, *arguments: object) -> list[dict[str, object]]:
        self.calls.append((sql, arguments))
        return self.rows

    async def fetchrow(self, sql: str, *arguments: object) -> dict[str, object] | None:
        self.calls.append((sql, arguments))
        return self.rows[0] if self.rows else None


class _RecordingPool:
    def __init__(self, connection: _RecordingConnection) -> None:
        self.connection = connection

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        yield cast(asyncpg.Connection, self.connection)


class _UnavailablePool:
    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        raise TimeoutError
        yield  # pragma: no cover


@pytest.fixture
async def query_db() -> AsyncIterator[tuple[asyncpg.Connection, QueryRepository, dict[str, int]]]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    ids: dict[str, int] = {}
    for symbol, native, created_at in (
        ("BTC/USDT", "BTCUSDT", datetime(2026, 1, 1, tzinfo=UTC)),
        ("ETH/USDT", "ETHUSDT", datetime(2026, 1, 2, tzinfo=UTC)),
        ("SOL/USDT", "SOLUSDT", datetime(2026, 1, 3, tzinfo=UTC)),
    ):
        ids[symbol] = await connection.fetchval(
            "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
            "quote_asset,status,created_at) VALUES('binance','spot',$1,$2,split_part($1,'/',1),"
            "'USDT','TRADING',$3) RETURNING id",
            symbol,
            native,
            created_at,
        )
    try:
        yield connection, QueryRepository(_Pool(connection)), ids
    finally:
        await connection.close()


@pytest.mark.database
async def test_instrument_identity_filters_cutoff_keyset_and_database_clock(
    query_db: tuple[asyncpg.Connection, QueryRepository, dict[str, int]],
) -> None:
    _, repository, _ = query_db
    resolved = await repository.resolve_instrument(
        MarketKey("binance", MarketType.SPOT, "BTC/USDT")
    )
    assert resolved is not None
    assert resolved.record.symbol == "BTC/USDT"
    assert (
        await repository.resolve_instrument(MarketKey("binance", MarketType.SPOT, "BTCUSDT"))
        is None
    )

    cutoff = datetime(2026, 1, 3, tzinfo=UTC)
    query = InstrumentListQuery(
        exchange="binance",
        market_type=MarketType.SPOT,
        symbols=("ETH/USDT", "BTC/USDT"),
        status="TRADING",
        page=PageSpec(limit=1),
    )
    first = await repository.list_instruments(query, cutoff, None, 2)
    assert [item.record.symbol for item in first] == ["BTC/USDT", "ETH/USDT"]
    second = await repository.list_instruments(
        query,
        cutoff,
        (first[0].record.exchange, first[0].record.market_type.value, first[0].record.symbol),
        2,
    )
    assert [item.record.symbol for item in second] == ["ETH/USDT"]
    now = await repository.database_now()
    assert now.tzinfo is not None and now.utcoffset() == timedelta(0)


@pytest.mark.database
async def test_series_and_gap_keysets_are_chronological_and_exact_once(
    query_db: tuple[asyncpg.Connection, QueryRepository, dict[str, int]],
) -> None:
    connection, repository, ids = query_db
    instrument_id = ids["BTC/USDT"]
    start = datetime(2026, 2, 1, tzinfo=UTC)
    cutoff = start + timedelta(hours=2)
    received = cutoff
    await connection.executemany(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "VALUES($1,$2,$3,100,1,100,false,'websocket',$4)",
        [(instrument_id, start, native_id, received) for native_id in (1, 2, 3)],
    )
    await connection.execute(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,open,high,"
        "low,close,base_volume,is_closed,source,source_priority,received_time) "
        "VALUES($1,60,$2::timestamptz,$2::timestamptz + interval '1 minute',"
        "100,101,99,100,1,true,'exchange_archive',20,$3)",
        instrument_id,
        start,
        received,
    )
    await connection.execute(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,open,high,"
        "low,close,base_volume,is_closed,source,source_priority,received_time) "
        "VALUES($1,60,$2::timestamptz + interval '1 minute',"
        "$2::timestamptz + interval '2 minutes',100,101,99,100,1,true,"
        "'exchange_archive',20,$3)",
        instrument_id,
        start,
        received,
    )
    await connection.execute(
        "INSERT INTO funding_rates(instrument_id,funding_time,funding_rate,source,received_time) "
        "VALUES($1,$2,0.0001,'funding_rate_rest',$3)",
        instrument_id,
        start,
        received,
    )
    await connection.execute(
        "INSERT INTO funding_rates(instrument_id,funding_time,funding_rate,source,received_time) "
        "VALUES($1,$2::timestamptz + interval '1 minute',0.0002,'funding_rate_rest',$3)",
        instrument_id,
        start,
        received,
    )
    await connection.execute(
        "INSERT INTO open_interest(instrument_id,resolution_seconds,sample_time,open_interest,"
        "source,source_priority,received_time) VALUES($1,300,$2,10,'historical_rest',20,$3)",
        instrument_id,
        start,
        received,
    )
    await connection.execute(
        "INSERT INTO open_interest(instrument_id,resolution_seconds,sample_time,open_interest,"
        "source,source_priority,received_time) VALUES($1,300,"
        "$2::timestamptz + interval '1 minute',11,'historical_rest',20,$3)",
        instrument_id,
        start,
        received,
    )
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,is_final,features,coverage) "
        "VALUES($1,'PT1M',$2::timestamptz,$2::timestamptz + interval '1 minute',1,"
        "$2::timestamptz + interval '1 minute',true,"
        '\'{"trades":{"vwap":"100"}}\',\'{"trades":{"complete":true}}\')',
        instrument_id,
        start,
    )
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,is_final,features,coverage) "
        "VALUES($1,'PT1M',$2::timestamptz + interval '1 minute',"
        "$2::timestamptz + interval '2 minutes',1,$2::timestamptz + interval '2 minutes',"
        'true,\'{"trades":{"vwap":"101"}}\',\'{"trades":{"complete":true}}\')',
        instrument_id,
        start,
    )
    gap_ids: list[UUID] = []
    for suffix in ("a", "b", "c"):
        gap_ids.append(
            await connection.fetchval(
                "INSERT INTO ingestion_gaps(stream_key,instrument_id,feed_type,gap_start,gap_end,"
                "status,reason) VALUES($1,$2,'agg_trade',$3::timestamptz,"
                "$3::timestamptz + interval '1 minute',"
                "'detected','sequence_gap') RETURNING id",
                f"stream-{suffix}",
                instrument_id,
                start,
            )
        )

    seen: list[int] = []
    after_trade: tuple[datetime, int] | None = None
    while True:
        rows = await repository.read_trades(instrument_id, start, cutoff, cutoff, after_trade, 2)
        if not rows:
            break
        page = rows[:1]
        seen.extend(row.native_aggregate_id for row in page)
        after_trade = (page[-1].event_time, page[-1].native_aggregate_id)
    assert seen == [1, 2, 3]

    candles = await repository.read_candles(
        instrument_id,
        start,
        cutoff,
        cutoff,
        None,
        2,
        interval_seconds=60,
        include_open=False,
    )
    candle_next = await repository.read_candles(
        instrument_id,
        start,
        cutoff,
        cutoff,
        candles[0].open_time,
        2,
        interval_seconds=60,
        include_open=False,
    )
    assert [row.open_time for row in (candles[0], *candle_next)] == [
        start,
        start + timedelta(minutes=1),
    ]
    funding = await repository.read_funding(instrument_id, start, cutoff, cutoff, None, 2)
    funding_next = await repository.read_funding(
        instrument_id, start, cutoff, cutoff, funding[0].funding_time, 2
    )
    assert [row.funding_time for row in (funding[0], *funding_next)] == [
        start,
        start + timedelta(minutes=1),
    ]
    oi = await repository.read_open_interest(
        instrument_id,
        start,
        cutoff,
        cutoff,
        None,
        2,
        resolution_seconds=300,
    )
    oi_next = await repository.read_open_interest(
        instrument_id,
        start,
        cutoff,
        cutoff,
        oi[0].sample_time,
        2,
        resolution_seconds=300,
    )
    assert [row.sample_time for row in (oi[0], *oi_next)] == [
        start,
        start + timedelta(minutes=1),
    ]
    statistics = await repository.read_statistics(
        instrument_id,
        start,
        cutoff,
        cutoff,
        None,
        2,
        duration_code=DurationCode.PT1M,
        feature_schema_version=1,
    )
    assert statistics[0].features == {"trades": {"vwap": "100"}}
    statistics_next = await repository.read_statistics(
        instrument_id,
        start,
        cutoff,
        cutoff,
        statistics[0].start_time,
        2,
        duration_code=DurationCode.PT1M,
        feature_schema_version=1,
    )
    assert [row.start_time for row in (statistics[0], *statistics_next)] == [
        start,
        start + timedelta(minutes=1),
    ]

    seen_gaps: list[UUID] = []
    after_gap: tuple[datetime, UUID] | None = None
    while True:
        gaps = await repository.read_gaps(
            instrument_id,
            start,
            cutoff,
            cutoff,
            after_gap,
            2,
            feed_types=(FeedType.AGG_TRADE,),
            statuses=(GapStatus.DETECTED,),
        )
        if not gaps:
            break
        page = gaps[:1]
        assert page[0].gap_id is not None
        seen_gaps.append(page[0].gap_id)
        after_gap = (page[0].start, page[0].gap_id)
    assert seen_gaps == sorted(gap_ids)


@pytest.mark.database
async def test_latest_prices_and_authoritative_retention_reads(
    query_db: tuple[asyncpg.Connection, QueryRepository, dict[str, int]],
) -> None:
    connection, repository, ids = query_db
    instrument_id = ids["BTC/USDT"]
    no_trade_id = ids["ETH/USDT"]
    retained_from = datetime(2026, 3, 1, tzinfo=UTC)
    as_of = retained_from + timedelta(minutes=1)
    await connection.executemany(
        "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) VALUES($1,$2)",
        [(instrument_id, retained_from), (no_trade_id, retained_from)],
    )
    await connection.execute(
        "INSERT INTO statistics_retention_state(instrument_id,duration_code,"
        "feature_schema_version,eol_through) VALUES($1,'PT1H',1,$2)",
        instrument_id,
        retained_from,
    )
    await connection.execute(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "VALUES($1,$2,1,123.45,1,123.45,false,'websocket',$3)",
        instrument_id,
        as_of + timedelta(seconds=2),
        as_of,
    )
    await connection.execute(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,open,high,"
        "low,close,base_volume,is_closed,source,source_priority,received_time) VALUES($1,60,$2,"
        "$2::timestamptz + interval '1 minute',999,999,999,999,1,true,"
        "'exchange_archive',20,$2::timestamptz)",
        instrument_id,
        as_of + timedelta(minutes=1),
    )
    resolved = [
        item
        for key in (
            MarketKey("binance", MarketType.SPOT, "BTC/USDT"),
            MarketKey("binance", MarketType.SPOT, "ETH/USDT"),
        )
        if (item := await repository.resolve_instrument(key)) is not None
    ]
    prices = await repository.latest_trade_prices(resolved, as_of)
    assert set(prices) == {instrument_id}
    assert prices[instrument_id].price == Decimal("123.450000000000000000")
    assert prices[instrument_id].source == "agg_trade"
    assert prices[instrument_id].age_seconds == 0
    assert await repository.raw_trade_retained_from(instrument_id) == retained_from
    assert await repository.raw_trade_retained_from(ids["SOL/USDT"]) is None
    assert (
        await repository.statistics_retained_from(instrument_id, DurationCode.PT1H, 1)
        == retained_from
    )
    assert await repository.statistics_retained_from(instrument_id, DurationCode.PT1M, 1) is None


@pytest.mark.database
async def test_archive_coverage_pending_is_scoped_by_instrument_type_and_overlap(
    query_db: tuple[asyncpg.Connection, QueryRepository, dict[str, int]],
) -> None:
    connection, repository, ids = query_db
    start = datetime(2026, 3, 1, tzinfo=UTC)
    end = start + timedelta(days=1)
    await connection.execute(
        "INSERT INTO archive_imports(instrument_id,data_type,resolution,period_kind,period_start,"
        "period_end,source_url,status) VALUES($1,'aggTrades','','daily',$2,$3,$4,'pending')",
        ids["BTC/USDT"],
        start,
        end,
        "https://example.invalid/archive.zip",
    )

    assert await repository.archive_coverage_pending(
        ids["BTC/USDT"], start, end, data_types=("aggTrades",)
    )
    assert not await repository.archive_coverage_pending(
        ids["BTC/USDT"], start, end, data_types=("klines",)
    )
    assert not await repository.archive_coverage_pending(
        ids["ETH/USDT"], start, end, data_types=("aggTrades",)
    )
    assert not await repository.archive_coverage_pending(
        ids["BTC/USDT"], end, end + timedelta(days=1), data_types=("aggTrades",)
    )


@pytest.mark.asyncio
async def test_repository_sql_uses_bound_keysets_exact_limit_and_no_offset() -> None:
    connection = _RecordingConnection()
    repository = QueryRepository(_RecordingPool(connection))
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=1)
    after = start + timedelta(minutes=1)
    instrument_query = InstrumentListQuery(page=PageSpec(limit=500))
    await repository.list_instruments(instrument_query, end, None, 501)
    await repository.list_instruments(
        instrument_query,
        end,
        ("binance", "spot", "BTC/USDT"),
        501,
    )
    await repository.read_trades(1, start, end, end, None, 501)
    await repository.read_trades(1, start, end, end, (after, 7), 501)
    await repository.read_candles(
        1,
        start,
        end,
        end,
        after,
        501,
        interval_seconds=60,
        include_open=False,
    )
    await repository.read_funding(1, start, end, end, after, 501)
    await repository.read_open_interest(
        1,
        start,
        end,
        end,
        after,
        501,
        resolution_seconds=300,
    )
    await repository.read_statistics(
        1,
        start,
        end,
        end,
        after,
        501,
        duration_code=DurationCode.PT1M,
        feature_schema_version=1,
    )
    await repository.read_gaps(
        1,
        start,
        end,
        end,
        (after, UUID(int=1)),
        501,
        feed_types=(FeedType.AGG_TRADE,),
        statuses=(GapStatus.DETECTED,),
    )
    assert len(connection.calls) == 9
    assert (
        "(instrument.exchange,instrument.market_type,instrument.symbol)"
        not in connection.calls[0][0]
    )
    assert (
        "(instrument.exchange,instrument.market_type,instrument.symbol)" in connection.calls[1][0]
    )
    assert "(event_time,native_aggregate_id)" not in connection.calls[2][0]
    assert "(event_time,native_aggregate_id)" in connection.calls[3][0]
    for sql, arguments in connection.calls:
        assert "OFFSET" not in sql.upper()
        assert arguments[-1] == 501


@pytest.mark.asyncio
async def test_repository_sanitizes_database_unavailable_and_corrupt_rows() -> None:
    repository = QueryRepository(_UnavailablePool())
    with pytest.raises(DatabaseUnavailable) as unavailable:
        await repository.raw_trade_retained_from(1)
    assert unavailable.value.__cause__ is None

    corrupt = QueryRepository(_RecordingPool(_RecordingConnection([{"retained_from": "bad"}])))
    with pytest.raises(DataInvariantError) as invariant:
        await corrupt.raw_trade_retained_from(1)
    assert invariant.value.__cause__ is None
