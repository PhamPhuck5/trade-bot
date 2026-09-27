from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner


@pytest.fixture
async def plan_db() -> AsyncIterator[tuple[asyncpg.Connection, int]]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    instrument_id = await connection.fetchval(
        "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
        "quote_asset,status) VALUES('binance','spot','BTC/USDT','BTCUSDT','BTC','USDT',"
        "'TRADING') RETURNING id"
    )
    event_time = datetime(2026, 1, 1, tzinfo=UTC)
    await connection.execute(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "SELECT $1,$2,sequence,100,1,100,false,'websocket',$2 "
        "FROM generate_series(1,128) AS sequence",
        instrument_id,
        event_time,
    )
    await connection.execute(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,open,high,"
        "low,close,base_volume,is_closed,source,source_priority,received_time) "
        "SELECT $1,60,$2::timestamptz + sequence * interval '1 minute',"
        "$2::timestamptz + (sequence + 1) * interval '1 minute',100,100,100,100,1,true,"
        "'exchange_archive',20,$2::timestamptz FROM generate_series(0,127) AS sequence",
        instrument_id,
        event_time,
    )
    await connection.execute(
        "INSERT INTO funding_rates(instrument_id,funding_time,funding_rate,source,received_time) "
        "SELECT $1,$2::timestamptz + sequence * interval '1 minute',0.0001,"
        "'funding_rate_rest',$2::timestamptz FROM generate_series(0,127) AS sequence",
        instrument_id,
        event_time,
    )
    await connection.execute(
        "INSERT INTO open_interest(instrument_id,resolution_seconds,sample_time,open_interest,"
        "source,source_priority,received_time) SELECT $1,300,"
        "$2::timestamptz + sequence * interval '1 minute',10,'historical_rest',20,"
        "$2::timestamptz FROM generate_series(0,127) AS sequence",
        instrument_id,
        event_time,
    )
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,is_final) SELECT $1,'PT1M',"
        "$2::timestamptz + sequence * interval '1 minute',"
        "$2::timestamptz + (sequence + 1) * interval '1 minute',1,"
        "$2::timestamptz + (sequence + 1) * interval '1 minute',true "
        "FROM generate_series(0,127) AS sequence",
        instrument_id,
        event_time,
    )
    await connection.execute(
        "INSERT INTO ingestion_gaps(stream_key,instrument_id,feed_type,gap_start,gap_end,status,"
        "reason) VALUES('plan',$1,'agg_trade',$2::timestamptz,"
        "$2::timestamptz + interval '1 minute','detected','sequence_gap')",
        instrument_id,
        event_time,
    )
    try:
        yield connection, instrument_id
    finally:
        await connection.close()


def _index_names(plan: object) -> set[str]:
    if isinstance(plan, str):
        if not plan.lstrip().startswith(("[", "{")):
            return set()
        plan = json.loads(plan)
    if isinstance(plan, list):
        return set().union(*(_index_names(item) for item in plan))
    if not isinstance(plan, dict):
        return set()
    names = {value for key, value in plan.items() if key == "Index Name" and isinstance(value, str)}
    return names | set().union(*(_index_names(value) for value in plan.values()))


@pytest.mark.database
@pytest.mark.parametrize(
    ("index_name", "count_query", "query"),
    [
        (
            "ix_trades_series",
            "SELECT count(*) FROM market_trades",
            "SELECT * FROM market_trades WHERE instrument_id=$1 AND event_time >= $2 "
            "ORDER BY event_time,native_aggregate_id LIMIT 2",
        ),
        (
            "ix_candles_series",
            "SELECT count(*) FROM market_candles",
            "SELECT * FROM market_candles WHERE instrument_id=$1 AND interval_seconds=60 "
            "AND open_time >= $2 ORDER BY open_time LIMIT 2",
        ),
        (
            "ix_funding_series",
            "SELECT count(*) FROM funding_rates",
            "SELECT * FROM funding_rates WHERE instrument_id=$1 AND funding_time >= $2 "
            "ORDER BY funding_time LIMIT 2",
        ),
        (
            "ix_oi_series",
            "SELECT count(*) FROM open_interest",
            "SELECT * FROM open_interest WHERE instrument_id=$1 AND resolution_seconds=300 "
            "AND sample_time >= $2 ORDER BY sample_time LIMIT 2",
        ),
        (
            "ix_statistics_series",
            "SELECT count(*) FROM market_statistics",
            "SELECT * FROM market_statistics WHERE instrument_id=$1 "
            "AND duration_code='PT1M' AND feature_schema_version=1 "
            "AND start_time >= $2 ORDER BY start_time LIMIT 2",
        ),
    ],
)
async def test_query_indexes_are_plan_eligible(
    plan_db: tuple[asyncpg.Connection, int], index_name: str, count_query: str, query: str
) -> None:
    connection, instrument_id = plan_db
    assert await connection.fetchval(count_query) >= 128
    async with connection.transaction():
        await connection.execute("SET LOCAL enable_seqscan=off")
        raw_plan = await connection.fetchval(
            f"EXPLAIN (FORMAT JSON) {query}",  # noqa: S608 - fixed test-only SQL table
            instrument_id,
            datetime(2026, 1, 1, tzinfo=UTC),
        )
    used_indexes = _index_names(raw_plan)
    assert any(name == index_name or name.endswith(f"_{index_name}") for name in used_indexes)


@pytest.mark.database
async def test_gap_overlap_cutoff_keyset_query_uses_gap_index(
    plan_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = plan_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=2)
    cutoff = end - timedelta(minutes=1)
    await connection.executemany(
        "INSERT INTO ingestion_gaps(stream_key,instrument_id,feed_type,gap_start,gap_end,status,"
        "reason) VALUES($1,$2,'agg_trade',$3,$4,'detected','sequence_gap')",
        [
            (
                f"plan-gap-{offset}",
                instrument_id,
                start + timedelta(seconds=offset),
                start + timedelta(seconds=offset + 120),
            )
            for offset in range(1, 257)
        ],
    )
    query = (
        "SELECT id,feed_type,gap_start,gap_end,first_sequence,last_sequence,status,reason "
        "FROM ingestion_gaps WHERE instrument_id=$1 AND gap_start < $3 AND gap_end > $2 "
        "AND gap_start < $4 AND (gap_start,id) > ($5,$6) "
        "ORDER BY gap_start ASC,id ASC LIMIT $7"
    )
    assert "gap_start < $3 AND gap_end > $2" in query
    assert "gap_start < $4" in query
    assert "(gap_start,id) > ($5,$6)" in query

    async with connection.transaction():
        await connection.execute("SET LOCAL enable_seqscan=off")
        raw_plan = await connection.fetchval(
            f"EXPLAIN (FORMAT JSON) {query}",  # noqa: S608 - fixed test-only SQL shape
            instrument_id,
            start,
            end,
            cutoff,
            start,
            UUID(int=0),
            101,
        )

    assert "ix_ingestion_gaps_query" in _index_names(raw_plan)
