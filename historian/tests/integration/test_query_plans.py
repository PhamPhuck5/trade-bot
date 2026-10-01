from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast
from uuid import UUID

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.statistics import DurationCode
from historian.repositories.queries import QueryRepository


class _CaptureConnection:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[object, ...]]] = []

    async def fetch(self, sql: str, *arguments: object) -> list[dict[str, object]]:
        self.calls.append((sql, arguments))
        return []


class _CapturePool:
    def __init__(self, connection: _CaptureConnection) -> None:
        self.connection = connection

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        yield cast(asyncpg.Connection, self.connection)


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
    ("index_name", "count_query", "operation", "expected_fragments"),
    [
        (
            "ix_trades_series",
            "SELECT count(*) FROM market_trades",
            "trades",
            (
                "event_time >= $2 AND event_time < $3 AND event_time < $4",
                "(event_time,native_aggregate_id) > ($5,$6)",
                "ORDER BY event_time ASC,native_aggregate_id ASC",
                "LIMIT $7",
            ),
        ),
        (
            "ix_candles_series",
            "SELECT count(*) FROM market_candles",
            "candles",
            (
                "open_time >= $2 AND open_time < $3 AND open_time < $4",
                "interval_seconds=$5 AND ($6 OR is_closed)",
                "open_time > $7",
                "ORDER BY open_time ASC",
                "LIMIT $8",
            ),
        ),
        (
            "ix_funding_series",
            "SELECT count(*) FROM funding_rates",
            "funding",
            (
                "funding_time >= $2 AND funding_time < $3 AND funding_time < $4",
                "funding_time > $5",
                "ORDER BY funding_time ASC",
                "LIMIT $6",
            ),
        ),
        (
            "ix_oi_series",
            "SELECT count(*) FROM open_interest",
            "open_interest",
            (
                "sample_time >= $2 AND sample_time < $3 AND sample_time < $4",
                "resolution_seconds=$5",
                "sample_time > $6",
                "ORDER BY sample_time ASC",
                "LIMIT $7",
            ),
        ),
        (
            "ix_statistics_series",
            "SELECT count(*) FROM market_statistics",
            "statistics",
            (
                "start_time >= $2 AND start_time < $3 AND start_time < $4",
                "duration_code=$5 AND feature_schema_version=$6",
                "start_time > $7",
                "ORDER BY start_time ASC",
                "LIMIT $8",
            ),
        ),
    ],
)
async def test_query_indexes_are_plan_eligible(
    plan_db: tuple[asyncpg.Connection, int],
    index_name: str,
    count_query: str,
    operation: str,
    expected_fragments: tuple[str, ...],
) -> None:
    connection, instrument_id = plan_db
    assert await connection.fetchval(count_query) >= 128
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=4)
    cutoff = end - timedelta(minutes=1)
    after = start - timedelta(microseconds=1)
    captured = _CaptureConnection()
    repository = QueryRepository(_CapturePool(captured))
    if operation == "trades":
        await repository.read_trades(instrument_id, start, end, cutoff, (after, 0), 101)
    elif operation == "candles":
        await repository.read_candles(
            instrument_id,
            start,
            end,
            cutoff,
            after,
            101,
            interval_seconds=60,
            include_open=False,
        )
    elif operation == "funding":
        await repository.read_funding(instrument_id, start, end, cutoff, after, 101)
    elif operation == "open_interest":
        await repository.read_open_interest(
            instrument_id,
            start,
            end,
            cutoff,
            after,
            101,
            resolution_seconds=300,
        )
    elif operation == "statistics":
        await repository.read_statistics(
            instrument_id,
            start,
            end,
            cutoff,
            after,
            101,
            duration_code=DurationCode.PT1M,
            feature_schema_version=1,
        )
    else:  # pragma: no cover - parameter table is closed above
        raise AssertionError(operation)

    assert len(captured.calls) == 1
    query, arguments = captured.calls[0]
    assert all(fragment in query for fragment in expected_fragments)
    assert arguments[-1] == 101
    async with connection.transaction():
        await connection.execute("SET LOCAL enable_seqscan=off")
        raw_plan = await connection.fetchval(
            f"EXPLAIN (FORMAT JSON) {query}",  # noqa: S608 - captured repository SQL
            *arguments,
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


@pytest.mark.database
async def test_derived_candle_query_uses_bounded_series_index(
    plan_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = plan_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=2)
    cutoff = end - timedelta(minutes=1)
    captured = _CaptureConnection()
    repository = QueryRepository(_CapturePool(captured))

    await repository.read_derived_candles(
        instrument_id,
        start,
        end,
        cutoff,
        start - timedelta(microseconds=1),
        101,
        interval_seconds=300,
        include_open=False,
    )

    assert len(captured.calls) == 1
    query, arguments = captured.calls[0]
    assert all(
        fragment in query
        for fragment in (
            "instrument_id=$1 AND interval_seconds=60",
            "open_time >= $2 AND open_time < $3 AND open_time < $4",
            "date_bin",
            "bucket_start > $7",
            "ORDER BY bucket_start ASC",
            "LIMIT $8",
        )
    )
    assert arguments[-1] == 101
    async with connection.transaction():
        await connection.execute("SET LOCAL enable_seqscan=off")
        raw_plan = await connection.fetchval(
            f"EXPLAIN (FORMAT JSON) {query}",  # noqa: S608 - captured repository SQL
            *arguments,
        )
    used_indexes = _index_names(raw_plan)
    assert any(
        name == "ix_candles_series" or name.endswith("_ix_candles_series")
        for name in used_indexes
    )
