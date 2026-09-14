import asyncio
import json
import os
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.statistics import (
    Bucket,
    DurationCode,
    TradeCoverage,
    TradeFeatures,
    TradeNamespaceWrite,
)
from historian.repositories.statistics import StatisticsRepository


@pytest.fixture
async def statistics_db() -> AsyncIterator[tuple[str, asyncpg.Connection, int]]:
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
    try:
        yield dsn, connection, instrument_id
    finally:
        await connection.close()


def _write(instrument_id: int, *, terminal: bool = True) -> TradeNamespaceWrite:
    start = datetime(2025, 1, 1, tzinfo=UTC)
    return TradeNamespaceWrite(
        instrument_id=instrument_id,
        bucket=Bucket(DurationCode.PT1M, start, start + timedelta(minutes=1)),
        feature_schema_version=1,
        source_cutoff=start + timedelta(seconds=50),
        features=TradeFeatures(
            open=Decimal("100.00"),
            high=Decimal("110"),
            low=Decimal("100"),
            close=Decimal("110.0"),
            vwap=Decimal("106.6666666666666666666666667"),
            base_volume=Decimal("3.0"),
            quote_volume=Decimal("320.00"),
            taker_buy_base_volume=Decimal("1"),
            taker_sell_base_volume=Decimal("2"),
            aggregate_event_count=2,
            underlying_trade_count=4,
            first_sequence=11,
            last_sequence=12,
            min_quantity=Decimal("1"),
            max_quantity=Decimal("2"),
            mean_quantity=Decimal("1.5"),
            min_notional=Decimal("100"),
            max_notional=Decimal("220"),
            mean_notional=Decimal("160"),
        ),
        coverage=TradeCoverage(
            state="verified" if terminal else "provisional",
            terminal=terminal,
            complete=terminal,
            source="binance_archive" if terminal else "live_recent",
            source_checksum="a" * 64 if terminal else None,
            archive_import_ids=("00000000-0000-0000-0000-000000000001",) if terminal else (),
            first_event_time=start + timedelta(seconds=10),
            last_event_time=start + timedelta(seconds=40),
            known_gap_ids=(),
        ),
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_statistics_replace_is_canonical_idempotent_and_preserves_siblings(
    statistics_db: tuple[str, asyncpg.Connection, int],
) -> None:
    _, connection, instrument_id = statistics_db
    write = _write(instrument_id)
    sibling_cutoff = write.bucket.end
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,features,coverage) VALUES($1,'PT1M',$2,$3,1,$3,"
        '\'{"candles":{"close":"99"}}\'::jsonb,'
        '\'{"candles":{"terminal":true,"source_cutoff":"2025-01-01T00:01:00Z"}}\'::jsonb)',
        instrument_id,
        write.bucket.start,
        write.bucket.end,
    )
    repository = StatisticsRepository()

    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection, write, required_namespaces=frozenset({"trades", "candles"})
        )
    first = await connection.fetchrow(
        "SELECT features::text,coverage::text,source_cutoff,is_final FROM market_statistics"
    )
    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection, write, required_namespaces=frozenset({"trades", "candles"})
        )
    retry = await connection.fetchrow(
        "SELECT features::text,coverage::text,source_cutoff,is_final FROM market_statistics"
    )

    features = json.loads(first["features"])
    coverage = json.loads(first["coverage"])
    assert retry["features"] == first["features"]
    assert retry["coverage"] == first["coverage"]
    assert features["candles"] == {"close": "99"}
    assert features["trades"]["open"] == "100"
    assert coverage["trades"]["source_cutoff"] == "2025-01-01T00:00:50Z"
    assert first["source_cutoff"] == sibling_cutoff
    assert first["is_final"] is True
    children = await repository.load_children(
        connection,
        instrument_id=instrument_id,
        child_duration=DurationCode.PT1M,
        start=write.bucket.start,
        end=write.bucket.end,
        feature_schema_version=1,
    )
    assert children == (write,)

    changed = replace(
        write,
        features=replace(write.features, close=Decimal("90"), quote_volume=Decimal("300")),
        coverage=replace(write.coverage, terminal=False, state="provisional", complete=False),
    )
    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection, changed, required_namespaces=frozenset({"trades", "candles"})
        )
    updated = await connection.fetchrow(
        "SELECT features::text,coverage::text,is_final FROM market_statistics"
    )
    assert json.loads(updated["features"])["trades"]["quote_volume"] == "300"
    assert json.loads(updated["features"])["candles"] == {"close": "99"}
    assert updated["is_final"] is False

    missing_sibling = replace(
        write,
        bucket=Bucket(
            DurationCode.PT1M,
            write.bucket.end,
            write.bucket.end + timedelta(minutes=1),
        ),
        source_cutoff=write.bucket.end + timedelta(seconds=50),
        coverage=replace(
            write.coverage,
            first_event_time=write.bucket.end + timedelta(seconds=10),
            last_event_time=write.bucket.end + timedelta(seconds=40),
        ),
    )
    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection,
            missing_sibling,
            required_namespaces=frozenset({"trades", "candles"}),
        )
    assert (
        await connection.fetchval(
            "SELECT is_final FROM market_statistics WHERE start_time=$1",
            missing_sibling.bucket.start,
        )
        is False
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_statistics_same_key_writers_serialize(
    statistics_db: tuple[str, asyncpg.Connection, int],
) -> None:
    dsn, first_connection, instrument_id = statistics_db
    second_connection = await asyncpg.connect(dsn)
    repository = StatisticsRepository()
    first_write = _write(instrument_id)
    second_write = replace(first_write, features=replace(first_write.features, close=Decimal("90")))
    first_transaction = first_connection.transaction()
    await first_transaction.start()
    await repository.replace_trades_namespace(
        first_connection, first_write, required_namespaces=frozenset({"trades"})
    )

    async def replace_second() -> None:
        async with second_connection.transaction():
            await repository.replace_trades_namespace(
                second_connection,
                second_write,
                required_namespaces=frozenset({"trades"}),
            )

    second_task = asyncio.create_task(replace_second())
    await asyncio.sleep(0.05)
    assert not second_task.done()
    await first_transaction.commit()
    await asyncio.wait_for(second_task, timeout=2)
    try:
        stored_close = await second_connection.fetchval(
            "SELECT features->'trades'->>'close' FROM market_statistics"
        )
        assert stored_close == "90"
    finally:
        await second_connection.close()


@pytest.mark.database
@pytest.mark.asyncio
async def test_statistics_rejects_unaligned_or_non_utc_buckets_before_sql(
    statistics_db: tuple[str, asyncpg.Connection, int],
) -> None:
    _, connection, instrument_id = statistics_db
    write = _write(instrument_id)
    repository = StatisticsRepository()
    unaligned = replace(
        write,
        bucket=replace(
            write.bucket,
            start=write.bucket.start + timedelta(seconds=1),
        ),
    )
    non_utc = replace(write, source_cutoff=write.source_cutoff.replace(tzinfo=None))

    with pytest.raises(ValueError, match="bucket_must_be_aligned"):
        await repository.replace_trades_namespace(
            connection, unaligned, required_namespaces=frozenset({"trades"})
        )
    with pytest.raises(ValueError, match="timestamp_must_be_utc"):
        await repository.replace_trades_namespace(
            connection, non_utc, required_namespaces=frozenset({"trades"})
        )
