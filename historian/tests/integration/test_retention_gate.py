import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner


@pytest.fixture
async def retention_db() -> AsyncIterator[tuple[asyncpg.Connection, int]]:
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
        yield connection, instrument_id
    finally:
        await connection.close()


async def blocker_codes(connection: asyncpg.Connection, start: datetime, end: datetime) -> set[str]:
    rows = await connection.fetch(
        "SELECT blocker_code FROM historian_trade_retention_blockers($1::timestamptz,"
        "$2::timestamptz)",
        start,
        end,
    )
    return {row["blocker_code"] for row in rows}


@pytest.mark.database
@pytest.mark.asyncio
async def test_retention_requires_archive_final_minutes_and_resolved_gaps(
    retention_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = retention_db
    start = datetime(2024, 1, 1, tzinfo=UTC)
    end = datetime(2024, 1, 2, tzinfo=UTC)
    await connection.execute(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "VALUES($1,$2::timestamptz,1,100,1,100,false,'websocket',now())",
        instrument_id,
        start,
    )
    assert await blocker_codes(connection, start, end) == {
        "archive_not_complete",
        "statistics_not_final",
    }

    await connection.execute(
        "INSERT INTO archive_imports(instrument_id,data_type,period_kind,period_start,period_end,"
        "source_url,status) VALUES($1,'aggTrades','daily',$2::timestamptz,$3::timestamptz,"
        "'fixture','completed')",
        instrument_id,
        start,
        end,
    )
    await connection.execute(
        "INSERT INTO ingestion_gaps(stream_key,instrument_id,feed_type,gap_start,gap_end,status,"
        "reason) VALUES('s',$1,'aggTrades',$2::timestamptz,$3::timestamptz,'detected','test')",
        instrument_id,
        start,
        end,
    )
    assert await blocker_codes(connection, start, end) == {
        "unresolved_gap",
        "statistics_not_final",
    }

    await connection.execute("UPDATE ingestion_gaps SET status='resolved',resolved_at=now()")
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,is_final,coverage) "
        "SELECT $1,'PT1M',minute,minute + interval '1 minute',1,minute + interval '1 minute',"
        'true,\'{"trades":{"complete":true,"state":"verified"}}\'::jsonb '
        "FROM generate_series($2::timestamptz,$3::timestamptz - interval '1 minute',"
        "interval '1 minute') AS minute",
        instrument_id,
        start,
        end,
    )
    assert await blocker_codes(connection, start, end) == set()

    unrelated_instrument_id = await connection.fetchval(
        "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
        "quote_asset,status) VALUES('binance','spot','ETH/USDT','ETHUSDT','ETH','USDT',"
        "'TRADING') RETURNING id"
    )
    await connection.execute(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "VALUES($1,$2::timestamptz,2,200,1,200,false,'websocket',now())",
        unrelated_instrument_id,
        start,
    )
    await connection.execute(
        "INSERT INTO archive_imports(instrument_id,data_type,period_kind,period_start,period_end,"
        "source_url,status) VALUES($1,'aggTrades','daily',$2::timestamptz,$3::timestamptz,"
        "'fixture-eth','completed')",
        unrelated_instrument_id,
        start,
        end,
    )
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,is_final,coverage) "
        "SELECT $1,'PT1M',minute,minute + interval '1 minute',1,minute + interval '1 minute',"
        'true,\'{"trades":{"complete":true,"state":"verified"}}\'::jsonb '
        "FROM generate_series($2::timestamptz,$3::timestamptz - interval '1 minute',"
        "interval '1 minute') AS minute",
        unrelated_instrument_id,
        start,
        end,
    )
    await connection.executemany(
        "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) VALUES($1,$2)",
        [(instrument_id, start - timedelta(days=1)), (unrelated_instrument_id, start)],
    )

    await connection.execute(
        "CALL historian_drop_trade_range($1::timestamptz,$2::timestamptz)", start, end
    )
    assert await connection.fetchval("SELECT count(*) FROM market_trades") == 0
    assert await connection.fetchval("SELECT count(*) FROM market_statistics") == 2880
    retention_state = {
        row["instrument_id"]: row["retained_from"]
        for row in await connection.fetch(
            "SELECT instrument_id,retained_from FROM raw_trade_retention_state"
        )
    }
    assert retention_state == {instrument_id: end, unrelated_instrument_id: end}


@pytest.mark.database
@pytest.mark.asyncio
async def test_retention_rejects_invalid_or_non_day_range(
    retention_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, _ = retention_db
    with pytest.raises(asyncpg.RaiseError):
        await connection.execute(
            "CALL historian_drop_trade_range('2024-01-01 01:00Z','2024-01-02 01:00Z')"
        )
    with pytest.raises(asyncpg.RaiseError):
        await connection.fetch("SELECT * FROM historian_trade_retention_blockers(now(),now())")


@pytest.mark.database
@pytest.mark.asyncio
async def test_retention_failure_after_chunk_drop_rolls_back_rows_and_floor(
    retention_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = retention_db
    start = datetime(2024, 2, 1, tzinfo=UTC)
    end = datetime(2024, 2, 2, tzinfo=UTC)
    await connection.execute(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "VALUES($1,$2,1,100,1,100,false,'websocket',now())",
        instrument_id,
        start,
    )
    await connection.execute(
        "INSERT INTO archive_imports(instrument_id,data_type,period_kind,period_start,period_end,"
        "source_url,status) VALUES($1,'aggTrades','daily',$2,$3,'fixture','completed')",
        instrument_id,
        start,
        end,
    )
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,is_final,coverage) "
        "SELECT $1,'PT1M',minute,minute + interval '1 minute',1,minute + interval '1 minute',"
        'true,\'{"trades":{"complete":true,"state":"verified"}}\'::jsonb '
        "FROM generate_series($2::timestamptz,$3::timestamptz - interval '1 minute',"
        "interval '1 minute') AS minute",
        instrument_id,
        start,
        end,
    )
    await connection.execute(
        "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) VALUES($1,$2)",
        instrument_id,
        start,
    )
    await connection.execute(
        "CREATE FUNCTION fail_retention_floor_update() RETURNS trigger LANGUAGE plpgsql AS $$ "
        "BEGIN RAISE EXCEPTION 'injected retention failure'; END $$; "
        "CREATE TRIGGER fail_retention_floor BEFORE UPDATE ON raw_trade_retention_state "
        "FOR EACH ROW EXECUTE FUNCTION fail_retention_floor_update()"
    )

    with pytest.raises(asyncpg.RaiseError, match="injected retention failure"):
        await connection.execute("CALL historian_drop_trade_range($1,$2)", start, end)

    assert await connection.fetchval("SELECT count(*) FROM market_trades") == 1
    assert (
        await connection.fetchval(
            "SELECT retained_from FROM raw_trade_retention_state WHERE instrument_id=$1",
            instrument_id,
        )
        == start
    )
