import os
from pathlib import Path
from typing import cast

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.db.schema import verify_schema


@pytest.fixture
async def schema_db() -> asyncpg.Connection:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    try:
        yield connection
    finally:
        await connection.close()


async def insert_instrument(connection: asyncpg.Connection) -> int:
    return cast(
        int,
        await connection.fetchval(
            "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
            "quote_asset,status) VALUES('binance','spot','BTC/USDT','BTCUSDT','BTC','USDT',"
            "'TRADING') RETURNING id"
        ),
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_schema_verifier_and_required_indexes(schema_db: asyncpg.Connection) -> None:
    await verify_schema(schema_db)
    index_names = {
        row["indexname"]
        for row in await schema_db.fetch(
            "SELECT indexname FROM pg_indexes WHERE schemaname='public'"
        )
    }
    assert {
        "ix_trades_series",
        "ix_candles_series",
        "ix_funding_series",
        "ix_oi_series",
        "ix_statistics_series",
        "ix_statistics_recompute",
        "ix_statistics_eol",
        "ix_dataset_exports_claim",
        "ix_dataset_artifacts_export",
    } <= index_names


@pytest.mark.database
@pytest.mark.asyncio
async def test_export_tables_keep_phase_nine_lifecycle_contract(
    schema_db: asyncpg.Connection,
) -> None:
    export_columns = {
        row["column_name"]
        for row in await schema_db.fetch(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='dataset_exports'"
        )
    }
    artifact_columns = {
        row["column_name"]
        for row in await schema_db.fetch(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='dataset_artifacts'"
        )
    }
    assert {"request", "progress", "manifest", "heartbeat_at", "next_attempt_at"} <= export_columns
    assert {"relative_path", "partition_values", "sha256", "deleted_at"} <= artifact_columns


@pytest.mark.database
@pytest.mark.asyncio
async def test_core_numeric_json_and_range_constraints(schema_db: asyncpg.Connection) -> None:
    with pytest.raises(asyncpg.CheckViolationError):
        await schema_db.execute(
            "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
            "quote_asset,status,tick_size) VALUES('x','spot','A/B','AB','A','B','ON',-1)"
        )
    with pytest.raises(asyncpg.CheckViolationError):
        await schema_db.execute(
            "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
            "quote_asset,status,metadata) VALUES('x','spot','A/B','AB','A','B','ON','[]')"
        )

    instrument_id = await insert_instrument(schema_db)
    with pytest.raises(asyncpg.CheckViolationError):
        await schema_db.execute(
            "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,"
            "quantity,quote_quantity,buyer_is_maker,source,received_time) "
            "VALUES($1,now(),1,0,1,0,false,'websocket',now())",
            instrument_id,
        )
    with pytest.raises(asyncpg.CheckViolationError):
        await schema_db.execute(
            "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,"
            "open,high,low,close,base_volume,is_closed,source,source_priority,received_time) "
            "VALUES($1,60,'2024-01-01Z','2024-01-01 00:01Z',10,9,8,9,0,true,"
            "'exchange_rest',20,now())",
            instrument_id,
        )
    export_id = await schema_db.fetchval(
        "INSERT INTO dataset_exports(status,request) VALUES('pending','{}') RETURNING id"
    )
    with pytest.raises(asyncpg.CheckViolationError):
        await schema_db.execute(
            "INSERT INTO dataset_artifacts(export_id,data_type,relative_path,byte_size,"
            "row_count,sha256) VALUES($1,'trades','safe/../secret',1,1,$2)",
            export_id,
            "a" * 64,
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_max_supported_numeric_precision_round_trips(schema_db: asyncpg.Connection) -> None:
    instrument_id = await insert_instrument(schema_db)
    price = "99999999999999999999.123456789012345678"
    await schema_db.execute(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "VALUES($1,'2024-01-01Z',1,$2,1,0,false,'websocket',now())",
        instrument_id,
        price,
    )
    assert str(await schema_db.fetchval("SELECT price FROM market_trades")) == price


@pytest.mark.database
@pytest.mark.asyncio
async def test_raw_trade_retention_state_has_exact_key_and_reference_contract(
    schema_db: asyncpg.Connection,
) -> None:
    columns = await schema_db.fetch(
        "SELECT column_name,is_nullable FROM information_schema.columns "
        "WHERE table_schema='public' AND table_name='raw_trade_retention_state' "
        "ORDER BY ordinal_position"
    )
    assert [(row["column_name"], row["is_nullable"]) for row in columns] == [
        ("instrument_id", "NO"),
        ("retained_from", "NO"),
        ("updated_at", "NO"),
    ]
    constraints = {
        row["contype"]: row["definition"]
        for row in await schema_db.fetch(
            "SELECT constraint_type.contype::text AS contype,"
            "pg_get_constraintdef(constraint_type.oid) AS definition "
            "FROM pg_constraint AS constraint_type "
            "WHERE constraint_type.conrelid='raw_trade_retention_state'::regclass"
        )
    }
    assert constraints["p"] == "PRIMARY KEY (instrument_id)"
    assert constraints["f"] == (
        "FOREIGN KEY (instrument_id) REFERENCES instruments(id) ON DELETE RESTRICT"
    )
