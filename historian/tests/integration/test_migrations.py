import os
from pathlib import Path

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner


@pytest.fixture
async def clean_database() -> asyncpg.Connection:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    try:
        yield connection
    finally:
        await connection.close()


@pytest.mark.database
@pytest.mark.asyncio
async def test_migrations_create_exact_schema_and_are_idempotent(
    clean_database: asyncpg.Connection,
) -> None:
    migrations_dir = Path(__file__).parents[2] / "migrations"
    runner = MigrationRunner(migrations_dir)

    await runner.run(clean_database)
    await runner.run(clean_database)

    tables = set(
        await clean_database.fetch("SELECT tablename FROM pg_tables WHERE schemaname='public'")
    )
    table_names = {row["tablename"] for row in tables}
    assert {
        "schema_migrations",
        "instruments",
        "instrument_metadata_observations",
        "collector_checkpoints",
        "ingestion_gaps",
        "archive_imports",
        "statistics_retention_state",
        "dataset_exports",
        "dataset_artifacts",
        "market_trades",
        "market_candles",
        "funding_rates",
        "open_interest",
        "market_statistics",
    } <= table_names
    assert not {"instrument_versions", "latest_market_state"} & table_names
    assert not any(name.startswith("trade_rollup_") for name in table_names)
    assert await clean_database.fetchval("SELECT count(*) FROM schema_migrations") == 8
    assert (
        await clean_database.fetchval(
            "SELECT count(*) FROM timescaledb_information.hypertables "
            "WHERE hypertable_schema='public'"
        )
        == 5
    )
    assert (
        await clean_database.fetchval(
            "SELECT count(*) FROM timescaledb_information.continuous_aggregates "
            "WHERE view_schema='public'"
        )
        == 0
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_failed_migration_transaction_does_not_record_history(
    clean_database: asyncpg.Connection, tmp_path: Path
) -> None:
    (tmp_path / "001_broken.sql").write_text(
        "CREATE TABLE transient_table(id int); SELECT missing_function();",
        encoding="utf-8",
    )

    with pytest.raises(asyncpg.UndefinedFunctionError):
        await MigrationRunner(tmp_path).run(clean_database)

    assert await clean_database.fetchval("SELECT to_regclass('public.transient_table')") is None
