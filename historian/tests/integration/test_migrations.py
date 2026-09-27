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
        "raw_trade_retention_state",
    } <= table_names
    assert not {"instrument_versions", "latest_market_state"} & table_names
    assert not any(name.startswith("trade_rollup_") for name in table_names)
    assert await clean_database.fetchval("SELECT count(*) FROM schema_migrations") == 10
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


@pytest.mark.database
@pytest.mark.asyncio
async def test_migration_009_is_forward_only_and_idempotent(
    clean_database: asyncpg.Connection, tmp_path: Path
) -> None:
    migrations_dir = Path(__file__).parents[2] / "migrations"
    for path in sorted(migrations_dir.glob("00[1-8]_*.sql")):
        (tmp_path / path.name).write_bytes(path.read_bytes())

    await MigrationRunner(tmp_path).run(clean_database)
    existing_history = await clean_database.fetch(
        "SELECT version,name,sha256,applied_at FROM schema_migrations ORDER BY version"
    )
    existing_indexes = await clean_database.fetch(
        "SELECT indexname,indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY indexname"
    )
    existing_gap_constraints = await clean_database.fetch(
        "SELECT conname,pg_get_constraintdef(oid) AS definition FROM pg_constraint "
        "WHERE conrelid='ingestion_gaps'::regclass ORDER BY conname"
    )

    migration_009 = migrations_dir / "009_raw_trade_retention_state.sql"
    (tmp_path / migration_009.name).write_bytes(migration_009.read_bytes())
    runner = MigrationRunner(tmp_path)
    applied = await runner.run(clean_database)
    history_after_009 = await clean_database.fetch(
        "SELECT version,name,sha256,applied_at FROM schema_migrations "
        "WHERE version <= 8 ORDER BY version"
    )
    indexes_after_009 = await clean_database.fetch(
        "SELECT indexname,indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY indexname"
    )
    gap_constraints_after_009 = await clean_database.fetch(
        "SELECT conname,pg_get_constraintdef(oid) AS definition FROM pg_constraint "
        "WHERE conrelid='ingestion_gaps'::regclass ORDER BY conname"
    )

    assert [migration.version for migration in applied] == [9]
    assert history_after_009 == existing_history
    assert all(index in indexes_after_009 for index in existing_indexes)
    assert gap_constraints_after_009 == existing_gap_constraints
    assert await runner.run(clean_database) == ()


@pytest.mark.database
@pytest.mark.asyncio
async def test_migration_010_is_forward_only_and_idempotent(
    clean_database: asyncpg.Connection, tmp_path: Path
) -> None:
    migrations_dir = Path(__file__).parents[2] / "migrations"
    for path in sorted(migrations_dir.glob("00[1-9]_*.sql")):
        (tmp_path / path.name).write_bytes(path.read_bytes())

    await MigrationRunner(tmp_path).run(clean_database)
    existing_history = await clean_database.fetch(
        "SELECT version,name,sha256,applied_at FROM schema_migrations ORDER BY version"
    )

    runner = MigrationRunner(migrations_dir)
    applied = await runner.run(clean_database)

    assert [migration.version for migration in applied] == [10]
    assert (
        await clean_database.fetch(
            "SELECT version,name,sha256,applied_at FROM schema_migrations WHERE version <= 9 "
            "ORDER BY version"
        )
        == existing_history
    )
    assert await clean_database.fetchval(
        "SELECT indexdef FROM pg_indexes WHERE schemaname='public' "
        "AND indexname='ix_ingestion_gaps_query'"
    ) == (
        "CREATE INDEX ix_ingestion_gaps_query ON public.ingestion_gaps USING btree "
        "(instrument_id, gap_start, id) INCLUDE (gap_end, feed_type, status)"
    )
    assert await runner.run(clean_database) == ()
