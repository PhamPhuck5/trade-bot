from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
import pytest_asyncio

from historian.db.migrations import MigrationRunner
from historian.db.pool import Database
from historian.domain.market import InstrumentSnapshot, MarketType
from historian.repositories.instruments import MetadataConflictError, MetadataRepository


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


@dataclass(frozen=True, slots=True)
class Snapshots:
    active: InstrumentSnapshot
    new_tick: InstrumentSnapshot


@pytest.fixture
def snapshots() -> Snapshots:
    active = InstrumentSnapshot(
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
        quantity_precision=5,
        tick_size=Decimal("0.10"),
        step_size=Decimal("0.00001"),
        min_qty=Decimal("0.00001"),
        max_qty=Decimal("9000"),
        min_notional=Decimal("5"),
        funding_interval_minutes=None,
        onboard_time=None,
        delivery_time=None,
        metadata={"source": "exchange_info"},
    )
    return Snapshots(active, replace(active, tick_size=Decimal("0.01"), price_precision=3))


@pytest_asyncio.fixture
async def metadata_database() -> Database:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    database = Database(dsn, min_size=1, max_size=4, command_timeout=30)
    await database.connect()
    async with database.acquire() as connection:
        await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
        await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
def metadata_repo(metadata_database: Database) -> MetadataRepository:
    return MetadataRepository(metadata_database)


@pytest.mark.database
@pytest.mark.asyncio
async def test_metadata_first_insert_and_unchanged_replay_are_idempotent(
    metadata_database: Database,
    metadata_repo: MetadataRepository,
    snapshots: Snapshots,
) -> None:
    observed_at = utc("2026-01-01T00:00:00Z")

    first = await metadata_repo.apply(snapshots.active, observed_at)
    replay = await metadata_repo.apply(snapshots.active, utc("2026-01-02T00:00:00Z"))

    assert first.inserted_observation is True
    assert replay.inserted_observation is False
    assert replay.instrument_id == first.instrument_id
    assert replay.metadata_hash == first.metadata_hash
    async with metadata_database.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM instruments") == 1
        assert (
            await connection.fetchval("SELECT count(*) FROM instrument_metadata_observations") == 1
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_first_observation_refreshes_a_preexisting_current_row(
    metadata_database: Database,
    metadata_repo: MetadataRepository,
    snapshots: Snapshots,
) -> None:
    async with metadata_database.acquire() as connection:
        await connection.execute(
            """
            INSERT INTO instruments(
                exchange, market_type, symbol, exchange_symbol, base_asset,
                quote_asset, status, tick_size
            ) VALUES('binance','spot','BTCUSDT','BTCUSDT','BTC','USDT','PENDING',1)
            """
        )

    result = await metadata_repo.apply(snapshots.new_tick, utc("2026-01-01T00:00:00Z"))

    assert result.inserted_observation is True
    async with metadata_database.acquire() as connection:
        current = await connection.fetchrow(
            "SELECT status,tick_size FROM instruments WHERE id=$1", result.instrument_id
        )
        assert tuple(current.values()) == ("TRADING", Decimal("0.01"))


@pytest.mark.database
@pytest.mark.asyncio
async def test_metadata_change_appends_observation_and_updates_current(
    metadata_database: Database,
    metadata_repo: MetadataRepository,
    snapshots: Snapshots,
) -> None:
    first = await metadata_repo.apply(snapshots.active, utc("2026-01-01T00:00:00Z"))
    second = await metadata_repo.apply(snapshots.new_tick, utc("2026-01-02T00:00:00Z"))

    assert first.inserted_observation is True
    assert second.inserted_observation is True
    known = await metadata_repo.as_known_at(first.instrument_id, utc("2026-01-01T12:00:00Z"))
    assert known is not None
    assert known.tick_size == Decimal("0.10")
    async with metadata_database.acquire() as connection:
        assert await connection.fetchval(
            "SELECT tick_size FROM instruments WHERE id=$1", first.instrument_id
        ) == Decimal("0.01")
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM instrument_metadata_observations WHERE instrument_id=$1",
                first.instrument_id,
            )
            == 2
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_identity_drift_is_rejected_without_rewriting_as_known_history(
    metadata_database: Database,
    metadata_repo: MetadataRepository,
    snapshots: Snapshots,
) -> None:
    first_at = utc("2026-01-01T00:00:00Z")
    first = await metadata_repo.apply(snapshots.active, first_at)
    drifted = replace(
        snapshots.active,
        base_asset="WBTC",
        onboard_time=utc("2025-12-01T00:00:00Z"),
    )

    with pytest.raises(MetadataConflictError, match="^metadata_identity_conflict$"):
        await metadata_repo.apply(drifted, utc("2026-01-02T00:00:00Z"))

    known = await metadata_repo.as_known_at(first.instrument_id, first_at)
    assert known is not None
    assert known.base_asset == "BTC"
    assert known.onboard_time is None
    async with metadata_database.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM instrument_metadata_observations WHERE instrument_id=$1",
                first.instrument_id,
            )
            == 1
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_same_timestamp_with_different_metadata_is_rejected_without_current_update(
    metadata_database: Database,
    metadata_repo: MetadataRepository,
    snapshots: Snapshots,
) -> None:
    observed_at = utc("2026-01-01T00:00:00Z")
    first = await metadata_repo.apply(snapshots.active, observed_at)

    with pytest.raises(MetadataConflictError, match="^metadata_observation_conflict$"):
        await metadata_repo.apply(snapshots.new_tick, observed_at)

    async with metadata_database.acquire() as connection:
        assert await connection.fetchval(
            "SELECT tick_size FROM instruments WHERE id=$1", first.instrument_id
        ) == Decimal("0.10")
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM instrument_metadata_observations WHERE instrument_id=$1",
                first.instrument_id,
            )
            == 1
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_conflicting_replay_is_sanitized_after_a_newer_observation(
    metadata_database: Database,
    metadata_repo: MetadataRepository,
    snapshots: Snapshots,
) -> None:
    first_at = utc("2026-01-01T00:00:00Z")
    first = await metadata_repo.apply(snapshots.active, first_at)
    await metadata_repo.apply(snapshots.new_tick, utc("2026-01-02T00:00:00Z"))
    conflicting = replace(snapshots.active, step_size=Decimal("0.001"))

    with pytest.raises(MetadataConflictError, match="^metadata_observation_conflict$"):
        await metadata_repo.apply(conflicting, first_at)

    async with metadata_database.acquire() as connection:
        assert await connection.fetchval(
            "SELECT tick_size FROM instruments WHERE id=$1", first.instrument_id
        ) == Decimal("0.01")


@pytest.mark.database
@pytest.mark.asyncio
async def test_concurrent_first_observation_is_serialized(
    metadata_database: Database,
    metadata_repo: MetadataRepository,
    snapshots: Snapshots,
) -> None:
    observed_at = utc("2026-01-01T00:00:00Z")

    first, second = await asyncio.gather(
        metadata_repo.apply(snapshots.active, observed_at),
        metadata_repo.apply(snapshots.active, observed_at),
    )

    assert first.instrument_id == second.instrument_id
    assert sorted((first.inserted_observation, second.inserted_observation)) == [False, True]
    async with metadata_database.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM instruments") == 1
        assert (
            await connection.fetchval("SELECT count(*) FROM instrument_metadata_observations") == 1
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_as_known_at_uses_latest_observation_not_after_cutoff(
    metadata_repo: MetadataRepository,
    snapshots: Snapshots,
) -> None:
    first = await metadata_repo.apply(snapshots.active, utc("2026-01-01T00:00:00Z"))
    await metadata_repo.apply(snapshots.new_tick, utc("2026-01-02T00:00:00Z"))

    assert await metadata_repo.as_known_at(first.instrument_id, utc("2025-12-31T23:59:59Z")) is None
    known = await metadata_repo.as_known_at(first.instrument_id, utc("2026-01-02T00:00:00Z"))
    assert known is not None
    assert known.tick_size == Decimal("0.01")
    assert known.price_precision == 3
