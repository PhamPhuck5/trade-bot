from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio

from historian.db.migrations import MigrationRunner
from historian.db.pool import Database
from historian.domain.market import AggTrade, FeedType, InstrumentSnapshot, MarketType
from historian.repositories.checkpoints import (
    CanonicalBatch,
    CheckpointError,
    CheckpointToken,
    IngestionUnitOfWork,
)
from historian.repositories.gaps import GapRepository, GapSpec, GapStateError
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


class SyntheticWriteError(RuntimeError):
    pass


class TradeWriter:
    def __init__(self, failure: type[BaseException] | None = None) -> None:
        self._failure = failure

    async def write(self, connection: asyncpg.Connection, records: tuple[AggTrade, ...]) -> int:
        for record in records:
            await connection.execute(
                """
                INSERT INTO market_trades(
                    instrument_id,event_time,native_aggregate_id,
                    first_native_trade_id,last_native_trade_id,price,quantity,
                    quote_quantity,buyer_is_maker,source,received_time
                ) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
                """,
                record.instrument_id,
                record.event_time,
                record.native_aggregate_id,
                record.first_native_trade_id,
                record.last_native_trade_id,
                record.price,
                record.quantity,
                record.quote_quantity,
                record.buyer_is_maker,
                record.source,
                record.received_time,
            )
        if self._failure is not None:
            raise self._failure("synthetic_write_failure")
        return len(records)


class GateWriter:
    def __init__(self, *, release: asyncio.Event | None = None) -> None:
        self.entered = asyncio.Event()
        self.release = release

    async def write(self, connection: asyncpg.Connection, records: tuple[AggTrade, ...]) -> int:
        self.entered.set()
        if self.release is not None:
            await self.release.wait()
        return 0


@pytest_asyncio.fixture
async def instrument_id(metadata_repo: MetadataRepository, snapshots: Snapshots) -> int:
    result = await metadata_repo.apply(snapshots.active, utc("2026-01-01T00:00:00Z"))
    return result.instrument_id


@pytest.fixture
def trade_batch(instrument_id: int) -> CanonicalBatch:
    event_time = utc("2026-01-02T03:04:05Z")
    trade = AggTrade(
        instrument_id=instrument_id,
        event_time=event_time,
        native_aggregate_id=101,
        first_native_trade_id=201,
        last_native_trade_id=202,
        price=Decimal("42000.25"),
        quantity=Decimal("0.10"),
        quote_quantity=Decimal("4200.025"),
        buyer_is_maker=False,
        source="websocket",
        received_time=utc("2026-01-02T03:04:06Z"),
    )
    return CanonicalBatch(
        stream_key="binance:spot:BTCUSDT:agg_trade",
        instrument_id=instrument_id,
        feed_type=FeedType.AGG_TRADE,
        records=(trade,),
        checkpoint=CheckpointToken(event_time, 101, {"native_id": 101}),
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_batch_and_checkpoint_commit_together(
    metadata_database: Database, trade_batch: CanonicalBatch
) -> None:
    inserted = await IngestionUnitOfWork(metadata_database).commit(trade_batch, TradeWriter())

    assert inserted == 1
    async with metadata_database.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM market_trades") == 1
        checkpoint = await connection.fetchrow(
            """
            SELECT last_event_time,last_native_sequence,checkpoint
            FROM collector_checkpoints WHERE stream_key=$1
            """,
            trade_batch.stream_key,
        )
    assert checkpoint is not None
    assert checkpoint["last_event_time"] == trade_batch.checkpoint.last_event_time
    assert checkpoint["last_native_sequence"] == 101
    assert json.loads(checkpoint["checkpoint"]) == {"native_id": 101}


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [SyntheticWriteError, asyncio.CancelledError])
async def test_batch_and_checkpoint_roll_back_together(
    metadata_database: Database,
    trade_batch: CanonicalBatch,
    failure: type[BaseException],
) -> None:
    with pytest.raises(failure):
        await IngestionUnitOfWork(metadata_database).commit(trade_batch, TradeWriter(failure))

    async with metadata_database.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM market_trades") == 0
        assert await connection.fetchval("SELECT count(*) FROM collector_checkpoints") == 0


@pytest.mark.database
@pytest.mark.asyncio
async def test_checkpoint_write_failure_rolls_back_already_written_rows(
    metadata_database: Database, trade_batch: CanonicalBatch
) -> None:
    async with metadata_database.acquire() as connection:
        await connection.execute(
            """
            CREATE FUNCTION reject_checkpoint_write() RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'synthetic checkpoint failure';
            END
            $$;
            CREATE TRIGGER reject_checkpoint_write
            BEFORE INSERT ON collector_checkpoints
            FOR EACH ROW EXECUTE FUNCTION reject_checkpoint_write();
            """
        )

    with pytest.raises(CheckpointError, match="^checkpoint_persistence_error$"):
        await IngestionUnitOfWork(metadata_database).commit(trade_batch, TradeWriter())

    async with metadata_database.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM market_trades") == 0
        assert await connection.fetchval("SELECT count(*) FROM collector_checkpoints") == 0


@pytest.mark.database
@pytest.mark.asyncio
async def test_concurrent_first_checkpoint_cannot_overwrite_newer_position(
    metadata_database: Database, trade_batch: CanonicalBatch
) -> None:
    release_newer = asyncio.Event()
    newer_writer = GateWriter(release=release_newer)
    older_writer = GateWriter()
    newer = replace(
        trade_batch,
        records=(),
        checkpoint=CheckpointToken(
            trade_batch.checkpoint.last_event_time.replace(second=6),
            102,
            {"native_id": 102},
        ),
    )
    older = replace(trade_batch, records=())
    unit_of_work = IngestionUnitOfWork(metadata_database)
    newer_task = asyncio.create_task(unit_of_work.commit(newer, newer_writer))
    await newer_writer.entered.wait()
    older_task = asyncio.create_task(unit_of_work.commit(older, older_writer))

    try:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(older_writer.entered.wait(), timeout=0.1)
    finally:
        release_newer.set()

    assert await newer_task == 0
    with pytest.raises(CheckpointError, match="^checkpoint_regression$"):
        await older_task

    async with metadata_database.acquire() as connection:
        position = await connection.fetchrow(
            """
            SELECT last_event_time,last_native_sequence
            FROM collector_checkpoints WHERE stream_key=$1
            """,
            trade_batch.stream_key,
        )
    assert tuple(position.values()) == (
        newer.checkpoint.last_event_time,
        newer.checkpoint.last_native_sequence,
    )


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("event_time", "sequence"),
    [
        (utc("2026-01-02T03:04:04Z"), 102),
        (utc("2026-01-02T03:04:06Z"), 100),
    ],
)
async def test_checkpoint_position_cannot_regress(
    metadata_database: Database,
    trade_batch: CanonicalBatch,
    event_time: datetime,
    sequence: int,
) -> None:
    uow = IngestionUnitOfWork(metadata_database)
    await uow.commit(trade_batch, TradeWriter())
    next_trade = replace(trade_batch.records[0], event_time=event_time, native_aggregate_id=102)
    regressing = replace(
        trade_batch,
        records=(next_trade,),
        checkpoint=CheckpointToken(event_time, sequence, {}),
    )

    with pytest.raises(CheckpointError, match="^checkpoint_regression$"):
        await uow.commit(regressing, TradeWriter())

    async with metadata_database.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM market_trades") == 1
        position = await connection.fetchrow(
            """
            SELECT last_event_time,last_native_sequence
            FROM collector_checkpoints WHERE stream_key=$1
            """,
            trade_batch.stream_key,
        )
    assert tuple(position.values()) == (
        trade_batch.checkpoint.last_event_time,
        trade_batch.checkpoint.last_native_sequence,
    )


def gap_spec(
    instrument_id: int,
    start: str,
    end: str,
    *,
    first_sequence: int = 10,
    last_sequence: int = 20,
) -> GapSpec:
    return GapSpec(
        stream_key="binance:spot:BTCUSDT:agg_trade",
        instrument_id=instrument_id,
        feed_type="agg_trade",
        gap_start=utc(start),
        gap_end=utc(end),
        first_sequence=first_sequence,
        last_sequence=last_sequence,
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_gap_replay_is_idempotent_and_adjacent_ranges_coalesce(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    first = gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z")

    gap_id = await repository.record(first, "native_sequence_gap")
    assert await repository.record(first, "native_sequence_gap") == gap_id
    assert (
        await repository.record(
            gap_spec(
                instrument_id,
                "2026-01-02T00:00:30Z",
                "2026-01-02T00:02:00Z",
                first_sequence=15,
                last_sequence=30,
            ),
            "native_sequence_gap",
        )
        == gap_id
    )
    assert (
        await repository.record(
            gap_spec(
                instrument_id,
                "2026-01-02T00:02:00Z",
                "2026-01-02T00:03:00Z",
                first_sequence=31,
                last_sequence=40,
            ),
            "native_sequence_gap",
        )
        == gap_id
    )

    async with metadata_database.acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT id,gap_start,gap_end,first_sequence,last_sequence
            FROM ingestion_gaps ORDER BY created_at
            """
        )
    assert len(rows) == 1
    assert rows[0]["gap_start"] == utc("2026-01-02T00:00:00Z")
    assert rows[0]["gap_end"] == utc("2026-01-02T00:03:00Z")
    assert rows[0]["first_sequence"] == 10
    assert rows[0]["last_sequence"] == 40


@pytest.mark.database
@pytest.mark.asyncio
async def test_gap_different_reason_does_not_coalesce(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    gap = gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z")

    await repository.record(gap, "native_sequence_gap")
    await repository.record(gap, "buffer_overflow")

    async with metadata_database.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM ingestion_gaps") == 2


@pytest.mark.database
@pytest.mark.asyncio
async def test_concurrent_adjacent_gap_records_coalesce_to_one_range(
    metadata_database: Database, instrument_id: int
) -> None:
    first, second = await asyncio.gather(
        GapRepository(metadata_database).record(
            gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z"),
            "native_sequence_gap",
        ),
        GapRepository(metadata_database).record(
            gap_spec(
                instrument_id,
                "2026-01-02T00:01:00Z",
                "2026-01-02T00:02:00Z",
                first_sequence=21,
                last_sequence=30,
            ),
            "native_sequence_gap",
        ),
    )

    assert first == second
    async with metadata_database.acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT gap_start,gap_end,first_sequence,last_sequence
            FROM ingestion_gaps
            """
        )
    assert [tuple(row.values()) for row in rows] == [
        (
            utc("2026-01-02T00:00:00Z"),
            utc("2026-01-02T00:02:00Z"),
            10,
            30,
        )
    ]


@pytest.mark.database
@pytest.mark.asyncio
async def test_two_claimers_never_receive_the_same_gap(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    await repository.record(
        gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z"),
        "native_sequence_gap",
    )

    first, second = await asyncio.gather(
        repository.claim_due(utc("2026-01-02T01:00:00Z"), 1),
        GapRepository(metadata_database).claim_due(utc("2026-01-02T01:00:00Z"), 1),
    )

    claimed_ids = [claim.id for claims in (first, second) for claim in claims]
    assert len(claimed_ids) == 1
    assert len(set(claimed_ids)) == 1


@pytest.mark.database
@pytest.mark.asyncio
async def test_gap_transitions_require_an_active_claim(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    gap_id = await repository.record(
        gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z"),
        "native_sequence_gap",
    )
    now = utc("2026-01-02T01:00:00Z")

    with pytest.raises(GapStateError, match="^gap_state_conflict$"):
        await repository.mark_resolved(gap_id, 1, now)
    claim = (await repository.claim_due(now, 1))[0]
    await repository.mark_retry(
        claim.id, claim.attempt_count, utc("2026-01-02T01:00:05Z"), "source_unavailable"
    )
    with pytest.raises(GapStateError, match="^gap_state_conflict$"):
        await repository.mark_resolved(claim.id, claim.attempt_count, now)
    retry_claim = (await repository.claim_due(utc("2026-01-02T01:00:05Z"), 1))[0]
    await repository.mark_resolved(
        retry_claim.id, retry_claim.attempt_count, utc("2026-01-02T01:00:06Z")
    )

    async with metadata_database.acquire() as connection:
        row = await connection.fetchrow(
            "SELECT status,attempt_count,last_error,resolved_at FROM ingestion_gaps WHERE id=$1",
            gap_id,
        )
    assert tuple(row.values()) == ("resolved", 2, None, utc("2026-01-02T01:00:06Z"))


@pytest.mark.database
@pytest.mark.asyncio
async def test_stale_repair_claim_can_be_recovered(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    gap_id = await repository.record(
        gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z"),
        "native_sequence_gap",
    )
    assert len(await repository.claim_due(utc("2026-01-02T01:00:00Z"), 1)) == 1
    async with metadata_database.acquire() as connection:
        await connection.execute(
            "UPDATE ingestion_gaps SET updated_at=$2 WHERE id=$1",
            gap_id,
            utc("2026-01-02T00:55:00Z"),
        )

    assert await repository.recover_stale(utc("2026-01-02T00:56:00Z")) == 1
    recovered = await repository.claim_due(utc("2026-01-02T01:00:01Z"), 1)

    assert len(recovered) == 1
    assert recovered[0].id == gap_id
    assert recovered[0].attempt_count == 2


@pytest.mark.database
@pytest.mark.asyncio
async def test_stale_claim_cannot_resolve_or_retry_a_new_claim_generation(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    gap_id = await repository.record(
        gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z"),
        "native_sequence_gap",
    )
    stale_claim = (await repository.claim_due(utc("2026-01-02T01:00:00Z"), 1))[0]
    async with metadata_database.acquire() as connection:
        await connection.execute(
            "UPDATE ingestion_gaps SET updated_at=$2 WHERE id=$1",
            gap_id,
            utc("2026-01-02T00:55:00Z"),
        )
    await repository.recover_stale(utc("2026-01-02T00:56:00Z"))
    current_claim = (await repository.claim_due(utc("2026-01-02T01:00:01Z"), 1))[0]

    with pytest.raises(GapStateError, match="^gap_state_conflict$"):
        await repository.mark_resolved(
            stale_claim.id, stale_claim.attempt_count, utc("2026-01-02T01:00:02Z")
        )
    with pytest.raises(GapStateError, match="^gap_state_conflict$"):
        await repository.mark_retry(
            stale_claim.id,
            stale_claim.attempt_count,
            utc("2026-01-02T01:00:03Z"),
            "source_unavailable",
        )

    async with metadata_database.acquire() as connection:
        state = await connection.fetchrow(
            "SELECT status,attempt_count FROM ingestion_gaps WHERE id=$1", gap_id
        )
    assert tuple(state.values()) == ("repairing", current_claim.attempt_count)
    await repository.mark_resolved(
        current_claim.id,
        current_claim.attempt_count,
        utc("2026-01-02T01:00:04Z"),
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_repairing_gap_replay_is_idempotent_without_expanding_active_claim(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    initial = gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z")
    gap_id = await repository.record(initial, "native_sequence_gap")
    claim = (await repository.claim_due(utc("2026-01-02T01:00:00Z"), 1))[0]

    assert await repository.record(initial, "native_sequence_gap") == gap_id
    extension_id = await repository.record(
        gap_spec(
            instrument_id,
            "2026-01-02T00:00:30Z",
            "2026-01-02T00:02:00Z",
            first_sequence=15,
            last_sequence=30,
        ),
        "native_sequence_gap",
    )
    assert extension_id != gap_id
    async with metadata_database.acquire() as connection:
        active = await connection.fetchrow(
            "SELECT gap_start,gap_end,status FROM ingestion_gaps WHERE id=$1", gap_id
        )
    assert tuple(active.values()) == (initial.gap_start, initial.gap_end, "repairing")

    await repository.mark_retry(
        claim.id,
        claim.attempt_count,
        utc("2026-01-02T01:00:05Z"),
        "source_unavailable",
    )

    async with metadata_database.acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT id,gap_start,gap_end,first_sequence,last_sequence,status,next_attempt_at
            FROM ingestion_gaps WHERE status <> 'resolved'
            """
        )
    assert [tuple(row.values()) for row in rows] == [
        (
            gap_id,
            utc("2026-01-02T00:00:00Z"),
            utc("2026-01-02T00:02:00Z"),
            10,
            30,
            "failed",
            utc("2026-01-02T01:00:05Z"),
        )
    ]


@pytest.mark.database
@pytest.mark.asyncio
async def test_repairing_gap_with_equal_time_and_wider_sequence_is_retried(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    initial = gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z")
    gap_id = await repository.record(initial, "native_sequence_gap")
    claim = (await repository.claim_due(utc("2026-01-02T01:00:00Z"), 1))[0]
    wider = gap_spec(
        instrument_id,
        "2026-01-02T00:00:00Z",
        "2026-01-02T00:01:00Z",
        first_sequence=5,
        last_sequence=30,
    )

    pending_id = await repository.record(wider, "native_sequence_gap")

    assert pending_id != gap_id
    async with metadata_database.acquire() as connection:
        before_retry = await connection.fetch(
            """
            SELECT id,first_sequence,last_sequence,status
            FROM ingestion_gaps ORDER BY status DESC,id
            """
        )
    assert {tuple(row.values()) for row in before_retry} == {
        (gap_id, 10, 20, "repairing"),
        (pending_id, 5, 30, "detected"),
    }

    await repository.mark_retry(
        claim.id,
        claim.attempt_count,
        utc("2026-01-02T01:00:05Z"),
        "source_unavailable",
    )

    async with metadata_database.acquire() as connection:
        reconciled = await connection.fetch(
            """
            SELECT id,gap_start,gap_end,first_sequence,last_sequence,status
            FROM ingestion_gaps
            """
        )
    assert [tuple(row.values()) for row in reconciled] == [
        (
            gap_id,
            initial.gap_start,
            initial.gap_end,
            5,
            30,
            "failed",
        )
    ]


@pytest.mark.database
@pytest.mark.asyncio
async def test_gap_error_codes_are_sanitized_before_persistence(
    metadata_database: Database, instrument_id: int
) -> None:
    repository = GapRepository(metadata_database)
    gap_id = await repository.record(
        gap_spec(instrument_id, "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z"),
        "native_sequence_gap",
    )
    claim = (await repository.claim_due(utc("2026-01-02T01:00:00Z"), 1))[0]

    await repository.mark_retry(
        claim.id,
        claim.attempt_count,
        utc("2026-01-02T01:00:01Z"),
        "postgresql://user:secret@db/private sql SELECT *",
    )

    async with metadata_database.acquire() as connection:
        error_code = await connection.fetchval(
            "SELECT last_error FROM ingestion_gaps WHERE id=$1", gap_id
        )
    assert error_code == "repair_failed"
