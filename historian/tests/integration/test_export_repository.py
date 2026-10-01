import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast
from uuid import UUID, uuid4

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.errors import DataInvariantError, ExportNotCompletedError
from historian.domain.exports import (
    CandleExportSelection,
    ExportDataType,
    ExportLifecycleRequest,
    ExportManifest,
    ExportProgress,
    ExportStage,
    ExportStatus,
    SoftwareVersions,
    StagedArtifact,
    StaticPolicySnapshot,
    TrainingExportRequest,
)
from historian.domain.lifecycle import StaticCutoffSnapshot
from historian.domain.market import MarketType
from historian.domain.query import MarketKey
from historian.repositories.exports import ExportRepository


class PoolAdapter:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        async with self.pool.acquire() as connection:
            yield cast(asyncpg.Connection, connection)


@pytest.fixture
async def export_db() -> AsyncIterator[tuple[asyncpg.Pool, ExportRepository]]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    setup = await asyncpg.connect(dsn)
    await setup.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(setup)
    await setup.close()
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    assert pool is not None
    repository = ExportRepository(PoolAdapter(pool), max_attempts=3)
    try:
        yield pool, repository
    finally:
        await pool.close()


def request() -> TrainingExportRequest:
    return TrainingExportRequest(
        version=1,
        start=datetime(2024, 1, 1, tzinfo=UTC),
        end=datetime(2024, 2, 1, tzinfo=UTC),
        selections=(
            CandleExportSelection(
                ExportDataType.CANDLES,
                MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
                60,
            ),
        ),
    )


def request_v2() -> TrainingExportRequest:
    snapshot = StaticCutoffSnapshot(
        datetime(2026, 9, 30, 12, 35, tzinfo=UTC),
        datetime(2026, 9, 27, tzinfo=UTC),
        (),
    )
    lifecycle = ExportLifecycleRequest(
        "training_full_v1",
        1,
        snapshot.evaluation_time,
        snapshot.common_static_end,
        snapshot.by_selection,
        StaticPolicySnapshot(0, 0, 0, 0, 259_200, 864_000),
    )
    original = request()
    return TrainingExportRequest(
        2,
        original.start,
        lifecycle.common_static_end,
        original.selections,
        (),
        lifecycle,
    )


def artifact(relative_path: str = "candles/part-00000.parquet") -> StagedArtifact:
    return StagedArtifact(
        id=uuid4(),
        data_type=ExportDataType.CANDLES,
        relative_path=relative_path,
        partition_values={"year": 2024, "month": 1},
        byte_size=10,
        row_count=1,
        min_event_time=datetime(2024, 1, 1, tzinfo=UTC),
        max_event_time=datetime(2024, 1, 1, tzinfo=UTC),
        sha256="a" * 64,
        schema_name="candles.v1",
        schema_version=1,
    )


def manifest(export_id: UUID, artifacts: tuple[StagedArtifact, ...]) -> ExportManifest:
    return ExportManifest(
        version=1,
        export_id=export_id,
        request=request(),
        snapshot_started_at=datetime(2024, 2, 2, tzinfo=UTC),
        source_cutoff=datetime(2024, 2, 1, tzinfo=UTC),
        software_versions=SoftwareVersions("0.1.0", "17", "2.29.2", "23"),
        instruments=(),
        schemas=(),
        source_semantics=(),
        splits=(),
        selections=(),
        artifacts=artifacts,
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_create_read_and_concurrent_claim(
    export_db: tuple[asyncpg.Pool, ExportRepository],
) -> None:
    _, repository = export_db
    created = await repository.create(request())

    assert created.status is ExportStatus.PENDING
    assert created.request == request()
    assert created.progress == ExportProgress(1, ExportStage.QUEUED, 1, 0, 0, 0)
    assert created.attempt_count == 0
    assert created.snapshot_started_at is None
    assert created.last_error is None

    now = datetime.now(UTC)
    first, second = await asyncio.gather(repository.claim_due(now), repository.claim_due(now))
    assert sorted(item is None for item in (first, second)) == [False, True]
    claimed = first or second
    assert claimed is not None
    assert claimed.job.status is ExportStatus.RUNNING
    assert claimed.job.attempt_count == 1
    assert claimed.job.progress.stage is ExportStage.SNAPSHOT


@pytest.mark.database
@pytest.mark.asyncio
async def test_create_and_read_version_two_lifecycle_request(
    export_db: tuple[asyncpg.Pool, ExportRepository],
) -> None:
    _, repository = export_db

    created = await repository.create(request_v2())
    stored = await repository.get(created.id)

    assert stored is not None
    assert stored.request == request_v2()


@pytest.mark.database
@pytest.mark.asyncio
async def test_corrupt_persisted_codec_is_an_invariant(
    export_db: tuple[asyncpg.Pool, ExportRepository],
) -> None:
    pool, repository = export_db
    created = await repository.create(request())
    async with pool.acquire() as connection:
        await connection.execute(
            "UPDATE dataset_exports SET progress='{\"version\":2}' WHERE id=$1", created.id
        )
    with pytest.raises(DataInvariantError):
        await repository.get(created.id)


@pytest.mark.database
@pytest.mark.asyncio
async def test_heartbeat_retry_and_stale_recovery(
    export_db: tuple[asyncpg.Pool, ExportRepository],
) -> None:
    pool, repository = export_db
    created = await repository.create(request())
    now = datetime.now(UTC)
    claim = await repository.claim_due(now)
    assert claim is not None
    progress = ExportProgress(1, ExportStage.WRITING, 1, 0, 1, 10)
    await repository.heartbeat(created.id, progress)
    assert (await repository.get(created.id)).progress == progress  # type: ignore[union-attr]

    await repository.mark_retry(
        created.id,
        next_attempt_at=now + timedelta(seconds=5),
        error_code="database_unavailable",
    )
    assert (await repository.get(created.id)).last_error == "database_unavailable"  # type: ignore[union-attr]

    second = await repository.create(request())
    second_claim = await repository.claim_due(now + timedelta(seconds=4))
    assert second_claim is not None
    assert second_claim.job.id == second.id
    async with pool.acquire() as connection:
        await connection.execute(
            "UPDATE dataset_exports SET heartbeat_at=$2 WHERE id=$1",
            second.id,
            now - timedelta(hours=1),
        )
    assert await repository.recover_stale(now - timedelta(minutes=5)) == 1
    recovered = await repository.get(second.id)
    assert recovered is not None
    assert recovered.status is ExportStatus.FAILED
    assert recovered.last_error == "export_worker_abandoned"


@pytest.mark.database
@pytest.mark.asyncio
async def test_publish_is_atomic_idempotent_and_deletable(
    export_db: tuple[asyncpg.Pool, ExportRepository],
) -> None:
    pool, repository = export_db
    created = await repository.create(request())
    assert await repository.claim_due(datetime.now(UTC)) is not None
    first = artifact()
    duplicate = artifact(first.relative_path)
    broken_manifest = manifest(created.id, (first, duplicate))

    with pytest.raises(asyncpg.UniqueViolationError):
        async with pool.acquire() as connection, connection.transaction():
            await repository.publish_completed(
                cast(asyncpg.Connection, connection),
                created.id,
                broken_manifest,
                (first, duplicate),
            )
    async with pool.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM dataset_artifacts WHERE export_id=$1", created.id
            )
            == 0
        )
    assert (await repository.get(created.id)).status is ExportStatus.RUNNING  # type: ignore[union-attr]

    completed_manifest = manifest(created.id, (first,))
    async with pool.acquire() as connection, connection.transaction():
        await repository.publish_completed(
            cast(asyncpg.Connection, connection), created.id, completed_manifest, (first,)
        )
    async with pool.acquire() as connection, connection.transaction():
        await repository.publish_completed(
            cast(asyncpg.Connection, connection), created.id, completed_manifest, (first,)
        )
    completed = await repository.get(created.id)
    assert completed is not None and completed.status is ExportStatus.COMPLETED
    assert (await repository.get_artifact(created.id, first.id)).sha256 == first.sha256  # type: ignore[union-attr]

    deleted = await repository.mark_deleted(created.id)
    assert [item.id for item in deleted] == [first.id]
    assert (await repository.get(created.id)).status is ExportStatus.DELETED  # type: ignore[union-attr]
    assert await repository.get_artifact(created.id, first.id) is None


@pytest.mark.database
@pytest.mark.asyncio
async def test_pending_export_cannot_be_deleted(
    export_db: tuple[asyncpg.Pool, ExportRepository],
) -> None:
    _, repository = export_db
    created = await repository.create(request())
    with pytest.raises(ExportNotCompletedError):
        await repository.mark_deleted(created.id)
