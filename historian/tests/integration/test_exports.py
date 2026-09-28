import asyncio
import os
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast
from uuid import UUID, uuid4

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.errors import (
    ArtifactNotFoundError,
    ExportNotCompletedError,
    ExportStorageUnavailableError,
    RangeNotRetainedError,
)
from historian.domain.exports import (
    CandleExportSelection,
    ExportCapabilities,
    ExportDataType,
    ExportManifest,
    ExportStatus,
    FundingExportSelection,
    OpenInterestExportSelection,
    StagedArtifact,
    StatisticsExportSelection,
    TrainingExportRequest,
    TrainingSplit,
)
from historian.domain.market import MarketType
from historian.domain.query import CandleRecord, MarketKey
from historian.domain.statistics import DurationCode
from historian.exports.publication import ExportPublication
from historian.exports.schemas import ExportSchemaRegistry
from historian.exports.writer import WriterLimits
from historian.ingestion.tasks.exports import ExportCleanupWorker, ExportWorker
from historian.repositories.export_data import ExportDataRepository
from historian.repositories.exports import ExportRepository
from historian.repositories.queries import QueryRepository
from historian.services.exports import TrainingExportService


class PoolAdapter:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        async with self.pool.acquire() as connection:
            yield cast(asyncpg.Connection, connection)


@dataclass(slots=True)
class ExportHarness:
    pool: asyncpg.Pool
    adapter: PoolAdapter
    jobs: ExportRepository
    service: TrainingExportService
    publication: ExportPublication
    capabilities: ExportCapabilities


@pytest.fixture
async def export_service(
    tmp_path: Path,
) -> AsyncIterator[ExportHarness]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    setup = await asyncpg.connect(dsn)
    await setup.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(setup)
    await setup.execute(
        "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
        "quote_asset,status) VALUES('binance','spot','BTCUSDT','BTCUSDT','BTC','USDT',"
        "'TRADING'),('binance','usd_m_perpetual','BTCUSDT','BTCUSDT','BTC','USDT',"
        "'TRADING')"
    )
    await setup.close()
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    assert pool is not None
    adapter = PoolAdapter(pool)
    capabilities = ExportCapabilities(
        frozenset({60}),
        frozenset({60, 300}),
        frozenset(DurationCode),
        frozenset({1}),
        100,
    )
    repository = ExportRepository(adapter, capabilities=capabilities)
    publication = ExportPublication(tmp_path)
    service = TrainingExportService(
        jobs=repository,
        queries=QueryRepository(adapter),
        data=ExportDataRepository(),
        pool=adapter,
        publication=publication,
        capabilities=capabilities,
    )
    try:
        yield ExportHarness(pool, adapter, repository, service, publication, capabilities)
    finally:
        await pool.close()


def candle_request() -> TrainingExportRequest:
    return TrainingExportRequest(
        version=1,
        start=datetime(2024, 1, 1, tzinfo=UTC),
        end=datetime.now(UTC) - timedelta(days=1),
        selections=(
            CandleExportSelection(
                ExportDataType.CANDLES,
                MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
                60,
            ),
        ),
    )


def worker(
    harness: ExportHarness,
    jobs: ExportRepository | None = None,
    data: ExportDataRepository | None = None,
) -> ExportWorker:
    return ExportWorker(
        pool=harness.adapter,
        jobs=jobs or harness.jobs,
        data=data or ExportDataRepository(),
        publication=harness.publication,
        capabilities=harness.capabilities,
        schemas=ExportSchemaRegistry(),
        writer_limits=WriterLimits(1, 1, 10, 0, 0),
        fetch_rows=1,
        max_attempts=3,
        retry_base_seconds=1,
        claim_stale_after=timedelta(minutes=5),
        jitter=lambda: 0.0,
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_request_export_creates_distinct_pending_jobs(
    export_service: ExportHarness,
) -> None:
    pool, service = export_service.pool, export_service.service

    first = await service.request_export(candle_request())
    second = await service.request_export(candle_request())

    assert first.export_id != second.export_id
    assert first.status is second.status is ExportStatus.PENDING
    assert first.failure_code is second.failure_code is None
    assert first.artifact_urls == second.artifact_urls == ()
    assert await pool.fetchval("SELECT count(*) FROM dataset_exports") == 2


@pytest.mark.database
@pytest.mark.asyncio
async def test_worker_publishes_mixed_snapshot_with_known_gap(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    start = datetime(2024, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=2)
    spot_id, derivative_id = await harness.pool.fetch(
        "SELECT id FROM instruments ORDER BY market_type ASC"
    )
    async with harness.pool.acquire() as connection, connection.transaction():
        await connection.execute(
            "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,"
            "open,high,low,close,base_volume,is_closed,source,source_priority,received_time) "
            "VALUES($1,60,$2::timestamptz,$2::timestamptz + interval '1 minute',"
            "10,11,9,10,1,true,'exchange_archive',20,$2::timestamptz)",
            spot_id["id"],
            start,
        )
        await connection.execute(
            "INSERT INTO funding_rates(instrument_id,funding_time,funding_rate,source,"
            "received_time) VALUES($1,$2::timestamptz,0.0001,'funding_rate_rest',"
            "$2::timestamptz)",
            derivative_id["id"],
            start,
        )
        await connection.execute(
            "INSERT INTO open_interest(instrument_id,resolution_seconds,sample_time,"
            "open_interest,source,source_priority,received_time) VALUES($1,60,"
            "$2::timestamptz,100,'historical_rest',20,$2::timestamptz)",
            derivative_id["id"],
            start,
        )
        await connection.execute(
            "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
            "feature_schema_version,source_cutoff,computed_at,is_final,features,coverage) "
            "VALUES($1,'P1D',$2::timestamptz,$2::timestamptz + interval '1 day',1,"
            '$3::timestamptz,$3::timestamptz,true,\'{"return":"0.1"}\','
            "'{\"rows\":1}')",
            spot_id["id"],
            start,
            end,
        )
        await connection.execute(
            "INSERT INTO ingestion_gaps(stream_key,instrument_id,feed_type,gap_start,gap_end,"
            "status,reason) VALUES('export-test',$1,'candle',$2::timestamptz,"
            "$2::timestamptz + interval '1 minute','detected','test_gap')",
            spot_id["id"],
            start,
        )
    spot = MarketKey("binance", MarketType.SPOT, "BTCUSDT")
    derivative = MarketKey("binance", MarketType.USD_M_PERPETUAL, "BTCUSDT")
    request = TrainingExportRequest(
        1,
        start,
        end,
        (
            CandleExportSelection(ExportDataType.CANDLES, spot, 60),
            FundingExportSelection(ExportDataType.FUNDING, derivative),
            OpenInterestExportSelection(ExportDataType.OPEN_INTEREST, derivative, 60),
            OpenInterestExportSelection(ExportDataType.OPEN_INTEREST, derivative, 300),
            StatisticsExportSelection(ExportDataType.MARKET_STATISTICS, spot, DurationCode.P1D, 1),
        ),
        (
            TrainingSplit("train", start, start + timedelta(minutes=1)),
            TrainingSplit("validation", start + timedelta(minutes=1), end),
        ),
    )
    pending = await harness.service.request_export(request)
    export_worker = worker(harness)

    assert await export_worker.run_once(datetime.now(UTC)) == 1

    completed = await harness.service.get_export(pending.export_id)
    manifest = await harness.service.get_manifest(pending.export_id)
    assert completed.status is ExportStatus.COMPLETED
    assert manifest.snapshot_started_at == completed.manifest_summary.snapshot_started_at  # type: ignore[union-attr]
    assert {item.schema_name for item in manifest.artifacts} == {
        "candles.v1",
        "funding.v1",
        "open_interest.v1",
        "market_statistics.v1",
    }
    assert len(manifest.artifacts) == 4
    assert any(item.row_count == 0 and not item.artifact_ids for item in manifest.selections)
    assert all("trades" not in item.relative_path for item in manifest.artifacts)
    assert any(item.gaps for item in manifest.selections)
    assert all(
        harness.publication.final_dir(pending.export_id).joinpath(item.relative_path).is_file()
        for item in manifest.artifacts
    )
    artifact = manifest.artifacts[0]
    download = await harness.service.get_artifact(pending.export_id, artifact.id)
    assert download.path.read_bytes()
    assert download.byte_size == artifact.byte_size
    with pytest.raises(ArtifactNotFoundError):
        await harness.service.get_artifact(pending.export_id, uuid4())


@pytest.mark.database
@pytest.mark.asyncio
async def test_worker_retries_finality_race_without_publishing(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    pending = await harness.service.request_export(candle_request())
    instrument_id = await harness.pool.fetchval(
        "SELECT id FROM instruments WHERE market_type='spot'"
    )
    start = candle_request().start
    await harness.pool.execute(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,"
        "open,high,low,close,base_volume,is_closed,source,source_priority,received_time) "
        "VALUES($1,60,$2::timestamptz,$2::timestamptz + interval '1 minute',"
        "10,11,9,10,1,false,'exchange_ws',10,$2::timestamptz)",
        instrument_id,
        start,
    )

    assert await worker(harness).run_once(datetime.now(UTC)) == 0

    failed = await harness.service.get_export(pending.export_id)
    assert failed.status is ExportStatus.FAILED
    assert failed.failure_code == "range_not_finalized"
    assert not harness.publication.final_dir(pending.export_id).exists()
    assert await harness.pool.fetchval(
        "SELECT next_attempt_at IS NOT NULL FROM dataset_exports WHERE id=$1",
        pending.export_id,
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_statistics_retention_preflight_and_snapshot_race_are_non_retryable(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    start = datetime(2024, 1, 1, tzinfo=UTC)
    request = TrainingExportRequest(
        1,
        start,
        start + timedelta(days=2),
        (
            StatisticsExportSelection(
                ExportDataType.MARKET_STATISTICS,
                MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
                DurationCode.P1D,
                1,
            ),
        ),
    )
    pending = await harness.service.request_export(request)
    instrument_id = await harness.pool.fetchval(
        "SELECT id FROM instruments WHERE market_type='spot'"
    )
    await harness.pool.execute(
        "INSERT INTO statistics_retention_state(instrument_id,duration_code,"
        "feature_schema_version,eol_through) VALUES($1,'P1D',1,$2)",
        instrument_id,
        start + timedelta(days=1),
    )

    assert await worker(harness).run_once(datetime.now(UTC)) == 0

    failed = await harness.service.get_export(pending.export_id)
    assert failed.status is ExportStatus.FAILED
    assert failed.failure_code == "range_not_retained"
    assert not await harness.pool.fetchval(
        "SELECT next_attempt_at IS NOT NULL FROM dataset_exports WHERE id=$1",
        pending.export_id,
    )
    with pytest.raises(RangeNotRetainedError):
        await harness.service.request_export(request)


class FailFirstPublicationRepository(ExportRepository):
    def __init__(self, harness: ExportHarness) -> None:
        super().__init__(harness.adapter, max_attempts=3, capabilities=harness.capabilities)
        self.failed = False

    async def publish_completed(
        self,
        connection: asyncpg.Connection,
        export_id: UUID,
        manifest: ExportManifest,
        artifacts: tuple[StagedArtifact, ...],
    ) -> None:
        if not self.failed:
            self.failed = True
            raise ConnectionError("injected publication loss")
        await super().publish_completed(connection, export_id, manifest, artifacts)


class BlockingExportDataRepository(ExportDataRepository):
    def __init__(self) -> None:
        self.streaming = asyncio.Event()
        self.release = asyncio.Event()

    async def stream_candles(
        self,
        connection: asyncpg.Connection,
        selection,
        start: datetime,
        end: datetime,
        fetch_rows: int,
    ) -> AsyncIterator[CandleRecord]:
        async for row in super().stream_candles(connection, selection, start, end, fetch_rows):
            yield row
            self.streaming.set()
            await self.release.wait()


@pytest.mark.database
@pytest.mark.asyncio
async def test_restart_recovers_renamed_directory_with_original_snapshot(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    pending = await harness.service.request_export(candle_request())
    staging = harness.publication.staging_dir(pending.export_id)
    staging.mkdir()
    marker = staging / "old-partial"
    marker.write_text("stale", encoding="utf-8")
    jobs = FailFirstPublicationRepository(harness)
    export_worker = worker(harness, jobs)
    first_now = datetime.now(UTC)

    assert await export_worker.run_once(first_now) == 0

    failed = await harness.service.get_export(pending.export_id)
    first_snapshot = failed.progress
    assert failed.failure_code == "database_unavailable"
    assert harness.publication.final_dir(pending.export_id).is_dir()
    assert not marker.exists()

    assert await export_worker.run_once(first_now + timedelta(seconds=2)) == 1

    completed = await harness.service.get_export(pending.export_id)
    manifest = await harness.service.get_manifest(pending.export_id)
    assert completed.status is ExportStatus.COMPLETED
    assert completed.progress != first_snapshot
    assert completed.manifest_summary is not None
    assert completed.manifest_summary.snapshot_started_at == manifest.snapshot_started_at
    assert manifest.artifacts == ()


@pytest.mark.database
@pytest.mark.asyncio
async def test_worker_initializes_a_missing_export_root(
    export_service: ExportHarness,
    tmp_path: Path,
) -> None:
    harness = export_service
    root = tmp_path / "fresh" / "exports"
    harness.publication = ExportPublication(root)
    pending = await harness.service.request_export(candle_request())

    assert not root.exists()
    assert await worker(harness).run_once(datetime.now(UTC)) == 1

    assert root.is_dir()
    assert harness.publication.final_dir(pending.export_id).is_dir()


@pytest.mark.database
@pytest.mark.asyncio
async def test_worker_recovers_and_reclaims_an_abandoned_job(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    pending = await harness.service.request_export(candle_request())
    now = datetime.now(UTC)
    claim = await harness.jobs.claim_due(now - timedelta(minutes=10))
    assert claim is not None and claim.job.id == pending.export_id

    assert await worker(harness).run_once(now) == 1

    completed = await harness.service.get_export(pending.export_id)
    assert completed.status is ExportStatus.COMPLETED
    assert completed.attempt_count == 2


@pytest.mark.database
@pytest.mark.asyncio
async def test_worker_never_removes_a_cross_export_symlink_target(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    pending = await harness.service.request_export(candle_request())
    other_id = uuid4()
    other = harness.publication.root / str(other_id)
    other.mkdir()
    sentinel = other / "sentinel"
    sentinel.write_text("keep", encoding="utf-8")
    linked = harness.publication.root / str(pending.export_id)
    linked.symlink_to(other, target_is_directory=True)

    assert await worker(harness).run_once(datetime.now(UTC)) == 0

    assert sentinel.read_text(encoding="utf-8") == "keep"


@pytest.mark.database
@pytest.mark.asyncio
async def test_delete_never_removes_a_cross_export_symlink_target(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    pending = await harness.service.request_export(candle_request())
    claim = await harness.jobs.claim_due(datetime.now(UTC))
    assert claim is not None
    await harness.jobs.mark_failed(pending.export_id, error_code="injected")
    other = harness.publication.root / str(uuid4())
    other.mkdir()
    sentinel = other / "sentinel"
    sentinel.write_text("keep", encoding="utf-8")
    linked = harness.publication.root / str(pending.export_id)
    linked.symlink_to(other, target_is_directory=True)

    with pytest.raises(ExportStorageUnavailableError):
        await harness.service.delete_export(pending.export_id)

    assert sentinel.read_text(encoding="utf-8") == "keep"


@pytest.mark.database
@pytest.mark.asyncio
async def test_download_rejects_a_symlinked_export_directory(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    start = candle_request().start
    instrument_id = await harness.pool.fetchval(
        "SELECT id FROM instruments WHERE market_type='spot'"
    )
    await harness.pool.execute(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,"
        "open,high,low,close,base_volume,is_closed,source,source_priority,received_time) "
        "VALUES($1,60,$2::timestamptz,$2::timestamptz + interval '1 minute',"
        "10,11,9,10,1,true,'exchange_archive',20,$2::timestamptz)",
        instrument_id,
        start,
    )
    pending = await harness.service.request_export(candle_request())
    assert await worker(harness).run_once(datetime.now(UTC)) == 1
    manifest = await harness.service.get_manifest(pending.export_id)
    artifact = manifest.artifacts[0]
    final = harness.publication.final_dir(pending.export_id)
    other = harness.publication.root / str(uuid4())
    final.rename(other)
    final.symlink_to(other, target_is_directory=True)

    with pytest.raises(ExportStorageUnavailableError):
        await harness.service.get_artifact(pending.export_id, artifact.id)

    assert other.is_dir()


@pytest.mark.database
@pytest.mark.asyncio
async def test_worker_uses_one_snapshot_across_later_selection_mutation(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    start = datetime(2024, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=2)
    spot_id = await harness.pool.fetchval("SELECT id FROM instruments WHERE market_type='spot'")
    derivative_id = await harness.pool.fetchval(
        "SELECT id FROM instruments WHERE market_type='usd_m_perpetual'"
    )
    await harness.pool.execute(
        "INSERT INTO market_candles(instrument_id,interval_seconds,open_time,close_time,"
        "open,high,low,close,base_volume,is_closed,source,source_priority,received_time) "
        "VALUES($1,60,$2::timestamptz,$2::timestamptz + interval '1 minute',"
        "10,11,9,10,1,true,'exchange_archive',20,$2::timestamptz)",
        spot_id,
        start,
    )
    request = TrainingExportRequest(
        1,
        start,
        end,
        (
            CandleExportSelection(
                ExportDataType.CANDLES,
                MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
                60,
            ),
            FundingExportSelection(
                ExportDataType.FUNDING,
                MarketKey("binance", MarketType.USD_M_PERPETUAL, "BTCUSDT"),
            ),
        ),
    )
    first = await harness.service.request_export(request)
    blocking = BlockingExportDataRepository()
    running = asyncio.create_task(worker(harness, data=blocking).run_once(datetime.now(UTC)))
    await asyncio.wait_for(blocking.streaming.wait(), timeout=3)
    await harness.pool.execute(
        "INSERT INTO funding_rates(instrument_id,funding_time,funding_rate,source,received_time) "
        "VALUES($1,$2::timestamptz,0.0001,'funding_rate_rest',$2::timestamptz)",
        derivative_id,
        start,
    )
    blocking.release.set()
    assert await running == 1
    first_manifest = await harness.service.get_manifest(first.export_id)
    assert first_manifest.selections[1].row_count == 0

    second = await harness.service.request_export(request)
    assert await worker(harness).run_once(datetime.now(UTC)) == 1
    second_manifest = await harness.service.get_manifest(second.export_id)
    assert second_manifest.selections[1].row_count == 1
    assert first_manifest.snapshot_started_at != second_manifest.snapshot_started_at


@pytest.mark.database
@pytest.mark.asyncio
async def test_delete_commits_audit_state_then_removes_final_directory(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    pending = await harness.service.request_export(candle_request())
    with pytest.raises(ExportNotCompletedError):
        await harness.service.delete_export(pending.export_id)
    assert await worker(harness).run_once(datetime.now(UTC)) == 1
    final = harness.publication.final_dir(pending.export_id)
    assert final.is_dir()

    await harness.service.delete_export(pending.export_id)

    deleted = await harness.service.get_export(pending.export_id)
    assert deleted.status is ExportStatus.DELETED
    assert not final.exists()


@pytest.mark.database
@pytest.mark.asyncio
async def test_cleanup_removes_only_safe_expired_or_unreferenced_paths(
    export_service: ExportHarness,
) -> None:
    harness = export_service
    old_tmp = harness.publication.root / f"{uuid4()}.tmp"
    fresh_tmp = harness.publication.root / f"{uuid4()}.tmp"
    orphan_final = harness.publication.root / str(uuid4())
    unrelated = harness.publication.root / "do-not-touch"
    for path in (old_tmp, fresh_tmp, orphan_final, unrelated):
        path.mkdir(parents=True)
    old = time.time() - 7200
    os.utime(old_tmp, (old, old))
    cleanup = ExportCleanupWorker(
        pool=harness.adapter,
        jobs=harness.jobs,
        publication=harness.publication,
        cleanup_after=timedelta(hours=1),
    )

    assert await cleanup.run_once(datetime.now(UTC)) == 2

    assert not old_tmp.exists()
    assert not orphan_final.exists()
    assert fresh_tmp.is_dir()
    assert unrelated.is_dir()


@pytest.mark.database
@pytest.mark.asyncio
async def test_delete_failure_keeps_audit_state_for_later_cleanup(
    export_service: ExportHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import historian.services.exports as export_services

    harness = export_service
    pending = await harness.service.request_export(candle_request())
    assert await worker(harness).run_once(datetime.now(UTC)) == 1
    final = harness.publication.final_dir(pending.export_id)
    original_remove = export_services._remove_generated_path

    def fail_remove(_path: Path) -> None:
        raise OSError("injected")

    monkeypatch.setattr(export_services, "_remove_generated_path", fail_remove)
    with pytest.raises(ExportStorageUnavailableError):
        await harness.service.delete_export(pending.export_id)
    assert (await harness.service.get_export(pending.export_id)).status is ExportStatus.DELETED
    assert final.is_dir()

    monkeypatch.setattr(export_services, "_remove_generated_path", original_remove)
    cleanup = ExportCleanupWorker(
        pool=harness.adapter,
        jobs=harness.jobs,
        publication=harness.publication,
        cleanup_after=timedelta(hours=1),
    )
    assert await cleanup.run_once(datetime.now(UTC)) == 1
    assert not final.exists()
