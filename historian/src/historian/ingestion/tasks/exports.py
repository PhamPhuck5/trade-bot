"""Single-concurrency durable export and cleanup workers."""

from __future__ import annotations

import asyncio
import shutil
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol
from uuid import UUID

import asyncpg
import pyarrow  # type: ignore[import-untyped]

from historian import __version__
from historian.domain.errors import (
    DataInvariantError,
    ExportStorageUnavailableError,
    HistorianError,
    RangeNotFinalizedError,
)
from historian.domain.exports import (
    CandleExportSelection,
    ExportCapabilities,
    ExportManifest,
    ExportProgress,
    ExportSourceSemantics,
    ExportStage,
    ExportStatus,
    FundingExportSelection,
    ManifestSchema,
    OpenInterestExportSelection,
    ParquetFieldDescriptor,
    ResolvedExportSelection,
    SelectionExportSummary,
    SoftwareVersions,
    StagedArtifact,
    StatisticsExportSelection,
    TrainingExportRequest,
    validate_export_request,
)
from historian.exports.publication import ExportPublication, is_link_like
from historian.exports.schemas import ExportSchemaRegistry
from historian.exports.writer import PartitionedParquetWriter, WriterLimits
from historian.repositories.export_data import ExportDataRepository
from historian.repositories.exports import ExportClaim, ExportRepository
from historian.repositories.queries import QueryRepository


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class _SnapshotPool:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        yield self._connection


class ExportWorker:
    def __init__(
        self,
        *,
        pool: ConnectionPool,
        jobs: ExportRepository,
        data: ExportDataRepository,
        publication: ExportPublication,
        capabilities: ExportCapabilities,
        schemas: ExportSchemaRegistry,
        writer_limits: WriterLimits,
        fetch_rows: int,
        max_attempts: int,
        retry_base_seconds: int,
        claim_stale_after: timedelta,
        jitter: Callable[[], float],
    ) -> None:
        if type(fetch_rows) is not int or fetch_rows <= 0:
            raise ValueError("export_fetch_rows_must_be_positive")
        if type(max_attempts) is not int or max_attempts <= 0:
            raise ValueError("export_max_attempts_must_be_positive")
        if type(retry_base_seconds) is not int or retry_base_seconds <= 0:
            raise ValueError("export_retry_base_must_be_positive")
        if claim_stale_after <= timedelta(0):
            raise ValueError("export_claim_stale_after_must_be_positive")
        self._pool = pool
        self._jobs = jobs
        self._data = data
        self._publication = publication
        self._capabilities = capabilities
        self._schemas = schemas
        self._writer_limits = writer_limits
        self._fetch_rows = fetch_rows
        self._max_attempts = max_attempts
        self._retry_base_seconds = retry_base_seconds
        self._claim_stale_after = claim_stale_after
        self._jitter = jitter
        self.last_error_code: str | None = None
        self.peak_arrow_batch_rows = 0
        self.peak_parquet_part_rows = 0

    async def run_once(self, now: datetime) -> int:
        self.last_error_code = None
        instant = _utc(now)
        await self._jobs.recover_stale(instant - self._claim_stale_after)
        claim = await self._jobs.claim_due(instant)
        if claim is None:
            return 0
        try:
            await self._execute(claim)
        except asyncio.CancelledError:
            await asyncio.shield(self._fail(claim, "export_worker_cancelled", True, now))
            raise
        except RangeNotFinalizedError as error:
            await self._fail(claim, error.code, True, now)
            return 0
        except ExportStorageUnavailableError as error:
            await self._fail(claim, error.code, True, now)
            return 0
        except (asyncpg.PostgresError, ConnectionError):
            await self._fail(claim, "database_unavailable", True, now)
            return 0
        except HistorianError as error:
            await self._fail(claim, error.code, error.retryable, now)
            return 0
        except OSError:
            await self._fail(claim, "export_storage_unavailable", True, now)
            return 0
        except Exception:
            await self._fail(claim, "internal_error", False, now)
            return 0
        return 1

    async def _execute(self, claim: ExportClaim) -> None:
        export_id = claim.job.id
        await asyncio.to_thread(self._publication.initialize)
        recovered = await asyncio.to_thread(
            self._recover_or_remove_corrupt,
            export_id,
            claim.job.request,
        )
        if recovered is not None:
            await self._publish(recovered)
            return

        await asyncio.to_thread(self._reset_staging, export_id)
        await asyncio.to_thread(self._publication.prepare, export_id)
        writer = PartitionedParquetWriter(
            self._publication.root,
            self._schemas,
            self._writer_limits,
        )
        request = validate_export_request(claim.job.request, self._capabilities)
        artifacts: list[StagedArtifact] = []
        summaries: list[SelectionExportSummary] = []
        resolved: tuple[ResolvedExportSelection, ...]
        versions: SoftwareVersions
        snapshot_started_at: datetime

        async with self._pool.acquire() as connection:
            async with connection.transaction(isolation="repeatable_read", readonly=True):
                resolved = await self._resolve_snapshot(connection, request)
                context = await self._data.snapshot_context(connection, request.end)
                snapshot_started_at = context.snapshot_started_at
                for item in resolved:
                    retained = await self._data.statistics_retained_from(connection, item)
                    self._data.assert_retained(item, request.start, retained)
                    await self._data.assert_finalized(connection, item, request.start, request.end)
                await self._jobs.record_snapshot(
                    export_id,
                    context.snapshot_started_at,
                    context.source_cutoff,
                )
                versions = await self._software_versions(connection)
                rows_written = 0
                for index, item in enumerate(resolved):
                    stream = self._stream(connection, item, request)
                    tracked = self._tracked_rows(
                        export_id,
                        stream,
                        len(resolved),
                        index,
                        len(artifacts),
                        rows_written,
                    )
                    selection_artifacts = await writer.write_selection(export_id, item, tracked)
                    self.peak_arrow_batch_rows = max(
                        self.peak_arrow_batch_rows, writer.peak_buffered_rows
                    )
                    self.peak_parquet_part_rows = max(
                        self.peak_parquet_part_rows, writer.peak_part_rows
                    )
                    artifacts.extend(selection_artifacts)
                    count = sum(artifact.row_count for artifact in selection_artifacts)
                    rows_written += count
                    gaps = tuple(
                        await self._data.read_known_gaps(
                            connection, item, request.start, request.end
                        )
                    )
                    summaries.append(
                        SelectionExportSummary(
                            selection=item.selection,
                            row_count=count,
                            min_event_time=min(
                                (artifact.min_event_time for artifact in selection_artifacts),
                                default=None,
                            ),
                            max_event_time=max(
                                (artifact.max_event_time for artifact in selection_artifacts),
                                default=None,
                            ),
                            gaps=gaps,
                            artifact_ids=tuple(artifact.id for artifact in selection_artifacts),
                        )
                    )
                    await self._jobs.heartbeat(
                        export_id,
                        ExportProgress(
                            1,
                            ExportStage.WRITING,
                            len(resolved),
                            index + 1,
                            len(artifacts),
                            rows_written,
                        ),
                    )

        manifest = self._manifest(
            export_id,
            request,
            snapshot_started_at,
            versions,
            resolved,
            tuple(summaries),
            tuple(artifacts),
        )
        await self._jobs.heartbeat(
            export_id,
            ExportProgress(
                1,
                ExportStage.VERIFYING,
                len(resolved),
                len(resolved),
                len(artifacts),
                sum(item.row_count for item in artifacts),
            ),
        )
        for artifact in artifacts:
            await writer.verify_artifact(artifact)
        await asyncio.to_thread(self._publication.write_manifest, manifest)
        await asyncio.to_thread(self._publication.publish, export_id)
        await self._publish(manifest)

    async def _resolve_snapshot(
        self,
        connection: asyncpg.Connection,
        request: TrainingExportRequest,
    ) -> tuple[ResolvedExportSelection, ...]:
        queries = QueryRepository(_SnapshotPool(connection))
        cache = {}
        result: list[ResolvedExportSelection] = []
        for selection in request.selections:
            key = selection.instrument
            if key not in cache:
                cache[key] = await queries.resolve_instrument(key)
            instrument = cache[key]
            if instrument is None:
                raise DataInvariantError({"reason": "export_instrument_missing"})
            result.append(
                ResolvedExportSelection(
                    selection,
                    instrument.instrument_id,
                    instrument.record,
                )
            )
        return tuple(result)

    def _stream(
        self,
        connection: asyncpg.Connection,
        selection: ResolvedExportSelection,
        request: TrainingExportRequest,
    ) -> AsyncIterator[object]:
        item = selection.selection
        if isinstance(item, CandleExportSelection):
            return self._data.stream_candles(
                connection, selection, request.start, request.end, self._fetch_rows
            )
        if isinstance(item, FundingExportSelection):
            return self._data.stream_funding(
                connection, selection, request.start, request.end, self._fetch_rows
            )
        if isinstance(item, OpenInterestExportSelection):
            return self._data.stream_open_interest(
                connection, selection, request.start, request.end, self._fetch_rows
            )
        if isinstance(item, StatisticsExportSelection):
            return self._data.stream_statistics(
                connection, selection, request.start, request.end, self._fetch_rows
            )
        raise DataInvariantError()

    async def _tracked_rows(
        self,
        export_id: UUID,
        rows: AsyncIterator[object],
        selections_total: int,
        selections_completed: int,
        artifacts_closed: int,
        prior_rows: int,
    ) -> AsyncIterator[object]:
        count = 0
        async for row in rows:
            count += 1
            yield row
            if count % self._fetch_rows == 0:
                await self._jobs.heartbeat(
                    export_id,
                    ExportProgress(
                        1,
                        ExportStage.WRITING,
                        selections_total,
                        selections_completed,
                        artifacts_closed,
                        prior_rows + count,
                    ),
                )

    async def _software_versions(self, connection: asyncpg.Connection) -> SoftwareVersions:
        postgres = await connection.fetchval("SHOW server_version")
        timescaledb = await connection.fetchval(
            "SELECT extversion FROM pg_extension WHERE extname='timescaledb'"
        )
        if not isinstance(postgres, str) or not isinstance(timescaledb, str):
            raise DataInvariantError()
        return SoftwareVersions(__version__, postgres, timescaledb, pyarrow.__version__)

    def _manifest(
        self,
        export_id: UUID,
        request: TrainingExportRequest,
        snapshot_started_at: datetime,
        versions: SoftwareVersions,
        resolved: tuple[ResolvedExportSelection, ...],
        summaries: tuple[SelectionExportSummary, ...],
        artifacts: tuple[StagedArtifact, ...],
    ) -> ExportManifest:
        instruments = tuple(dict.fromkeys(item.instrument_metadata for item in resolved))
        schemas_by_name = {}
        for item in resolved:
            schema = self._schemas.for_selection(item.selection)
            schemas_by_name[schema.name] = ManifestSchema(
                schema.name,
                schema.version,
                schema.membership_field,
                tuple(
                    ParquetFieldDescriptor(field.name, str(field.type), field.nullable)
                    for field in schema.arrow
                ),
            )
        semantics = tuple(_source_semantics(item) for item in resolved)
        return ExportManifest(
            request.version,
            export_id,
            request,
            snapshot_started_at,
            request.end,
            versions,
            instruments,
            tuple(schemas_by_name.values()),
            semantics,
            request.splits,
            summaries,
            artifacts,
            request.lifecycle,
        )

    async def _publish(self, manifest: ExportManifest) -> None:
        async with self._pool.acquire() as connection, connection.transaction():
            await self._jobs.publish_completed(
                connection,
                manifest.export_id,
                manifest,
                manifest.artifacts,
            )

    async def _fail(
        self,
        claim: ExportClaim,
        code: str,
        retryable: bool,
        now: datetime,
    ) -> None:
        self.last_error_code = code
        if retryable and claim.job.attempt_count < self._max_attempts:
            exponent = max(0, claim.job.attempt_count - 1)
            base = min(900.0, float(self._retry_base_seconds * (2**exponent)))
            jitter = self._jitter()
            if not 0 <= jitter <= 1:
                raise DataInvariantError()
            await self._jobs.mark_retry(
                claim.job.id,
                next_attempt_at=_utc(now) + timedelta(seconds=base * (1 + jitter * 0.25)),
                error_code=code,
            )
        else:
            await self._jobs.mark_failed(claim.job.id, error_code=code)

    def _recover_or_remove_corrupt(
        self, export_id: UUID, request: TrainingExportRequest
    ) -> ExportManifest | None:
        try:
            return self._publication.recover(export_id, request)
        except (DataInvariantError, ExportStorageUnavailableError):
            _remove(self._publication.final_dir(export_id))
            return None

    def _reset_staging(self, export_id: UUID) -> None:
        staging = self._publication.staging_dir(export_id)
        if staging.exists() or staging.is_symlink():
            _remove(staging)


class ExportCleanupWorker:
    def __init__(
        self,
        *,
        pool: ConnectionPool,
        jobs: ExportRepository,
        publication: ExportPublication,
        cleanup_after: timedelta,
    ) -> None:
        if cleanup_after <= timedelta(0):
            raise ValueError("export_cleanup_after_must_be_positive")
        self._pool = pool
        self._jobs = jobs
        self._publication = publication
        self._cleanup_after = cleanup_after

    async def run_once(self, now: datetime) -> int:
        instant = _utc(now)
        root = self._publication.root
        if not root.exists():
            return 0
        cutoff = instant - self._cleanup_after
        removed = 0
        for child in await asyncio.to_thread(lambda: tuple(root.iterdir())):
            parsed = _export_child(child.name)
            if parsed is None or is_link_like(child):
                continue
            export_id, staging = parsed
            safe = (
                self._publication.staging_dir(export_id)
                if staging
                else self._publication.final_dir(export_id)
            )
            if safe != child.resolve(strict=False):
                continue
            job = await self._jobs.get(export_id)
            if staging:
                modified = datetime.fromtimestamp(child.stat(follow_symlinks=False).st_mtime, UTC)
                if modified >= cutoff:
                    continue
                if (
                    job is not None
                    and job.status is ExportStatus.RUNNING
                    and job.updated_at >= cutoff
                ):
                    continue
            elif job is not None and job.status is not ExportStatus.DELETED:
                continue
            await asyncio.to_thread(_remove, safe)
            removed += 1
        return removed


def _source_semantics(selection: ResolvedExportSelection) -> ExportSourceSemantics:
    item = selection.selection
    if isinstance(item, CandleExportSelection):
        return ExportSourceSemantics(
            item, "open_time", "market_candles", "is_closed=true", False, False
        )
    if isinstance(item, FundingExportSelection):
        return ExportSourceSemantics(item, "funding_time", "funding_rates", "settled", False, False)
    if isinstance(item, OpenInterestExportSelection):
        return ExportSourceSemantics(
            item,
            "sample_time",
            "open_interest",
            "native_observation",
            False,
            False,
        )
    if isinstance(item, StatisticsExportSelection):
        return ExportSourceSemantics(
            item,
            "start_time",
            "market_statistics",
            "is_final=true",
            False,
            False,
        )
    raise DataInvariantError()


def _remove(path: Path) -> None:
    if path.is_symlink() or path.is_file():
        path.unlink(missing_ok=True)
    elif path.is_dir():
        shutil.rmtree(path)


def _export_child(name: str) -> tuple[UUID, bool] | None:
    staging = name.endswith(".tmp")
    value = name[:-4] if staging else name
    try:
        export_id = UUID(value)
    except ValueError:
        return None
    if str(export_id) != value:
        return None
    return export_id, staging


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise DataInvariantError()
    offset = value.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise DataInvariantError()
    return value.astimezone(UTC)
