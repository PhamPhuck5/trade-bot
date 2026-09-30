"""Shared application service for durable training exports."""

from __future__ import annotations

import asyncio
import shutil
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol
from uuid import UUID

import asyncpg

from historian.domain.errors import (
    ArtifactNotFoundError,
    DataInvariantError,
    ExportDeletedError,
    ExportNotCompletedError,
    ExportNotFoundError,
    ExportStorageUnavailableError,
)
from historian.domain.export_profiles import (
    TrainingProfileExportRequest,
    TrainingProfileSettings,
    expand_training_full_v1,
    training_full_v1_selections,
)
from historian.domain.exports import (
    ExportCapabilities,
    ExportManifest,
    ExportProgress,
    ExportStatus,
    ManifestSummary,
    ResolvedExportSelection,
    StatisticsExportSelection,
    TrainingExportRequest,
    validate_export_request,
)
from historian.exports.publication import ExportPublication, resolve_under
from historian.repositories.export_data import ExportDataRepository
from historian.repositories.exports import ExportJob, ExportRepository
from historian.repositories.queries import QueryRepository
from historian.services.static_cutoffs import StaticCutoffService


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


@dataclass(frozen=True, slots=True)
class ExportStatusView:
    export_id: UUID
    status: ExportStatus
    attempt_count: int
    progress: ExportProgress
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None
    failure_code: str | None
    manifest_summary: ManifestSummary | None
    artifact_urls: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ArtifactDownload:
    path: Path
    filename: str
    byte_size: int
    sha256: str


class TrainingExportService:
    def __init__(
        self,
        *,
        jobs: ExportRepository,
        queries: QueryRepository,
        data: ExportDataRepository,
        pool: ConnectionPool,
        publication: ExportPublication,
        capabilities: ExportCapabilities,
        profile_settings: TrainingProfileSettings | None = None,
        static_cutoffs: StaticCutoffService | None = None,
    ) -> None:
        self._jobs = jobs
        self._queries = queries
        self._data = data
        self._pool = pool
        self._publication = publication
        self._capabilities = capabilities
        self._profile_settings = profile_settings
        self._static_cutoffs = static_cutoffs

    async def request_profile_export(
        self, request: TrainingProfileExportRequest
    ) -> ExportStatusView:
        if self._profile_settings is None or self._static_cutoffs is None:
            raise DataInvariantError()
        selections = training_full_v1_selections(self._profile_settings)
        snapshot = await self._static_cutoffs.resolve(
            selections,
            evaluation_time=request.evaluation_time,
            requested_end=request.end,
        )
        expanded = expand_training_full_v1(request, self._profile_settings, snapshot)
        return await self.request_export(expanded)

    async def request_export(self, request: TrainingExportRequest) -> ExportStatusView:
        validate_export_request(request, self._capabilities)
        resolved = await self._resolve(request)
        for item in resolved:
            selection = item.selection
            if isinstance(selection, StatisticsExportSelection):
                retained_from = await self._queries.statistics_retained_from(
                    item.instrument_id,
                    selection.duration_code,
                    selection.feature_schema_version,
                )
                self._data.assert_retained(item, request.start, retained_from)
        async with self._pool.acquire() as connection:
            async with connection.transaction(readonly=True):
                for item in resolved:
                    await self._data.assert_finalized(connection, item, request.start, request.end)
        return await self._view(await self._jobs.create(request))

    async def get_export(self, export_id: UUID) -> ExportStatusView:
        job = await self._required_job(export_id)
        return await self._view(job)

    async def get_manifest(self, export_id: UUID) -> ExportManifest:
        await self._required_job(export_id)
        manifest = await self._jobs.get_manifest(export_id)
        if manifest is None:
            raise ExportNotFoundError({"export_id": str(export_id)})
        return manifest

    async def get_artifact(self, export_id: UUID, artifact_id: UUID) -> ArtifactDownload:
        job = await self._required_job(export_id)
        if job.status is ExportStatus.DELETED:
            raise ExportDeletedError({"export_id": str(export_id)})
        if job.status is not ExportStatus.COMPLETED:
            raise ExportNotCompletedError({"export_id": str(export_id)})
        artifact = await self._jobs.get_artifact(export_id, artifact_id)
        if artifact is None:
            raise ArtifactNotFoundError(
                {"export_id": str(export_id), "artifact_id": str(artifact_id)}
            )
        final = self._publication.final_dir(export_id)
        path = resolve_under(final, Path(artifact.relative_path))
        try:
            valid = (
                not path.is_symlink()
                and path.is_file()
                and path.stat().st_size == artifact.byte_size
            )
        except OSError:
            valid = False
        if not valid:
            raise ExportStorageUnavailableError({"reason": "export_artifact_invalid"})
        return ArtifactDownload(
            path,
            f"{artifact.data_type.value}-{artifact.id}.parquet",
            artifact.byte_size,
            artifact.sha256,
        )

    async def delete_export(self, export_id: UUID) -> None:
        await self._jobs.mark_deleted(export_id)
        if not self._publication.root.exists():
            return
        for path in (
            self._publication.staging_dir(export_id),
            self._publication.final_dir(export_id),
        ):
            try:
                await asyncio.to_thread(_remove_generated_path, path)
            except OSError:
                raise ExportStorageUnavailableError({"reason": "export_delete_failed"}) from None

    async def _resolve(self, request: TrainingExportRequest) -> tuple[ResolvedExportSelection, ...]:
        instruments = {}
        resolved: list[ResolvedExportSelection] = []
        for selection in request.selections:
            key = selection.instrument
            if key not in instruments:
                instruments[key] = await self._queries.resolve_instrument(key)
            instrument = instruments[key]
            if instrument is None:
                raise ExportNotFoundError({"reason": "export_instrument_not_found"})
            resolved.append(
                ResolvedExportSelection(
                    selection,
                    instrument.instrument_id,
                    instrument.record,
                )
            )
        return tuple(resolved)

    async def _required_job(self, export_id: UUID) -> ExportJob:
        job = await self._jobs.get(export_id)
        if job is None:
            raise ExportNotFoundError({"export_id": str(export_id)})
        return job

    async def _view(self, job: ExportJob) -> ExportStatusView:
        manifest = None
        if job.status is ExportStatus.COMPLETED:
            manifest = await self._jobs.get_manifest(job.id)
        summary = None if manifest is None else _manifest_summary(manifest)
        urls = (
            ()
            if manifest is None
            else tuple(
                f"/v1/datasets/exports/{job.id}/artifacts/{artifact.id}"
                for artifact in manifest.artifacts
            )
        )
        return ExportStatusView(
            export_id=job.id,
            status=job.status,
            attempt_count=job.attempt_count,
            progress=job.progress,
            created_at=job.created_at,
            updated_at=job.updated_at,
            completed_at=job.completed_at,
            failure_code=job.last_error if job.status is ExportStatus.FAILED else None,
            manifest_summary=summary,
            artifact_urls=urls,
        )


def _manifest_summary(manifest: ExportManifest) -> ManifestSummary:
    return ManifestSummary(
        version=manifest.version,
        snapshot_started_at=manifest.snapshot_started_at,
        source_cutoff=manifest.source_cutoff,
        selection_count=len(manifest.selections),
        artifact_count=len(manifest.artifacts),
        row_count=sum(item.row_count for item in manifest.selections),
        gap_count=sum(len(item.gaps) for item in manifest.selections),
    )


def _remove_generated_path(path: Path) -> None:
    if path.is_symlink():
        raise OSError("export_symlink_not_removed")
    if path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)
