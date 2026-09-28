"""Durable database lifecycle for training export jobs and artifacts."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import import_module
from typing import Protocol, cast
from uuid import UUID

import asyncpg

from historian.domain.errors import (
    DataInvariantError,
    ExportDeletedError,
    ExportNotCompletedError,
    ExportNotFoundError,
    ValidationError,
)
from historian.domain.exports import (
    ExportCapabilities,
    ExportDataType,
    ExportManifest,
    ExportProgress,
    ExportStage,
    ExportStatus,
    PublishedArtifact,
    StagedArtifact,
    TrainingExportRequest,
    canonical_json_dumps,
    decode_export_progress,
    decode_export_request,
    encode_export_progress,
    encode_export_request,
)
from historian.domain.query import JsonValue
from historian.domain.statistics import DurationCode

_ERROR_CODE = re.compile(r"^[a-z][a-z0-9_]{0,127}$", re.ASCII)


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


@dataclass(frozen=True, slots=True)
class ExportJob:
    id: UUID
    status: ExportStatus
    request: TrainingExportRequest
    progress: ExportProgress
    snapshot_started_at: datetime | None
    source_cutoff: datetime | None
    attempt_count: int
    last_error: str | None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None
    deleted_at: datetime | None


@dataclass(frozen=True, slots=True)
class ExportClaim:
    job: ExportJob
    claimed_at: datetime


class ExportRepository:
    def __init__(
        self,
        pool: ConnectionPool,
        *,
        max_attempts: int = 3,
        capabilities: ExportCapabilities | None = None,
    ) -> None:
        if type(max_attempts) is not int or max_attempts <= 0:
            raise ValueError("export_max_attempts_must_be_positive")
        self._pool = pool
        self._max_attempts = max_attempts
        self._capabilities = capabilities

    async def create(self, request: TrainingExportRequest) -> ExportJob:
        progress = ExportProgress(
            version=1,
            stage=ExportStage.QUEUED,
            selections_total=len(request.selections),
            selections_completed=0,
            artifacts_closed=0,
            rows_written=0,
        )
        async with self._pool.acquire() as connection:
            row = await connection.fetchrow(
                """
                INSERT INTO dataset_exports(status,request,progress)
                VALUES('pending',$1::jsonb,$2::jsonb)
                RETURNING *
                """,
                encode_export_request(request),
                encode_export_progress(progress),
            )
        if row is None:
            raise DataInvariantError()
        return self._job(row)

    async def get(self, export_id: UUID) -> ExportJob | None:
        _require_uuid(export_id)
        async with self._pool.acquire() as connection:
            row = await connection.fetchrow("SELECT * FROM dataset_exports WHERE id=$1", export_id)
        return None if row is None else self._job(row)

    async def claim_due(self, now: datetime) -> ExportClaim | None:
        claimed_at = _utc(now)
        async with self._pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow(
                """
                WITH candidate AS (
                    SELECT id
                    FROM dataset_exports
                    WHERE (
                        status='pending'
                        OR (status='failed' AND next_attempt_at IS NOT NULL
                            AND next_attempt_at <= $1)
                    )
                      AND attempt_count < $2
                    ORDER BY created_at,id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE dataset_exports AS job
                SET status='running',claimed_at=$1,heartbeat_at=$1,
                    attempt_count=attempt_count+1,next_attempt_at=NULL,
                    progress=jsonb_build_object(
                        'version',1,'stage','snapshot',
                        'selections_total',jsonb_array_length(job.request->'selections'),
                        'selections_completed',0,'artifacts_closed',0,'rows_written',0
                    ),
                    updated_at=clock_timestamp(),last_error=NULL
                FROM candidate
                WHERE job.id=candidate.id
                RETURNING job.*
                """,
                claimed_at,
                self._max_attempts,
            )
        if row is None:
            return None
        return ExportClaim(job=self._job(row), claimed_at=claimed_at)

    async def recover_stale(self, stale_before: datetime) -> int:
        boundary = _utc(stale_before)
        async with self._pool.acquire() as connection, connection.transaction():
            result = await connection.execute(
                """
                UPDATE dataset_exports
                SET status='failed',last_error='export_worker_abandoned',
                    next_attempt_at=CASE WHEN attempt_count < $2
                                         THEN clock_timestamp() ELSE NULL END,
                    updated_at=clock_timestamp()
                WHERE status='running' AND heartbeat_at < $1
                """,
                boundary,
                self._max_attempts,
            )
        return _updated_count(result)

    async def record_snapshot(
        self, export_id: UUID, snapshot_started_at: datetime, source_cutoff: datetime
    ) -> None:
        await self._running_update(
            """
            UPDATE dataset_exports
            SET snapshot_started_at=$2,source_cutoff=$3,updated_at=clock_timestamp()
            WHERE id=$1 AND status='running'
            """,
            export_id,
            _utc(snapshot_started_at),
            _utc(source_cutoff),
        )

    async def heartbeat(self, export_id: UUID, progress: ExportProgress) -> None:
        await self._running_update(
            """
            UPDATE dataset_exports
            SET heartbeat_at=clock_timestamp(),progress=$2::jsonb,updated_at=clock_timestamp()
            WHERE id=$1 AND status='running'
            """,
            export_id,
            encode_export_progress(progress),
        )

    async def mark_retry(
        self, export_id: UUID, *, next_attempt_at: datetime, error_code: str
    ) -> None:
        await self._running_update(
            """
            UPDATE dataset_exports
            SET status='failed',next_attempt_at=$2,last_error=$3,
                updated_at=clock_timestamp()
            WHERE id=$1 AND status='running'
            """,
            export_id,
            _utc(next_attempt_at),
            _require_error_code(error_code),
        )

    async def mark_failed(self, export_id: UUID, *, error_code: str) -> None:
        await self._running_update(
            """
            UPDATE dataset_exports
            SET status='failed',next_attempt_at=NULL,last_error=$2,
                updated_at=clock_timestamp()
            WHERE id=$1 AND status='running'
            """,
            export_id,
            _require_error_code(error_code),
        )

    async def publish_completed(
        self,
        connection: asyncpg.Connection,
        export_id: UUID,
        manifest: ExportManifest,
        artifacts: tuple[StagedArtifact, ...],
    ) -> None:
        _require_uuid(export_id)
        if not connection.is_in_transaction():
            raise DataInvariantError()
        if manifest.export_id != export_id or manifest.artifacts != artifacts:
            raise DataInvariantError()
        manifest_json = canonical_json_dumps(manifest)
        row = await connection.fetchrow(
            "SELECT * FROM dataset_exports WHERE id=$1 FOR UPDATE", export_id
        )
        if row is None:
            raise ExportNotFoundError({"export_id": str(export_id)})
        status = ExportStatus(row["status"])
        if status is ExportStatus.COMPLETED:
            await self._assert_same_publication(connection, row, manifest_json, artifacts)
            return
        if status is ExportStatus.DELETED:
            raise ExportDeletedError({"export_id": str(export_id)})
        if status is not ExportStatus.RUNNING:
            raise DataInvariantError()
        for item in artifacts:
            await connection.execute(
                """
                INSERT INTO dataset_artifacts(
                    id,export_id,data_type,relative_path,partition_values,byte_size,
                    row_count,min_event_time,max_event_time,sha256
                ) VALUES($1,$2,$3,$4,$5::jsonb,$6,$7,$8,$9,$10)
                """,
                item.id,
                export_id,
                item.data_type.value,
                item.relative_path,
                canonical_json_dumps(item.partition_values),
                item.byte_size,
                item.row_count,
                item.min_event_time,
                item.max_event_time,
                item.sha256,
            )
        complete = ExportProgress(
            version=1,
            stage=ExportStage.COMPLETE,
            selections_total=len(manifest.request.selections),
            selections_completed=len(manifest.request.selections),
            artifacts_closed=len(artifacts),
            rows_written=sum(item.row_count for item in artifacts),
        )
        changed = await connection.execute(
            """
            UPDATE dataset_exports
            SET status='completed',manifest=$2::jsonb,snapshot_started_at=$3,
                source_cutoff=$4,progress=$5::jsonb,next_attempt_at=NULL,last_error=NULL,
                completed_at=clock_timestamp(),updated_at=clock_timestamp()
            WHERE id=$1 AND status='running'
            """,
            export_id,
            manifest_json,
            manifest.snapshot_started_at,
            manifest.source_cutoff,
            encode_export_progress(complete),
        )
        if changed != "UPDATE 1":
            raise DataInvariantError()

    async def get_manifest(self, export_id: UUID) -> ExportManifest | None:
        _require_uuid(export_id)
        async with self._pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT status,manifest FROM dataset_exports WHERE id=$1", export_id
            )
        if row is None:
            return None
        status = ExportStatus(row["status"])
        if status is ExportStatus.DELETED:
            raise ExportDeletedError({"export_id": str(export_id)})
        if status is not ExportStatus.COMPLETED or row["manifest"] is None:
            raise ExportNotCompletedError({"export_id": str(export_id)})
        decoder = cast(
            Callable[[object], ExportManifest],
            import_module("historian.exports.manifest").decode_manifest,
        )
        return decoder(row["manifest"])

    async def get_artifact(self, export_id: UUID, artifact_id: UUID) -> PublishedArtifact | None:
        _require_uuid(export_id)
        _require_uuid(artifact_id)
        async with self._pool.acquire() as connection:
            row = await connection.fetchrow(
                """
                SELECT artifact.*
                FROM dataset_artifacts AS artifact
                JOIN dataset_exports AS job ON job.id=artifact.export_id
                WHERE artifact.export_id=$1 AND artifact.id=$2
                  AND artifact.deleted_at IS NULL AND job.status='completed'
                  AND job.deleted_at IS NULL
                """,
                export_id,
                artifact_id,
            )
        return None if row is None else _published_artifact(row)

    async def mark_deleted(self, export_id: UUID) -> tuple[PublishedArtifact, ...]:
        _require_uuid(export_id)
        async with self._pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow(
                "SELECT status FROM dataset_exports WHERE id=$1 FOR UPDATE", export_id
            )
            if row is None:
                raise ExportNotFoundError({"export_id": str(export_id)})
            status = ExportStatus(row["status"])
            if status is ExportStatus.DELETED:
                return ()
            if status not in (ExportStatus.COMPLETED, ExportStatus.FAILED):
                raise ExportNotCompletedError({"export_id": str(export_id)})
            rows = await connection.fetch(
                """
                SELECT * FROM dataset_artifacts
                WHERE export_id=$1 AND deleted_at IS NULL
                ORDER BY id
                """,
                export_id,
            )
            await connection.execute(
                """
                UPDATE dataset_artifacts SET deleted_at=clock_timestamp()
                WHERE export_id=$1 AND deleted_at IS NULL
                """,
                export_id,
            )
            await connection.execute(
                """
                UPDATE dataset_exports
                SET status='deleted',deleted_at=clock_timestamp(),updated_at=clock_timestamp()
                WHERE id=$1
                """,
                export_id,
            )
        return tuple(_published_artifact(item) for item in rows)

    async def _running_update(self, sql: str, export_id: UUID, *arguments: object) -> None:
        _require_uuid(export_id)
        async with self._pool.acquire() as connection, connection.transaction():
            result = await connection.execute(sql, export_id, *arguments)
        if result != "UPDATE 1":
            raise DataInvariantError()

    async def _assert_same_publication(
        self,
        connection: asyncpg.Connection,
        job_row: asyncpg.Record,
        manifest_json: str,
        artifacts: tuple[StagedArtifact, ...],
    ) -> None:
        stored_manifest = _canonical_database_json(job_row["manifest"])
        if stored_manifest != manifest_json:
            raise DataInvariantError()
        rows = await connection.fetch(
            "SELECT * FROM dataset_artifacts WHERE export_id=$1 ORDER BY relative_path",
            job_row["id"],
        )
        stored = tuple(_published_artifact(row) for row in rows)
        expected = tuple(
            PublishedArtifact(
                id=item.id,
                data_type=item.data_type,
                relative_path=item.relative_path,
                partition_values=item.partition_values,
                byte_size=item.byte_size,
                row_count=item.row_count,
                min_event_time=item.min_event_time,
                max_event_time=item.max_event_time,
                sha256=item.sha256,
            )
            for item in sorted(artifacts, key=lambda value: value.relative_path)
        )
        if stored != expected:
            raise DataInvariantError()

    def _job(self, row: Mapping[str, object]) -> ExportJob:
        capabilities = self._capabilities or _permissive_capabilities()
        try:
            request = decode_export_request(row["request"], capabilities)
            progress = decode_export_progress(row["progress"])
            return ExportJob(
                id=cast(UUID, row["id"]),
                status=ExportStatus(cast(str, row["status"])),
                request=request,
                progress=progress,
                snapshot_started_at=cast(datetime | None, row["snapshot_started_at"]),
                source_cutoff=cast(datetime | None, row["source_cutoff"]),
                attempt_count=cast(int, row["attempt_count"]),
                last_error=cast(str | None, row["last_error"]),
                created_at=cast(datetime, row["created_at"]),
                updated_at=cast(datetime, row["updated_at"]),
                completed_at=cast(datetime | None, row["completed_at"]),
                deleted_at=cast(datetime | None, row["deleted_at"]),
            )
        except (DataInvariantError, KeyError, TypeError, ValidationError, ValueError):
            raise DataInvariantError() from None


def _published_artifact(row: Mapping[str, object]) -> PublishedArtifact:
    minimum = row["min_event_time"]
    maximum = row["max_event_time"]
    if not isinstance(minimum, datetime) or not isinstance(maximum, datetime):
        raise DataInvariantError()
    partition_values = _database_json_object(row["partition_values"])
    try:
        return PublishedArtifact(
            id=cast(UUID, row["id"]),
            data_type=ExportDataType(_require_string(row["data_type"])),
            relative_path=cast(str, row["relative_path"]),
            partition_values=cast(dict[str, JsonValue], partition_values),
            byte_size=cast(int, row["byte_size"]),
            row_count=cast(int, row["row_count"]),
            min_event_time=minimum,
            max_event_time=maximum,
            sha256=cast(str, row["sha256"]),
        )
    except (KeyError, TypeError, ValueError):
        raise DataInvariantError() from None


def _database_json_object(value: object) -> dict[str, object]:
    if isinstance(value, str):
        parsed = json.loads(value)
    else:
        parsed = value
    if not isinstance(parsed, dict) or not all(isinstance(key, str) for key in parsed):
        raise DataInvariantError()
    return cast(dict[str, object], parsed)


def _canonical_database_json(value: object) -> str:
    return canonical_json_dumps(_database_json_object(value))


def _permissive_capabilities() -> ExportCapabilities:
    return ExportCapabilities(
        candle_intervals_seconds=frozenset({60}),
        open_interest_resolutions_seconds=frozenset({60, 300}),
        statistics_durations=frozenset(DurationCode),
        statistics_schema_versions=frozenset({1}),
        max_selections=100,
    )


def _require_uuid(value: object) -> UUID:
    if not isinstance(value, UUID):
        raise ValueError("export_id_must_be_uuid")
    return value


def _require_error_code(value: object) -> str:
    if not isinstance(value, str) or _ERROR_CODE.fullmatch(value) is None:
        raise ValueError("invalid_export_error_code")
    return value


def _require_string(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("export_value_must_be_string")
    return value


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("export_time_must_be_utc")
    offset = value.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise ValueError("export_time_must_be_utc")
    return value.astimezone(UTC)


def _updated_count(result: str) -> int:
    try:
        operation, count = result.split()
        if operation != "UPDATE":
            raise ValueError
        return int(count)
    except (TypeError, ValueError):
        raise DataInvariantError() from None
