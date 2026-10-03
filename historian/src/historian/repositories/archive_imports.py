"""Durable state transitions for checksum-verified archive imports."""

from __future__ import annotations

import re
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol, cast
from uuid import UUID

import asyncpg

from historian.domain.market import MarketType
from historian.domain.statistics import DurationCode, bucket_for
from historian.exchanges.binance.archive.catalog import ArchiveObject, ArchivePeriodKind
from historian.exchanges.binance.archive.planner import ArchivePlanningSnapshot

_ERROR_CODE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class ArchiveImportError(RuntimeError):
    """A stable archive-ledger error which does not expose database details."""


class ArchiveImportStateError(ArchiveImportError):
    """The requested transition was not valid for the current ledger state."""


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class ChecksumFetcher(Protocol):
    async def fetch_checksum(self, archive: ArchiveObject) -> str: ...


@dataclass(frozen=True, slots=True)
class ArchiveRegistration:
    instrument_id: int
    data_type: str
    resolution: str
    period_kind: ArchivePeriodKind
    period_start: datetime
    period_end: datetime
    source_url: str
    content_length: int | None


@dataclass(frozen=True, slots=True)
class ArchiveClaim:
    id: UUID
    instrument_id: int
    market_type: MarketType
    exchange_symbol: str
    data_type: str
    resolution: str
    period_kind: ArchivePeriodKind
    period_start: datetime
    period_end: datetime
    source_url: str
    content_length: int | None
    attempt_count: int
    expected_sha256: str | None
    actual_sha256: str | None
    row_count: int | None
    processed_through: datetime | None
    completed_at: datetime | None


@dataclass(frozen=True, slots=True)
class ArchiveCommitResult:
    row_count: int
    min_event_time: datetime | None
    max_event_time: datetime | None
    first_native_sequence: int | None
    last_native_sequence: int | None
    processed_through: datetime


class ArchiveImportRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    async def register(self, registration: ArchiveRegistration) -> UUID:
        _validate_registration(registration)
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                archive_id = await connection.fetchval(
                    """
                    INSERT INTO archive_imports(
                        instrument_id,data_type,resolution,period_kind,period_start,
                        period_end,source_url,content_length,status
                    ) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'pending')
                    ON CONFLICT (instrument_id,data_type,resolution,period_start,period_end)
                    DO UPDATE SET source_url=EXCLUDED.source_url,
                        content_length=EXCLUDED.content_length,
                        status=CASE WHEN archive_imports.status='completed'
                                    THEN 'stale' ELSE archive_imports.status END,
                        processed_through=CASE WHEN archive_imports.status='completed'
                                               THEN NULL ELSE archive_imports.processed_through END,
                        updated_at=clock_timestamp()
                    RETURNING id
                    """,
                    registration.instrument_id,
                    registration.data_type,
                    registration.resolution,
                    registration.period_kind.value,
                    registration.period_start,
                    registration.period_end,
                    registration.source_url,
                    registration.content_length,
                )
                return cast(UUID, archive_id)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise ArchiveImportError("archive_persistence_error") from error

    async def claim_due(
        self,
        now: datetime,
        limit: int = 1,
        *,
        data_type: str = "aggTrades",
        resolution: str = "",
        instrument_ids: tuple[int, ...] | None = None,
    ) -> tuple[ArchiveClaim, ...]:
        _require_utc(now, "invalid_archive_claim_time")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ArchiveImportError("invalid_archive_claim_limit")
        if (data_type, resolution) not in {("aggTrades", ""), ("klines", "1m")}:
            raise ArchiveImportError("invalid_archive_claim_identity")
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                rows = await connection.fetch(
                    """
                    WITH due AS (
                        SELECT archive_imports.id
                        FROM archive_imports
                        WHERE status IN ('pending','failed','stale')
                          AND (next_attempt_at IS NULL OR next_attempt_at <= $1)
                          AND data_type=$3 AND resolution=$4
                          AND ($5::bigint[] IS NULL OR instrument_id=ANY($5::bigint[]))
                        ORDER BY period_start,created_at,id
                        FOR UPDATE SKIP LOCKED
                        LIMIT $2
                    ), claimed AS (
                        UPDATE archive_imports AS archive
                        SET status='downloading',attempt_count=archive.attempt_count+1,
                            next_attempt_at=NULL,updated_at=$1
                        FROM due
                        WHERE archive.id=due.id
                        RETURNING archive.*
                    )
                    SELECT claimed.*,instruments.market_type,instruments.exchange_symbol
                    FROM claimed
                    JOIN instruments ON instruments.id=claimed.instrument_id
                    ORDER BY claimed.period_start,claimed.created_at,claimed.id
                    """,
                    now,
                    limit,
                    data_type,
                    resolution,
                    instrument_ids,
                )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise ArchiveImportError("archive_persistence_error") from error
        return tuple(_claim(row) for row in rows)

    async def restore_completed_if_unchanged(
        self,
        connection: asyncpg.Connection,
        claim_id: UUID,
        actual_sha256: str,
    ) -> bool:
        """Complete a re-registered source without replay when its durable facts still exist."""
        _require_uuid(claim_id)
        checksum = _require_sha256(actual_sha256)
        changed = await connection.fetchval(
            """
            UPDATE archive_imports
            SET status='completed',processed_through=period_end,
                next_attempt_at=NULL,last_error=NULL,completed_at=clock_timestamp(),
                updated_at=clock_timestamp()
            WHERE id=$1 AND status='downloading' AND actual_sha256=$2
              AND row_count IS NOT NULL AND completed_at IS NOT NULL
            RETURNING true
            """,
            claim_id,
            checksum,
        )
        return changed is True

    async def mark_verified(
        self,
        claim_id: UUID,
        expected_sha256: str,
        actual_sha256: str,
        byte_count: int,
    ) -> None:
        _require_uuid(claim_id)
        expected = _require_sha256(expected_sha256)
        actual = _require_sha256(actual_sha256)
        if expected != actual or isinstance(byte_count, bool) or byte_count < 0:
            raise ArchiveImportError("invalid_archive_verification")
        await self._transition(
            """
            UPDATE archive_imports
            SET status='verified',expected_sha256=$2,actual_sha256=$3,
                content_length=$4,row_count=NULL,min_event_time=NULL,max_event_time=NULL,
                first_native_sequence=NULL,last_native_sequence=NULL,processed_through=NULL,
                completed_at=NULL,updated_at=clock_timestamp()
            WHERE id=$1 AND status='downloading'
            RETURNING 1
            """,
            claim_id,
            expected,
            actual,
            byte_count,
        )

    async def mark_processing(self, claim_id: UUID) -> None:
        _require_uuid(claim_id)
        await self._transition(
            "UPDATE archive_imports SET status='processing',updated_at=clock_timestamp() "
            "WHERE id=$1 AND status='verified' RETURNING 1",
            claim_id,
        )

    async def mark_progress(
        self,
        connection: asyncpg.Connection,
        claim_id: UUID,
        result: ArchiveCommitResult,
    ) -> None:
        _require_uuid(claim_id)
        _validate_result(result)
        changed = await connection.fetchval(
            """
            UPDATE archive_imports
            SET row_count=$2,min_event_time=$3,max_event_time=$4,
                first_native_sequence=$5,last_native_sequence=$6,
                processed_through=$7,updated_at=clock_timestamp()
            WHERE id=$1 AND status='processing'
              AND period_start <= $7 AND $7 <= period_end
              AND (processed_through IS NULL OR processed_through <= $7)
            RETURNING 1
            """,
            claim_id,
            result.row_count,
            result.min_event_time,
            result.max_event_time,
            result.first_native_sequence,
            result.last_native_sequence,
            result.processed_through,
        )
        if changed is None:
            raise ArchiveImportStateError("archive_state_conflict")

    async def mark_completed(
        self,
        connection: asyncpg.Connection,
        claim_id: UUID,
        result: ArchiveCommitResult,
    ) -> None:
        _require_uuid(claim_id)
        _validate_result(result)
        changed = await connection.fetchval(
            """
            UPDATE archive_imports
            SET status='completed',row_count=$2,min_event_time=$3,max_event_time=$4,
                first_native_sequence=$5,last_native_sequence=$6,processed_through=$7,
                next_attempt_at=NULL,last_error=NULL,completed_at=clock_timestamp(),
                updated_at=clock_timestamp()
            WHERE id=$1 AND status='processing' AND $7=period_end
              AND (processed_through IS NULL OR processed_through <= $7)
            RETURNING 1
            """,
            claim_id,
            result.row_count,
            result.min_event_time,
            result.max_event_time,
            result.first_native_sequence,
            result.last_native_sequence,
            result.processed_through,
        )
        if changed is None:
            raise ArchiveImportStateError("archive_state_conflict")

    async def mark_retry(
        self,
        claim_id: UUID,
        next_attempt_at: datetime,
        error_code: str,
    ) -> None:
        _require_uuid(claim_id)
        _require_utc(next_attempt_at, "invalid_archive_retry_time")
        sanitized = _sanitize_error(error_code)
        await self._transition(
            """
            UPDATE archive_imports
            SET status='failed',next_attempt_at=$2,last_error=$3,
                completed_at=NULL,updated_at=clock_timestamp()
            WHERE id=$1 AND status IN ('downloading','verified','processing','stale')
            RETURNING 1
            """,
            claim_id,
            next_attempt_at,
            sanitized,
        )

    async def mark_stale(self, claim_id: UUID, expected_sha256: str) -> None:
        _require_uuid(claim_id)
        expected = _require_sha256(expected_sha256)
        await self._transition(
            """
            UPDATE archive_imports
            SET status='stale',expected_sha256=$2,processed_through=NULL,
                row_count=NULL,min_event_time=NULL,max_event_time=NULL,
                first_native_sequence=NULL,last_native_sequence=NULL,
                next_attempt_at=NULL,last_error=NULL,completed_at=NULL,
                updated_at=clock_timestamp()
            WHERE id=$1 AND status IN ('completed','downloading')
            RETURNING 1
            """,
            claim_id,
            expected,
        )

    async def recover_abandoned(self, stale_before: datetime) -> int:
        _require_utc(stale_before, "invalid_archive_recovery_time")
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                result = await connection.execute(
                    """
                    UPDATE archive_imports
                    SET status='failed',next_attempt_at=NULL,
                        last_error='archive_claim_stale',completed_at=NULL,
                        updated_at=clock_timestamp()
                    WHERE status IN ('downloading','verified','processing')
                      AND updated_at < $1
                    """,
                    stale_before,
                )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise ArchiveImportError("archive_persistence_error") from error
        return int(result.rsplit(" ", 1)[-1])

    async def load_covering_sources(
        self, instrument_id: int, start: datetime, end: datetime, current_id: UUID
    ) -> tuple[ArchiveClaim, ...]:
        """Read verified component facts without holding a transaction over their I/O."""
        async with self._pool.acquire() as connection:
            rows = await connection.fetch(
                """
                SELECT archive.*,instruments.market_type,instruments.exchange_symbol
                FROM archive_imports AS archive
                JOIN instruments ON instruments.id=archive.instrument_id
                WHERE archive.instrument_id=$1 AND data_type='aggTrades' AND resolution=''
                  AND period_start < $3 AND period_end > $2
                  AND (archive.status='completed' OR archive.id=$4)
                  AND actual_sha256 IS NOT NULL
                ORDER BY period_start,period_end DESC,archive.id
                """,
                instrument_id,
                start,
                end,
                current_id,
            )
        return tuple(_claim(row) for row in rows)

    async def _transition(self, query: str, *args: object) -> None:
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                changed = await connection.fetchval(query, *args)
                if changed is None:
                    raise ArchiveImportStateError("archive_state_conflict")
        except ArchiveImportError:
            raise
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise ArchiveImportError("archive_persistence_error") from error


class ArchiveImportPlanningState:
    """Connect metadata-only planning to current checksums and persisted namespaces."""

    def __init__(self, pool: ConnectionPool, downloader: ChecksumFetcher) -> None:
        self._pool = pool
        self._downloader = downloader

    async def inspect(
        self, archive: ArchiveObject, *, feature_schema_version: int
    ) -> ArchivePlanningSnapshot:
        current = await self._downloader.fetch_checksum(archive)
        completed: set[DurationCode] = set()
        daily_completed: set[DurationCode] = set()
        async with self._pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT id,status,actual_sha256,row_count FROM archive_imports "
                "WHERE instrument_id=$1 AND data_type=$2 AND resolution=$3 "
                "AND period_start=$4 AND period_end=$5",
                archive.instrument_id,
                archive.data_type,
                archive.resolution,
                archive.period_start,
                archive.period_end,
            )
            completed_checksum = (
                row["actual_sha256"] if row is not None and row["status"] == "completed" else None
            )
            daily_count = await connection.fetchval(
                "SELECT count(*) FROM archive_imports WHERE instrument_id=$1 "
                "AND data_type=$2 AND resolution=$3 AND period_kind='daily' "
                "AND status='completed' AND period_start >= $4 AND period_end <= $5 "
                "AND period_end=period_start + interval '1 day'",
                archive.instrument_id,
                archive.data_type,
                archive.resolution,
                archive.period_start,
                archive.period_end,
            )
            daily_covers = daily_count == (archive.period_end - archive.period_start).days
            if archive.data_type == "klines":
                stored = await connection.fetchval(
                    "SELECT count(*) FROM market_candles WHERE instrument_id=$1 "
                    "AND interval_seconds=60 AND open_time >= $2 AND open_time < $3 "
                    "AND is_closed",
                    archive.instrument_id,
                    archive.period_start,
                    archive.period_end,
                )
                if (
                    completed_checksum == current
                    and row is not None
                    and row["row_count"] is not None
                    and stored >= row["row_count"]
                ):
                    completed.add(DurationCode.PT1M)
                if daily_covers:
                    daily_rows = await connection.fetchval(
                        "SELECT coalesce(sum(row_count),0) FROM archive_imports "
                        "WHERE instrument_id=$1 AND data_type='klines' AND resolution='1m' "
                        "AND period_kind='daily' AND status='completed' "
                        "AND period_start >= $2 AND period_end <= $3",
                        archive.instrument_id,
                        archive.period_start,
                        archive.period_end,
                    )
                    if stored >= daily_rows:
                        daily_completed.add(DurationCode.PT1M)
            else:
                for duration in DurationCode:
                    first = bucket_for(duration, archive.period_start)
                    if first.start < archive.period_start:
                        first = bucket_for(duration, first.end)
                    cursor = first.start
                    expected = 0
                    while cursor < archive.period_end:
                        bucket = bucket_for(duration, cursor)
                        if bucket.end > archive.period_end:
                            break
                        expected += 1
                        cursor = bucket.end
                    counts = await connection.fetchrow(
                        """
                        SELECT count(*) FILTER (
                            WHERE coverage->'trades'->>'source_checksum'=$6
                        ) AS same_checksum,count(*) AS verified
                        FROM market_statistics
                        WHERE instrument_id=$1 AND duration_code=$2
                          AND start_time >= $3 AND end_time <= $4 AND feature_schema_version=$5
                          AND features ? 'trades' AND coverage->'trades'->>'terminal'='true'
                          AND coverage->'trades'->>'state'='verified'
                          AND coverage->'trades'->>'source'='binance_archive'
                        """,
                        archive.instrument_id,
                        duration.value,
                        first.start,
                        archive.period_end,
                        feature_schema_version,
                        current,
                    )
                    if completed_checksum == current and counts["same_checksum"] == expected:
                        completed.add(duration)
                    if daily_covers and counts["verified"] == expected:
                        daily_completed.add(duration)
        if completed_checksum is not None and completed_checksum != current and row is not None:
            await ArchiveImportRepository(self._pool).mark_stale(row["id"], current)
        return ArchivePlanningSnapshot(
            current_checksum=current,
            completed_checksum=completed_checksum,
            completed_durations=frozenset(completed),
            daily_coverage_durations=frozenset(daily_completed),
        )


def _claim(row: asyncpg.Record) -> ArchiveClaim:
    return ArchiveClaim(
        id=row["id"],
        instrument_id=row["instrument_id"],
        market_type=MarketType(row["market_type"]),
        exchange_symbol=row["exchange_symbol"],
        data_type=row["data_type"],
        resolution=row["resolution"],
        period_kind=ArchivePeriodKind(row["period_kind"]),
        period_start=row["period_start"],
        period_end=row["period_end"],
        source_url=row["source_url"],
        content_length=row["content_length"],
        attempt_count=row["attempt_count"],
        expected_sha256=row["expected_sha256"],
        actual_sha256=row["actual_sha256"],
        row_count=row["row_count"],
        processed_through=row["processed_through"],
        completed_at=row["completed_at"],
    )


def _validate_registration(registration: ArchiveRegistration) -> None:
    if not isinstance(registration, ArchiveRegistration):
        raise ArchiveImportError("invalid_archive_registration")
    if isinstance(registration.instrument_id, bool) or registration.instrument_id <= 0:
        raise ArchiveImportError("invalid_archive_registration")
    if (registration.data_type, registration.resolution) not in {
        ("aggTrades", ""),
        ("klines", "1m"),
    }:
        raise ArchiveImportError("invalid_archive_registration")
    if not isinstance(registration.period_kind, ArchivePeriodKind):
        raise ArchiveImportError("invalid_archive_registration")
    _require_utc(registration.period_start, "invalid_archive_registration")
    _require_utc(registration.period_end, "invalid_archive_registration")
    if registration.period_start >= registration.period_end or not registration.source_url:
        raise ArchiveImportError("invalid_archive_registration")
    if registration.content_length is not None and (
        isinstance(registration.content_length, bool) or registration.content_length < 0
    ):
        raise ArchiveImportError("invalid_archive_registration")


def _validate_result(result: ArchiveCommitResult) -> None:
    if not isinstance(result, ArchiveCommitResult):
        raise ArchiveImportError("invalid_archive_commit")
    if isinstance(result.row_count, bool) or result.row_count < 0:
        raise ArchiveImportError("invalid_archive_commit")
    _require_utc(result.processed_through, "invalid_archive_commit")
    for value in (result.min_event_time, result.max_event_time):
        if value is not None:
            _require_utc(value, "invalid_archive_commit")
    if (result.min_event_time is None) != (result.max_event_time is None):
        raise ArchiveImportError("invalid_archive_commit")
    if (
        result.min_event_time is not None
        and result.max_event_time is not None
        and result.min_event_time > result.max_event_time
    ):
        raise ArchiveImportError("invalid_archive_commit")


def _require_utc(value: datetime, code: str) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise ArchiveImportError(code)


def _require_uuid(value: UUID) -> None:
    if not isinstance(value, UUID):
        raise ArchiveImportError("invalid_archive_id")


def _require_sha256(value: str) -> str:
    normalized = value.lower() if isinstance(value, str) else ""
    if _SHA256.fullmatch(normalized) is None:
        raise ArchiveImportError("invalid_archive_checksum")
    return normalized


def _sanitize_error(value: str) -> str:
    return value if isinstance(value, str) and _ERROR_CODE.fullmatch(value) else "archive_failed"
