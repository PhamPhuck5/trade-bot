"""Durable ingestion-gap recording, claiming, and state transitions."""

from __future__ import annotations

import json
import re
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol, cast
from uuid import UUID

import asyncpg

_ERROR_CODE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


class GapRepositoryError(RuntimeError):
    """A stable gap error which never exposes SQL or source content."""


class GapStateError(GapRepositoryError):
    """A requested state transition was not legal for the current row."""


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


@dataclass(frozen=True, slots=True)
class GapSpec:
    stream_key: str
    instrument_id: int | None
    feed_type: str
    gap_start: datetime
    gap_end: datetime
    first_sequence: int | None
    last_sequence: int | None


@dataclass(frozen=True, slots=True)
class GapClaim:
    id: UUID
    stream_key: str
    instrument_id: int | None
    feed_type: str
    gap_start: datetime
    gap_end: datetime
    first_sequence: int | None
    last_sequence: int | None
    attempt_count: int


@dataclass(frozen=True, slots=True)
class _MergeRow:
    id: UUID
    instrument_id: int | None
    feed_type: str
    gap_start: datetime
    gap_end: datetime
    first_sequence: int | None
    last_sequence: int | None


class GapRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    async def record(self, gap: GapSpec, reason: str) -> UUID:
        _validate_gap(gap)
        reason = require_error_code(reason, fallback="invalid_gap_reason")
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                await _lock_stream_reason(connection, gap.stream_key, reason)
                repairing = await connection.fetchrow(
                    """
                    SELECT id,instrument_id,feed_type,gap_start,gap_end,
                           first_sequence,last_sequence
                    FROM ingestion_gaps
                    WHERE stream_key=$1 AND reason=$2 AND status='repairing'
                      AND gap_start=$3 AND gap_end=$4
                      AND first_sequence IS NOT DISTINCT FROM $5
                      AND last_sequence IS NOT DISTINCT FROM $6
                    """,
                    gap.stream_key,
                    reason,
                    gap.gap_start,
                    gap.gap_end,
                    gap.first_sequence,
                    gap.last_sequence,
                )
                if repairing is not None:
                    active = _merge_row(repairing)
                    _ensure_compatible((active,), gap)
                    return active.id
                return await _record_available(connection, gap, reason)
        except GapRepositoryError:
            raise
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise GapRepositoryError("gap_persistence_error") from error

    async def claim_due(self, now: datetime, limit: int) -> tuple[GapClaim, ...]:
        _require_utc(now, "invalid_gap_claim_time")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise GapRepositoryError("invalid_gap_claim_limit")
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                rows = await connection.fetch(
                    """
                    WITH due AS (
                        SELECT id
                        FROM ingestion_gaps
                        WHERE status IN ('detected','queued','failed')
                          AND (next_attempt_at IS NULL OR next_attempt_at <= $1)
                        ORDER BY gap_start,created_at,id
                        FOR UPDATE SKIP LOCKED
                        LIMIT $2
                    )
                    UPDATE ingestion_gaps AS gap
                    SET status='repairing',attempt_count=gap.attempt_count+1,
                        updated_at=$1
                    FROM due
                    WHERE gap.id=due.id
                    RETURNING gap.id,gap.stream_key,gap.instrument_id,gap.feed_type,
                              gap.gap_start,gap.gap_end,gap.first_sequence,
                              gap.last_sequence,gap.attempt_count
                    """,
                    now,
                    limit,
                )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise GapRepositoryError("gap_persistence_error") from error
        return tuple(_claim(row) for row in rows)

    async def mark_resolved(self, gap_id: UUID, attempt_count: int, resolved_at: datetime) -> None:
        _require_uuid(gap_id)
        _require_attempt_count(attempt_count)
        _require_utc(resolved_at, "invalid_gap_resolution_time")
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                changed = await connection.fetchval(
                    """
                    UPDATE ingestion_gaps
                    SET status='resolved',next_attempt_at=NULL,last_error=NULL,
                        resolved_at=$2,updated_at=$2
                    WHERE id=$1 AND status='repairing' AND attempt_count=$3
                    RETURNING 1
                    """,
                    gap_id,
                    resolved_at,
                    attempt_count,
                )
                if changed is None:
                    raise GapStateError("gap_state_conflict")
        except GapRepositoryError:
            raise
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise GapRepositoryError("gap_persistence_error") from error

    async def mark_retry(
        self,
        gap_id: UUID,
        attempt_count: int,
        next_attempt_at: datetime,
        error_code: str,
    ) -> None:
        _require_uuid(gap_id)
        _require_attempt_count(attempt_count)
        _require_utc(next_attempt_at, "invalid_gap_retry_time")
        error_code = require_error_code(error_code, fallback="repair_failed")
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                identity = await connection.fetchrow(
                    "SELECT stream_key,reason FROM ingestion_gaps WHERE id=$1",
                    gap_id,
                )
                if identity is None:
                    raise GapStateError("gap_state_conflict")
                await _lock_stream_reason(connection, identity["stream_key"], identity["reason"])
                changed = await connection.fetchrow(
                    """
                    UPDATE ingestion_gaps
                    SET status='failed',next_attempt_at=$2,last_error=$3,
                        resolved_at=NULL,updated_at=clock_timestamp()
                    WHERE id=$1 AND status='repairing' AND attempt_count=$4
                    RETURNING id,stream_key,instrument_id,feed_type,gap_start,gap_end,
                              first_sequence,last_sequence,reason
                    """,
                    gap_id,
                    next_attempt_at,
                    error_code,
                    attempt_count,
                )
                if changed is None:
                    raise GapStateError("gap_state_conflict")
                await _merge_failed_claim(connection, changed)
        except GapRepositoryError:
            raise
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise GapRepositoryError("gap_persistence_error") from error

    async def recover_stale(self, stale_before: datetime) -> int:
        _require_utc(stale_before, "invalid_gap_recovery_time")
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                result = await connection.execute(
                    """
                    UPDATE ingestion_gaps
                    SET status='queued',next_attempt_at=NULL,
                        last_error='repair_claim_stale',resolved_at=NULL,
                        updated_at=clock_timestamp()
                    WHERE status='repairing' AND updated_at < $1
                    """,
                    stale_before,
                )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise GapRepositoryError("gap_persistence_error") from error
        return int(result.rsplit(" ", 1)[-1])


async def _lock_stream_reason(connection: asyncpg.Connection, stream_key: str, reason: str) -> None:
    lock_key = json.dumps([stream_key, reason], separators=(",", ":"))
    await connection.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        lock_key,
    )


async def _record_available(connection: asyncpg.Connection, gap: GapSpec, reason: str) -> UUID:
    rows = await connection.fetch(
        """
        SELECT id,instrument_id,feed_type,gap_start,gap_end,
               first_sequence,last_sequence
        FROM ingestion_gaps
        WHERE stream_key=$1 AND reason=$2
          AND status IN ('detected','queued','failed')
          AND gap_start <= $4 AND gap_end >= $3
        ORDER BY created_at,id
        FOR UPDATE
        """,
        gap.stream_key,
        reason,
        gap.gap_start,
        gap.gap_end,
    )
    merge_rows = tuple(_merge_row(row) for row in rows)
    _ensure_compatible(merge_rows, gap)
    if not merge_rows:
        return cast(
            UUID,
            await connection.fetchval(
                """
                INSERT INTO ingestion_gaps(
                    stream_key,instrument_id,feed_type,gap_start,gap_end,
                    first_sequence,last_sequence,status,reason
                ) VALUES($1,$2,$3,$4,$5,$6,$7,'detected',$8)
                RETURNING id
                """,
                gap.stream_key,
                gap.instrument_id,
                gap.feed_type,
                gap.gap_start,
                gap.gap_end,
                gap.first_sequence,
                gap.last_sequence,
                reason,
            ),
        )

    survivor = merge_rows[0]
    exact_replay = len(merge_rows) == 1 and (
        survivor.gap_start,
        survivor.gap_end,
        survivor.first_sequence,
        survivor.last_sequence,
    ) == (gap.gap_start, gap.gap_end, gap.first_sequence, gap.last_sequence)
    if exact_replay:
        return survivor.id
    merged_start, merged_end, merged_first, merged_last = _merged_bounds(gap, merge_rows)
    await connection.execute(
        "DELETE FROM ingestion_gaps WHERE id = ANY($1::uuid[])",
        [row.id for row in merge_rows[1:]],
    )
    await connection.execute(
        """
        UPDATE ingestion_gaps
        SET gap_start=$2,gap_end=$3,first_sequence=$4,last_sequence=$5,
            status='queued',next_attempt_at=NULL,last_error=NULL,
            updated_at=clock_timestamp()
        WHERE id=$1
        """,
        survivor.id,
        merged_start,
        merged_end,
        merged_first,
        merged_last,
    )
    return survivor.id


async def _merge_failed_claim(connection: asyncpg.Connection, claim: asyncpg.Record) -> None:
    gap = GapSpec(
        stream_key=claim["stream_key"],
        instrument_id=claim["instrument_id"],
        feed_type=claim["feed_type"],
        gap_start=claim["gap_start"],
        gap_end=claim["gap_end"],
        first_sequence=claim["first_sequence"],
        last_sequence=claim["last_sequence"],
    )
    rows = await connection.fetch(
        """
        SELECT id,instrument_id,feed_type,gap_start,gap_end,
               first_sequence,last_sequence
        FROM ingestion_gaps
        WHERE stream_key=$1 AND reason=$2
          AND status IN ('detected','queued','failed')
          AND gap_start <= $4 AND gap_end >= $3
        ORDER BY created_at,id
        FOR UPDATE
        """,
        gap.stream_key,
        claim["reason"],
        gap.gap_start,
        gap.gap_end,
    )
    merge_rows = tuple(_merge_row(row) for row in rows)
    _ensure_compatible(merge_rows, gap)
    if len(merge_rows) <= 1:
        return
    merged_start, merged_end, merged_first, merged_last = _merged_bounds(gap, merge_rows)
    await connection.execute(
        "DELETE FROM ingestion_gaps WHERE id = ANY($1::uuid[])",
        [row.id for row in merge_rows if row.id != claim["id"]],
    )
    await connection.execute(
        """
        UPDATE ingestion_gaps
        SET gap_start=$2,gap_end=$3,first_sequence=$4,last_sequence=$5,
            updated_at=clock_timestamp()
        WHERE id=$1
        """,
        claim["id"],
        merged_start,
        merged_end,
        merged_first,
        merged_last,
    )


def _merged_bounds(
    gap: GapSpec, rows: tuple[_MergeRow, ...]
) -> tuple[datetime, datetime, int | None, int | None]:
    return (
        min(gap.gap_start, *(row.gap_start for row in rows)),
        max(gap.gap_end, *(row.gap_end for row in rows)),
        _optional_min(gap.first_sequence, *(row.first_sequence for row in rows)),
        _optional_max(gap.last_sequence, *(row.last_sequence for row in rows)),
    )


def require_error_code(value: str, *, fallback: str) -> str:
    if isinstance(value, str) and _ERROR_CODE.fullmatch(value):
        return value
    return fallback


def _validate_gap(gap: GapSpec) -> None:
    if not isinstance(gap.stream_key, str) or not gap.stream_key.strip():
        raise GapRepositoryError("invalid_gap")
    if not isinstance(gap.feed_type, str) or not gap.feed_type.strip():
        raise GapRepositoryError("invalid_gap")
    if gap.instrument_id is not None and (
        isinstance(gap.instrument_id, bool)
        or not isinstance(gap.instrument_id, int)
        or gap.instrument_id <= 0
    ):
        raise GapRepositoryError("invalid_gap")
    _require_utc(gap.gap_start, "invalid_gap")
    _require_utc(gap.gap_end, "invalid_gap")
    if gap.gap_start >= gap.gap_end:
        raise GapRepositoryError("invalid_gap")
    for value in (gap.first_sequence, gap.last_sequence):
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            raise GapRepositoryError("invalid_gap")
    if (
        gap.first_sequence is not None
        and gap.last_sequence is not None
        and gap.first_sequence > gap.last_sequence
    ):
        raise GapRepositoryError("invalid_gap")


def _ensure_compatible(rows: tuple[_MergeRow, ...], gap: GapSpec) -> None:
    if any(
        row.instrument_id != gap.instrument_id or row.feed_type != gap.feed_type for row in rows
    ):
        raise GapRepositoryError("gap_stream_conflict")


def _merge_row(row: asyncpg.Record) -> _MergeRow:
    return _MergeRow(
        id=row["id"],
        instrument_id=row["instrument_id"],
        feed_type=row["feed_type"],
        gap_start=row["gap_start"],
        gap_end=row["gap_end"],
        first_sequence=row["first_sequence"],
        last_sequence=row["last_sequence"],
    )


def _claim(row: asyncpg.Record) -> GapClaim:
    return GapClaim(
        id=row["id"],
        stream_key=row["stream_key"],
        instrument_id=row["instrument_id"],
        feed_type=row["feed_type"],
        gap_start=row["gap_start"],
        gap_end=row["gap_end"],
        first_sequence=row["first_sequence"],
        last_sequence=row["last_sequence"],
        attempt_count=row["attempt_count"],
    )


def _optional_min(*values: int | None) -> int | None:
    present = tuple(value for value in values if value is not None)
    return min(present) if present else None


def _optional_max(*values: int | None) -> int | None:
    present = tuple(value for value in values if value is not None)
    return max(present) if present else None


def _require_utc(value: datetime, code: str) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise GapRepositoryError(code)


def _require_uuid(value: UUID) -> None:
    if not isinstance(value, UUID):
        raise GapRepositoryError("invalid_gap_id")


def _require_attempt_count(value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise GapRepositoryError("invalid_gap_attempt_count")
