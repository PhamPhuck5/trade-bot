"""Atomic canonical-record and collector-checkpoint persistence."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

import asyncpg

from historian.domain.market import FeedType, MarketRecord
from historian.statistics.dirty import DIRTY_KEY, read_dirty_ranges


class CheckpointError(RuntimeError):
    """A stable checkpoint error which never exposes SQL or record content."""


class CheckpointRegressionError(CheckpointError):
    """A commit attempted to move an established stream position backwards."""


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


@dataclass(frozen=True, slots=True)
class CheckpointToken:
    last_event_time: datetime
    last_native_sequence: int | None
    checkpoint: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class CheckpointRow:
    stream_key: str
    token: CheckpointToken


@dataclass(frozen=True, slots=True)
class CanonicalBatch:
    stream_key: str
    instrument_id: int
    feed_type: FeedType
    records: Sequence[MarketRecord]
    checkpoint: CheckpointToken
    dirty_start: datetime | None = None
    dirty_end: datetime | None = None


class BatchWriter(Protocol):
    async def write(
        self, connection: asyncpg.Connection, records: Sequence[MarketRecord]
    ) -> int: ...


@dataclass(frozen=True, slots=True)
class _StoredCheckpoint:
    instrument_id: int | None
    feed_type: str
    last_event_time: datetime | None
    last_native_sequence: int | None
    checkpoint: Mapping[str, object]


class CheckpointRepository:
    """Lock checkpoints and replace only payloads at an unchanged position."""

    async def load_for_update(
        self, connection: asyncpg.Connection, stream_key: str
    ) -> CheckpointRow:
        _require_stream_key(stream_key)
        try:
            row = await connection.fetchrow(
                """
                SELECT last_event_time,last_native_sequence,checkpoint::text AS checkpoint
                FROM collector_checkpoints
                WHERE stream_key=$1
                FOR UPDATE
                """,
                stream_key,
            )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise CheckpointError("checkpoint_persistence_error") from error
        if row is None:
            raise CheckpointError("checkpoint_not_found")
        checkpoint = _decode_checkpoint(row["checkpoint"])
        _validate_dirty_payload(checkpoint)
        return CheckpointRow(
            stream_key=stream_key,
            token=CheckpointToken(
                last_event_time=row["last_event_time"],
                last_native_sequence=row["last_native_sequence"],
                checkpoint=checkpoint,
            ),
        )

    async def replace_payload_if_position_unchanged(
        self,
        connection: asyncpg.Connection,
        stream_key: str,
        expected: CheckpointToken,
        checkpoint: Mapping[str, object],
    ) -> bool:
        _require_stream_key(stream_key)
        if not isinstance(expected, CheckpointToken):
            raise CheckpointError("invalid_checkpoint_token")
        if expected.last_event_time is not None:
            _require_utc(expected.last_event_time)
        sequence = expected.last_native_sequence
        if sequence is not None and (isinstance(sequence, bool) or not isinstance(sequence, int)):
            raise CheckpointError("invalid_checkpoint_token")
        checkpoint_json = _encode_checkpoint(checkpoint)
        try:
            replaced = await connection.fetchval(
                """
                UPDATE collector_checkpoints
                SET checkpoint=$4::jsonb
                WHERE stream_key=$1
                  AND last_event_time IS NOT DISTINCT FROM $2
                  AND last_native_sequence IS NOT DISTINCT FROM $3
                RETURNING true
                """,
                stream_key,
                expected.last_event_time,
                expected.last_native_sequence,
                checkpoint_json,
            )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise CheckpointError("checkpoint_persistence_error") from error
        return replaced is True


class IngestionUnitOfWork:
    """Commit one bounded record batch and its position in one DB transaction."""

    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    async def commit(self, batch: CanonicalBatch, writer: BatchWriter) -> int:
        _validate_batch(batch)
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                await connection.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    batch.stream_key,
                )
                current = await self._load_for_update(connection, batch.stream_key)
                _ensure_stream_identity(current, batch)
                ensure_monotonic(current, batch.checkpoint)
                inserted = await writer.write(connection, batch.records)
                checkpoint = dict({} if current is None else current.checkpoint)
                # Dirty ranges are repository-owned state. A caller's token can be stale even
                # when its position is unchanged, so it must not overwrite a locked append/clear.
                checkpoint.update(
                    {
                        key: value
                        for key, value in batch.checkpoint.checkpoint.items()
                        if key != DIRTY_KEY
                    }
                )
                if (
                    (not batch.records or inserted > 0)
                    and batch.dirty_start is not None
                    and batch.dirty_end is not None
                ):
                    from historian.statistics.dirty import add_dirty_range

                    checkpoint = add_dirty_range(checkpoint, batch.dirty_start, batch.dirty_end)
                    generation = checkpoint.get("statistics_dirty_generation", 0)
                    if type(generation) is not int:
                        raise CheckpointError("checkpoint_statistics_dirty_invalid")
                    checkpoint["statistics_dirty_generation"] = generation + 1
                effective = CanonicalBatch(
                    batch.stream_key,
                    batch.instrument_id,
                    batch.feed_type,
                    batch.records,
                    CheckpointToken(
                        batch.checkpoint.last_event_time,
                        batch.checkpoint.last_native_sequence,
                        checkpoint,
                    ),
                )
                await self._upsert_checkpoint(connection, effective, _validate_batch(effective))
                return inserted
        except CheckpointError:
            raise
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            raise CheckpointError("checkpoint_persistence_error") from error

    @staticmethod
    async def _load_for_update(
        connection: asyncpg.Connection, stream_key: str
    ) -> _StoredCheckpoint | None:
        row = await connection.fetchrow(
            """
            SELECT instrument_id,feed_type,last_event_time,last_native_sequence,
                   checkpoint::text AS checkpoint
            FROM collector_checkpoints
            WHERE stream_key=$1
            FOR UPDATE
            """,
            stream_key,
        )
        if row is None:
            return None
        return _StoredCheckpoint(
            instrument_id=row["instrument_id"],
            feed_type=row["feed_type"],
            last_event_time=row["last_event_time"],
            last_native_sequence=row["last_native_sequence"],
            checkpoint=_decode_checkpoint(row["checkpoint"]),
        )

    @staticmethod
    async def _upsert_checkpoint(
        connection: asyncpg.Connection,
        batch: CanonicalBatch,
        checkpoint_json: str,
    ) -> None:
        await connection.execute(
            """
            INSERT INTO collector_checkpoints(
                stream_key,instrument_id,feed_type,last_event_time,
                last_native_sequence,checkpoint
            ) VALUES($1,$2,$3,$4,$5,$6::jsonb)
            ON CONFLICT (stream_key) DO UPDATE SET
                instrument_id=EXCLUDED.instrument_id,
                feed_type=EXCLUDED.feed_type,
                last_event_time=EXCLUDED.last_event_time,
                last_native_sequence=EXCLUDED.last_native_sequence,
                checkpoint=EXCLUDED.checkpoint,
                updated_at=clock_timestamp()
            """,
            batch.stream_key,
            batch.instrument_id,
            batch.feed_type.value,
            batch.checkpoint.last_event_time,
            batch.checkpoint.last_native_sequence,
            checkpoint_json,
        )


def ensure_monotonic(current: _StoredCheckpoint | None, candidate: CheckpointToken) -> None:
    if current is None:
        return
    if current.last_event_time is not None and candidate.last_event_time < current.last_event_time:
        raise CheckpointRegressionError("checkpoint_regression")
    if current.last_native_sequence is not None and (
        candidate.last_native_sequence is None
        or candidate.last_native_sequence < current.last_native_sequence
    ):
        raise CheckpointRegressionError("checkpoint_regression")


def _ensure_stream_identity(current: _StoredCheckpoint | None, batch: CanonicalBatch) -> None:
    if current is not None and (
        current.instrument_id != batch.instrument_id or current.feed_type != batch.feed_type.value
    ):
        raise CheckpointError("checkpoint_stream_conflict")


def _validate_batch(batch: CanonicalBatch) -> str:
    if not isinstance(batch.stream_key, str) or not batch.stream_key.strip():
        raise CheckpointError("invalid_checkpoint_batch")
    if isinstance(batch.instrument_id, bool) or batch.instrument_id <= 0:
        raise CheckpointError("invalid_checkpoint_batch")
    if not isinstance(batch.feed_type, FeedType):
        raise CheckpointError("invalid_checkpoint_batch")
    if (batch.dirty_start is None) != (batch.dirty_end is None):
        raise CheckpointError("invalid_checkpoint_batch")
    if batch.dirty_start is not None and batch.dirty_end is not None:
        _require_utc(batch.dirty_start)
        _require_utc(batch.dirty_end)
        if batch.dirty_start >= batch.dirty_end:
            raise CheckpointError("invalid_checkpoint_batch")
    _require_utc(batch.checkpoint.last_event_time)
    sequence = batch.checkpoint.last_native_sequence
    if sequence is not None and (isinstance(sequence, bool) or not isinstance(sequence, int)):
        raise CheckpointError("invalid_checkpoint_batch")
    try:
        encoded = json.dumps(
            batch.checkpoint.checkpoint,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (TypeError, ValueError) as error:
        raise CheckpointError("invalid_checkpoint_payload") from error
    return encoded


def _require_stream_key(value: object) -> None:
    if not isinstance(value, str) or not value.strip():
        raise CheckpointError("invalid_checkpoint_stream_key")


def _decode_checkpoint(value: object) -> dict[str, object]:
    try:
        decoded = json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError) as error:
        raise CheckpointError("invalid_checkpoint_payload") from error
    if not isinstance(decoded, dict) or not all(isinstance(key, str) for key in decoded):
        raise CheckpointError("invalid_checkpoint_payload")
    return decoded


def _validate_dirty_payload(checkpoint: Mapping[str, object]) -> None:
    try:
        read_dirty_ranges(checkpoint)
    except ValueError as error:
        raise CheckpointError("checkpoint_statistics_dirty_invalid") from error


def _encode_checkpoint(checkpoint: Mapping[str, object]) -> str:
    if not isinstance(checkpoint, Mapping) or not all(isinstance(key, str) for key in checkpoint):
        raise CheckpointError("invalid_checkpoint_payload")
    _validate_dirty_payload(checkpoint)
    try:
        return json.dumps(
            checkpoint,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (TypeError, ValueError) as error:
        raise CheckpointError("invalid_checkpoint_payload") from error


def _require_utc(value: datetime) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise CheckpointError("invalid_checkpoint_time")
