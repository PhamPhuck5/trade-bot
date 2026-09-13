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
class CanonicalBatch:
    stream_key: str
    instrument_id: int
    feed_type: FeedType
    records: Sequence[MarketRecord]
    checkpoint: CheckpointToken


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


class IngestionUnitOfWork:
    """Commit one bounded record batch and its position in one DB transaction."""

    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    async def commit(self, batch: CanonicalBatch, writer: BatchWriter) -> int:
        checkpoint_json = _validate_batch(batch)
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
                await self._upsert_checkpoint(connection, batch, checkpoint_json)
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
            SELECT instrument_id,feed_type,last_event_time,last_native_sequence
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


def _require_utc(value: datetime) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise CheckpointError("invalid_checkpoint_time")
