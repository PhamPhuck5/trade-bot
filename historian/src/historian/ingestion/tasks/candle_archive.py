"""Checksum-verified raw one-minute candle archive ingestion."""

from __future__ import annotations

import asyncio
import json
from contextlib import AbstractAsyncContextManager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Protocol

import asyncpg

from historian.domain.market import Candle, FeedType
from historian.exchanges.binance.archive.catalog import ArchiveObject, checksum_url
from historian.exchanges.binance.archive.download import ArchiveDeferred, VerifiedArchive
from historian.exchanges.binance.archive.kline_parser import iter_archive_candles
from historian.exchanges.errors import ExchangeError, SourceContractError
from historian.repositories.archive_imports import (
    ArchiveClaim,
    ArchiveCommitResult,
    ArchiveImportError,
    ArchiveImportRepository,
)
from historian.repositories.candles import CandleBatchWriter
from historian.statistics.dirty import add_dirty_range


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class ArchiveDownloader(Protocol):
    async def fetch_checksum(self, archive: ArchiveObject) -> str: ...
    async def fetch(self, archive: ArchiveObject, expected_sha256: str) -> VerifiedArchive: ...
    async def discard(self, path: Path) -> None: ...


class CandleArchiveWorker:
    """Import only registered ``klines/1m`` jobs into authoritative raw candles."""

    def __init__(
        self,
        pool: ConnectionPool,
        imports: ArchiveImportRepository,
        downloader: ArchiveDownloader,
        *,
        batch_size: int = 1000,
        candle_writer: CandleBatchWriter | None = None,
        download_semaphore: asyncio.Semaphore | None = None,
    ) -> None:
        if (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or not 1 <= batch_size <= 1000
        ):
            raise ValueError("invalid_candle_archive_configuration")
        self._pool = pool
        self._imports = imports
        self._downloader = downloader
        self._batch_size = batch_size
        self._writer = candle_writer or CandleBatchWriter()
        self._downloads = download_semaphore or asyncio.Semaphore(1)

    async def run_once(self, now: datetime) -> int:
        claims = await self._imports.claim_due(now, data_type="klines", resolution="1m")
        completed = 0
        for claim in claims:
            if await self._run_claim(claim, now):
                completed += 1
        return completed

    async def _run_claim(self, claim: ArchiveClaim, now: datetime) -> bool:
        if (claim.data_type, claim.resolution) != ("klines", "1m"):
            raise SourceContractError("archive_data_type_unsupported")
        archive = _archive_from_claim(claim)
        verified: VerifiedArchive | None = None
        try:
            async with self._downloads:
                expected_sha256 = await self._downloader.fetch_checksum(archive)
                if await self._complete_unchanged_if_present(claim, expected_sha256):
                    return True
                verified = await self._downloader.fetch(archive, expected_sha256)
            await self._imports.mark_verified(
                claim.id,
                expected_sha256,
                verified.actual_sha256,
                verified.byte_count,
            )
            await self._imports.mark_processing(claim.id)
            await self._process_verified(claim, archive, verified, now)
        except asyncio.CancelledError:
            await asyncio.shield(
                self._imports.mark_retry(claim.id, now, "archive_processing_interrupted")
            )
            raise
        except (
            ArchiveDeferred,
            ArchiveImportError,
            ExchangeError,
            asyncpg.InterfaceError,
            asyncpg.PostgresError,
            OSError,
            TimeoutError,
        ) as error:
            await self._imports.mark_retry(
                claim.id,
                now + _retry_delay(claim.attempt_count),
                _error_code(error),
            )
            return False
        else:
            if verified is not None:
                await self._downloader.discard(verified.path)
            return True

    async def _complete_unchanged_if_present(
        self, claim: ArchiveClaim, expected_sha256: str
    ) -> bool:
        if (
            claim.completed_at is None
            or claim.actual_sha256 != expected_sha256
            or claim.row_count is None
        ):
            return False
        async with self._pool.acquire() as connection, connection.transaction():
            stored = await connection.fetchval(
                """
                SELECT count(*) FROM market_candles
                WHERE instrument_id=$1 AND interval_seconds=60
                  AND open_time >= $2 AND open_time < $3 AND is_closed
                """,
                claim.instrument_id,
                claim.period_start,
                claim.period_end,
            )
            if stored < claim.row_count:
                return False
            return await self._imports.restore_completed_if_unchanged(
                connection, claim.id, expected_sha256
            )

    async def _process_verified(
        self,
        claim: ArchiveClaim,
        archive: ArchiveObject,
        verified: VerifiedArchive,
        now: datetime,
    ) -> None:
        candles: list[Candle] = []
        row_count = 0
        min_event_time: datetime | None = None
        max_event_time: datetime | None = None
        for candle in iter_archive_candles(verified, archive, received_time=now):
            row_count += 1
            min_event_time = (
                candle.open_time
                if min_event_time is None
                else min(min_event_time, candle.open_time)
            )
            max_event_time = (
                candle.open_time
                if max_event_time is None
                else max(max_event_time, candle.open_time)
            )
            candles.append(candle)
            if len(candles) == self._batch_size:
                await self._commit_batch(
                    claim,
                    candles,
                    _result(
                        row_count,
                        min_event_time,
                        max_event_time,
                        candle.open_time + timedelta(minutes=1),
                    ),
                )
                candles = []
        if candles:
            await self._commit_batch(
                claim,
                candles,
                _result(
                    row_count,
                    min_event_time,
                    max_event_time,
                    candles[-1].open_time + timedelta(minutes=1),
                ),
            )
        final = _result(row_count, min_event_time, max_event_time, claim.period_end)
        async with self._pool.acquire() as connection, connection.transaction():
            await self._imports.mark_completed(connection, claim.id, final)

    async def _commit_batch(
        self,
        claim: ArchiveClaim,
        candles: list[Candle],
        result: ArchiveCommitResult,
    ) -> None:
        dirty_start = min(item.open_time for item in candles)
        dirty_end = max(item.open_time for item in candles) + timedelta(minutes=1)
        async with self._pool.acquire() as connection, connection.transaction():
            await self._writer.write(connection, candles)
            await _merge_archive_dirty_range(
                connection,
                claim.instrument_id,
                dirty_start,
                dirty_end,
            )
            await self._imports.mark_progress(connection, claim.id, result)


async def _merge_archive_dirty_range(
    connection: asyncpg.Connection,
    instrument_id: int,
    start: datetime,
    end: datetime,
) -> None:
    stream_key = f"archive:{instrument_id}:candle"
    await connection.execute("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", stream_key)
    row = await connection.fetchrow(
        "SELECT last_event_time,checkpoint::text AS checkpoint FROM collector_checkpoints "
        "WHERE stream_key=$1 FOR UPDATE",
        stream_key,
    )
    payload = {} if row is None else json.loads(row["checkpoint"])
    payload = add_dirty_range(payload, start, end)
    generation = payload.get("statistics_dirty_generation", 0)
    if type(generation) is not int:
        raise ValueError("checkpoint_statistics_dirty_invalid")
    payload["statistics_dirty_generation"] = generation + 1
    position = end - timedelta(minutes=1)
    if row is not None and row["last_event_time"] is not None:
        position = max(position, row["last_event_time"])
    await connection.execute(
        """
        INSERT INTO collector_checkpoints(
            stream_key,instrument_id,feed_type,last_event_time,last_native_sequence,checkpoint
        ) VALUES($1,$2,$3,$4,NULL,$5::jsonb)
        ON CONFLICT (stream_key) DO UPDATE SET
            last_event_time=EXCLUDED.last_event_time,
            checkpoint=EXCLUDED.checkpoint,
            updated_at=clock_timestamp()
        """,
        stream_key,
        instrument_id,
        FeedType.CANDLE.value,
        position,
        json.dumps(payload, separators=(",", ":"), sort_keys=True),
    )


def _archive_from_claim(claim: ArchiveClaim) -> ArchiveObject:
    return ArchiveObject(
        instrument_id=claim.instrument_id,
        market_type=claim.market_type,
        exchange_symbol=claim.exchange_symbol,
        period_kind=claim.period_kind,
        period_start=claim.period_start,
        period_end=claim.period_end,
        source_url=claim.source_url,
        checksum_url=checksum_url(claim.source_url),
        content_length=claim.content_length,
        data_type=claim.data_type,
        resolution=claim.resolution,
    )


def _result(
    row_count: int,
    min_event_time: datetime | None,
    max_event_time: datetime | None,
    processed_through: datetime,
) -> ArchiveCommitResult:
    return ArchiveCommitResult(
        row_count,
        min_event_time,
        max_event_time,
        None,
        None,
        processed_through,
    )


def _retry_delay(attempt_count: int) -> timedelta:
    return timedelta(seconds=min(3600, 2 ** min(attempt_count, 12)))


def _error_code(error: BaseException) -> str:
    if isinstance(error, ArchiveDeferred):
        return "archive_deferred"
    if isinstance(error, ExchangeError):
        code = str(error)
        return code if code else "archive_exchange_error"
    if isinstance(error, TimeoutError):
        return "archive_timeout"
    if isinstance(error, OSError):
        return "archive_io_error"
    return "archive_failed"
