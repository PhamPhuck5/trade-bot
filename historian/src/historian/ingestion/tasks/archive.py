"""Checksum-verified cold archive processing into retained statistics."""

from __future__ import annotations

import asyncio
import hashlib
import logging
from collections.abc import Callable, Iterator
from contextlib import AbstractAsyncContextManager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Protocol
from uuid import UUID

import asyncpg

from historian.domain.statistics import (
    Bucket,
    DurationCode,
    TradeCoverage,
    TradeNamespaceWrite,
    bucket_for,
)
from historian.exchanges.binance.archive.catalog import ArchiveObject, checksum_url
from historian.exchanges.binance.archive.download import ArchiveDeferred, VerifiedArchive
from historian.exchanges.binance.archive.parser import iter_archive_agg_trades
from historian.exchanges.errors import ExchangeError, SourceContractError
from historian.ingestion.tasks.retention import StatisticsReconciler
from historian.repositories.archive_imports import (
    ArchiveClaim,
    ArchiveCommitResult,
    ArchiveImportRepository,
)
from historian.repositories.statistics import StatisticsRepository
from historian.statistics.retention import StatisticsRetentionPolicy
from historian.statistics.trades import (
    _OrderedTradeAccumulator,
    _ReducedBucket,
    _StreamingBucketReducer,
)

logger = logging.getLogger(__name__)


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class ArchiveDownloader(Protocol):
    async def fetch_checksum(self, archive: ArchiveObject) -> str: ...
    async def fetch(self, archive: ArchiveObject, expected_sha256: str) -> VerifiedArchive: ...
    async def discard(self, path: Path) -> None: ...


class ArchiveWorker:
    def __init__(
        self,
        pool: ConnectionPool,
        imports: ArchiveImportRepository,
        statistics: StatisticsRepository,
        downloader: ArchiveDownloader,
        *,
        retention: StatisticsRetentionPolicy,
        feature_schema_version: int,
        required_namespaces: frozenset[str],
        batch_size: int = 500,
        minute_only: bool = False,
        instrument_ids: tuple[int, ...] | None = None,
        observe_reducer_buckets: Callable[[int], None] | None = None,
    ) -> None:
        retention.validate()
        if feature_schema_version <= 0:
            raise ValueError("invalid_feature_schema_version")
        if not required_namespaces or batch_size <= 0 or batch_size > 500:
            raise ValueError("invalid_archive_worker_configuration")
        self._pool = pool
        self._imports = imports
        self._statistics = statistics
        self._downloader = downloader
        self._retention = retention
        self._feature_schema_version = feature_schema_version
        self._required_namespaces = required_namespaces
        self._batch_size = batch_size
        self._minute_only = minute_only
        self._instrument_ids = instrument_ids
        self._observe_reducer_buckets = observe_reducer_buckets
        self.peak_reducer_bucket_count = 0
        self._reconciler = StatisticsReconciler(
            pool,
            statistics,
            retention=retention,
            required_namespaces=required_namespaces,
            archive=self,
        )

    async def run_once(self, now: datetime) -> int:
        claims = await self._imports.claim_due(
            now, data_type="aggTrades", resolution="", instrument_ids=self._instrument_ids
        )
        completed = 0
        for claim in claims:
            if await self._run_claim(claim, now):
                completed += 1
        return completed

    async def _run_claim(self, claim: ArchiveClaim, now: datetime) -> bool:
        logger.info(
            "archive claimed",
            extra={
                "event": "archive_claim",
                "archive_import_id": str(claim.id),
                "attempt": claim.attempt_count,
            },
        )
        archive = _archive_from_claim(claim)
        verified: VerifiedArchive | None = None
        try:
            expected_sha256 = await self._downloader.fetch_checksum(archive)
            if (
                claim.actual_sha256 is not None
                and claim.actual_sha256 != expected_sha256
                and claim.expected_sha256 != expected_sha256
            ):
                await self._imports.mark_stale(claim.id, expected_sha256)
                return False
            if await self._complete_unchanged_if_present(claim, expected_sha256):
                if not self._minute_only:
                    await self._reconciler.recompute_range(
                        claim.instrument_id,
                        claim.period_start,
                        claim.period_end,
                        self._feature_schema_version,
                        now=now,
                    )
                logger.info(
                    "archive replay skipped",
                    extra={
                        "event": "archive_replay_skipped",
                        "archive_import_id": str(claim.id),
                    },
                )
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
            if not self._minute_only:
                await self._reconciler.recompute_range(
                    claim.instrument_id,
                    claim.period_start,
                    claim.period_end,
                    self._feature_schema_version,
                    now=now,
                )
        except asyncio.CancelledError:
            await asyncio.shield(
                self._imports.mark_retry(claim.id, now, "archive_processing_interrupted")
            )
            if verified is not None:
                await asyncio.shield(self._downloader.discard(verified.path))
            raise
        except (ArchiveDeferred, ExchangeError, OSError, TimeoutError) as error:
            await self._imports.mark_retry(
                claim.id,
                now + _retry_delay(claim.attempt_count),
                _error_code(error),
            )
            if verified is not None:
                await self._downloader.discard(verified.path)
            return False
        else:
            logger.info(
                "archive committed",
                extra={
                    "event": "archive_commit",
                    "archive_import_id": str(claim.id),
                    "checkpoint_time": claim.period_end,
                },
            )
            await self._downloader.discard(verified.path)
            return True

    async def _complete_unchanged_if_present(
        self,
        claim: ArchiveClaim,
        expected_sha256: str,
    ) -> bool:
        if (
            claim.completed_at is None
            or claim.actual_sha256 != expected_sha256
            or claim.row_count is None
        ):
            return False
        expected = int((claim.period_end - claim.period_start).total_seconds() // 60)
        async with self._pool.acquire() as connection, connection.transaction():
            count = await connection.fetchval(
                "SELECT count(*) FROM market_statistics WHERE instrument_id=$1 "
                "AND duration_code='PT1M' AND start_time >= $2 AND end_time <= $3 "
                "AND feature_schema_version=$4 AND features ? 'trades' "
                "AND coverage->'trades'->>'terminal'='true' "
                "AND coverage->'trades'->>'complete'='true' "
                "AND coverage->'trades'->>'state'='verified' "
                "AND coverage->'trades'->>'source'='binance_archive' "
                "AND coverage->'trades'->>'source_checksum'=$5",
                claim.instrument_id,
                claim.period_start,
                claim.period_end,
                self._feature_schema_version,
                expected_sha256,
            )
            if count != expected:
                return False
            return await self._imports.restore_completed_if_unchanged(
                connection,
                claim.id,
                expected_sha256,
            )

    async def _process_verified(
        self,
        claim: ArchiveClaim,
        archive: ArchiveObject,
        verified: VerifiedArchive,
        now: datetime,
    ) -> None:
        durations = tuple(
            duration
            for duration in ((DurationCode.PT1M,) if self._minute_only else DurationCode)
            if _desired_at_source_end(self._retention, duration, archive.period_end, now)
        )
        reducers = {
            duration: _StreamingBucketReducer(
                duration,
                archive.period_start,
                archive.period_end,
            )
            for duration in durations
        }
        self.peak_reducer_bucket_count = max(self.peak_reducer_bucket_count, len(reducers))
        if self._observe_reducer_buckets is not None:
            self._observe_reducer_buckets(len(reducers))
        latest_committed = {duration: archive.period_start for duration in durations}
        writes: list[TradeNamespaceWrite] = []
        row_count = 0
        min_event_time: datetime | None = None
        max_event_time: datetime | None = None
        first_sequence: int | None = None
        last_sequence: int | None = None

        async def accept(items: Iterator[_ReducedBucket]) -> None:
            nonlocal writes
            for item in items:
                days = self._retention.days[item.bucket.duration]
                if days is not None and item.bucket.end <= now - timedelta(days=days):
                    continue
                writes.append(_write(claim, verified, item, self._feature_schema_version))
                latest_committed[item.bucket.duration] = item.bucket.end
                if len(writes) == self._batch_size:
                    await self._commit_progress(
                        claim,
                        writes,
                        _result(
                            row_count,
                            min_event_time,
                            max_event_time,
                            first_sequence,
                            last_sequence,
                            min(latest_committed.values(), default=archive.period_start),
                        ),
                    )
                    writes = []

        for trade in iter_archive_agg_trades(verified, archive, received_time=now):
            row_count += 1
            if row_count % 1000 == 0:
                await asyncio.sleep(0)
            min_event_time = (
                trade.event_time
                if min_event_time is None
                else min(min_event_time, trade.event_time)
            )
            max_event_time = (
                trade.event_time
                if max_event_time is None
                else max(max_event_time, trade.event_time)
            )
            first_sequence = (
                trade.native_aggregate_id
                if first_sequence is None
                else min(first_sequence, trade.native_aggregate_id)
            )
            last_sequence = (
                trade.native_aggregate_id
                if last_sequence is None
                else max(last_sequence, trade.native_aggregate_id)
            )
            for reducer in reducers.values():
                await accept(reducer.add(trade))

        for reducer in reducers.values():
            await accept(reducer.finish())

        final = _result(
            row_count,
            min_event_time,
            max_event_time,
            first_sequence,
            last_sequence,
            archive.period_end,
        )
        parent_writes, auxiliary_files = await self._cross_source_parents(claim, verified, now)
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                await self._statistics.replace_trades_namespaces(
                    connection,
                    (*writes, *parent_writes),
                    required_namespaces=self._required_namespaces,
                )
                await self._imports.mark_completed(connection, claim.id, final)
        finally:
            for path in auxiliary_files:
                await self._downloader.discard(path)

    async def _cross_source_parents(
        self, claim: ArchiveClaim, verified: VerifiedArchive, now: datetime
    ) -> tuple[list[TradeNamespaceWrite], list[Path]]:
        if self._minute_only:
            return [], []
        writes: list[TradeNamespaceWrite] = []
        paths: list[Path] = []
        try:
            for duration in (DurationCode.P1W, DurationCode.P1M, DurationCode.P1Y):
                parent = bucket_for(duration, claim.period_start)
                while parent.start < claim.period_end:
                    days = self._retention.days[duration]
                    if (
                        parent.end <= now
                        and (days is None or parent.end > now - timedelta(days=days))
                        and not (
                            claim.period_start <= parent.start and parent.end <= claim.period_end
                        )
                    ):
                        sources = await self._imports.load_covering_sources(
                            claim.instrument_id, parent.start, parent.end, claim.id
                        )
                        components = _covering_components(parent, sources)
                        if components:
                            write = await self._reduce_parent(
                                parent, components, claim, verified, now, paths
                            )
                            if write is not None:
                                writes.append(write)
                    parent = bucket_for(duration, parent.end)
            return writes, paths
        except BaseException:
            for path in paths:
                await self._downloader.discard(path)
            raise

    async def recompute_bucket(
        self,
        instrument_id: int,
        bucket: Bucket,
        feature_schema_version: int,
        now: datetime,
    ) -> bool:
        """Rebuild one closed aligned coarse unit without materializing historical raw."""
        if bucket_for(bucket.duration, bucket.start) != bucket or bucket.end > now:
            raise ValueError("invalid_archive_recompute_bucket")
        if feature_schema_version != self._feature_schema_version:
            raise ValueError("archive_recompute_schema_mismatch")
        sources = await self._imports.load_covering_sources(
            instrument_id,
            bucket.start,
            bucket.end,
            UUID(int=0),
        )
        components = _covering_components(bucket, sources)
        if not components:
            return False
        current = components[0]
        archive = _archive_from_claim(current)
        checksum = await self._downloader.fetch_checksum(archive)
        if checksum != current.actual_sha256:
            await self._imports.mark_stale(current.id, checksum)
            return False
        verified = await self._downloader.fetch(archive, checksum)
        paths = [verified.path]
        try:
            write = await self._reduce_parent(bucket, components, current, verified, now, paths)
            if write is None:
                return False
            async with self._pool.acquire() as connection, connection.transaction():
                rows = await connection.fetch(
                    "SELECT id,status,actual_sha256 FROM archive_imports "
                    "WHERE id=ANY($1::uuid[]) FOR SHARE",
                    [component.id for component in components],
                )
                facts = {row["id"]: row for row in rows}
                if any(
                    component.id not in facts
                    or facts[component.id]["status"] != "completed"
                    or facts[component.id]["actual_sha256"] != component.actual_sha256
                    for component in components
                ):
                    return False
                await self._replace_missing_or_changed(connection, write)
            return True
        finally:
            for path in set(paths):
                await self._downloader.discard(path)

    async def _reduce_parent(
        self,
        parent: Bucket,
        components: tuple[ArchiveClaim, ...],
        current: ArchiveClaim,
        current_file: VerifiedArchive,
        now: datetime,
        paths: list[Path],
    ) -> TradeNamespaceWrite | None:
        accumulator = _OrderedTradeAccumulator()
        first_event: datetime | None = None
        last_event: datetime | None = None
        cursor = parent.start
        checksums: list[str] = []
        for component in components:
            archive = _archive_from_claim(component)
            if component.id == current.id:
                source_file = current_file
            else:
                checksum = await self._downloader.fetch_checksum(archive)
                if checksum != component.actual_sha256:
                    await self._imports.mark_stale(component.id, checksum)
                    return None
                source_file = await self._downloader.fetch(archive, checksum)
                if source_file.path not in paths:
                    paths.append(source_file.path)
            checksums.append(source_file.actual_sha256.lower())
            segment_end = min(parent.end, component.period_end)
            for row_count, trade in enumerate(
                iter_archive_agg_trades(source_file, archive, received_time=now), start=1
            ):
                if row_count % 1000 == 0:
                    await asyncio.sleep(0)
                if cursor <= trade.event_time < segment_end:
                    accumulator.add(trade)
                    first_event = trade.event_time if first_event is None else first_event
                    last_event = trade.event_time
            cursor = segment_end
        checksum = (
            checksums[0]
            if len(checksums) == 1
            else hashlib.sha256("".join(checksums).encode("ascii")).hexdigest()
        )
        return TradeNamespaceWrite(
            instrument_id=current.instrument_id,
            bucket=parent,
            feature_schema_version=self._feature_schema_version,
            source_cutoff=parent.end,
            features=accumulator.finish(),
            coverage=TradeCoverage(
                state="verified",
                terminal=True,
                complete=True,
                source="binance_archive",
                source_checksum=checksum,
                archive_import_ids=tuple(str(component.id) for component in components),
                first_event_time=first_event,
                last_event_time=last_event,
                known_gap_ids=(),
            ),
        )

    async def _commit_progress(
        self,
        claim: ArchiveClaim,
        writes: list[TradeNamespaceWrite],
        result: ArchiveCommitResult,
    ) -> None:
        async with self._pool.acquire() as connection, connection.transaction():
            await self._statistics.replace_trades_namespaces(
                connection,
                writes,
                required_namespaces=self._required_namespaces,
            )
            await self._imports.mark_progress(connection, claim.id, result)

    async def _replace_missing_or_changed(
        self, connection: asyncpg.Connection, write: TradeNamespaceWrite
    ) -> None:
        present = await connection.fetchval(
            """
            SELECT features ? 'trades'
                AND coverage->'trades'->>'source_checksum'=$5
                AND coverage->'trades'->>'terminal'='true'
            FROM market_statistics
            WHERE instrument_id=$1 AND duration_code=$2 AND start_time=$3
              AND feature_schema_version=$4
            FOR UPDATE
            """,
            write.instrument_id,
            write.bucket.duration.value,
            write.bucket.start,
            write.feature_schema_version,
            write.coverage.source_checksum,
        )
        if present is not True:
            await self._statistics.replace_trades_namespace(
                connection, write, required_namespaces=self._required_namespaces
            )


def _archive_from_claim(claim: ArchiveClaim) -> ArchiveObject:
    if claim.data_type != "aggTrades" or claim.resolution != "":
        raise SourceContractError("archive_data_type_unsupported")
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
    )


def _covering_components(
    parent: Bucket, sources: tuple[ArchiveClaim, ...]
) -> tuple[ArchiveClaim, ...]:
    cursor = parent.start
    selected: list[ArchiveClaim] = []
    while cursor < parent.end:
        available = tuple(
            source for source in sources if source.period_start <= cursor < source.period_end
        )
        if not available:
            return ()
        source = max(available, key=lambda item: (item.period_end, item.period_start))
        selected.append(source)
        cursor = min(parent.end, source.period_end)
    return tuple(selected)


def _desired_at_source_end(
    retention: StatisticsRetentionPolicy,
    duration: DurationCode,
    period_end: datetime,
    now: datetime,
) -> bool:
    days = retention.days[duration]
    if days is None:
        return True
    last_bucket = bucket_for(duration, period_end - timedelta(microseconds=1))
    return last_bucket.end > now - timedelta(days=days)


def _write(
    claim: ArchiveClaim,
    verified: VerifiedArchive,
    item: _ReducedBucket,
    feature_schema_version: int,
) -> TradeNamespaceWrite:
    return TradeNamespaceWrite(
        instrument_id=claim.instrument_id,
        bucket=item.bucket,
        feature_schema_version=feature_schema_version,
        source_cutoff=item.bucket.end,
        features=item.features,
        coverage=TradeCoverage(
            state="verified",
            terminal=True,
            complete=True,
            source="binance_archive",
            source_checksum=verified.actual_sha256,
            archive_import_ids=(str(claim.id),),
            first_event_time=item.first_event_time,
            last_event_time=item.last_event_time,
            known_gap_ids=(),
        ),
    )


def _result(
    row_count: int,
    min_event_time: datetime | None,
    max_event_time: datetime | None,
    first_sequence: int | None,
    last_sequence: int | None,
    processed_through: datetime,
) -> ArchiveCommitResult:
    return ArchiveCommitResult(
        row_count=row_count,
        min_event_time=min_event_time,
        max_event_time=max_event_time,
        first_native_sequence=first_sequence,
        last_native_sequence=last_sequence,
        processed_through=processed_through,
    )


def _retry_delay(attempt_count: int) -> timedelta:
    return timedelta(seconds=min(3600, 2 ** min(attempt_count, 12)))


def _error_code(error: BaseException) -> str:
    if isinstance(error, (ArchiveDeferred, ExchangeError)):
        return error.code
    return "archive_processing_failed"
