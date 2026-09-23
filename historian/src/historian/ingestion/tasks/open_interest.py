"""Observed open-interest ingestion at native 60-second and 5-minute resolution."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

from historian.domain.market import FeedType, MarketRecord, OpenInterestSample
from historian.exchanges.base import RecentSource
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.ingestion.base import StreamBinding
from historian.repositories.checkpoints import CanonicalBatch, CheckpointToken, IngestionUnitOfWork
from historian.repositories.gaps import GapRepository, GapSpec
from historian.repositories.open_interest import (
    OpenInterestBatchWriter,
    OpenInterestRepository,
)
from historian.runtime.models import StreamPhase, StreamProgress
from historian.runtime.providers import ProgressSink


class OpenInterestPipeline:
    feed_type = FeedType.OPEN_INTEREST

    def __init__(
        self,
        *,
        ingestion_uow: IngestionUnitOfWork,
        writer: OpenInterestBatchWriter,
        repository: OpenInterestRepository,
        gaps: GapRepository,
        historical_window: timedelta = timedelta(days=30),
    ) -> None:
        if historical_window <= timedelta(0):
            raise ValueError("invalid_open_interest_pipeline_configuration")
        self._uow = ingestion_uow
        self._writer = writer
        self._repository = repository
        self._gaps = gaps
        self._historical_window = historical_window
        self._locks: dict[str, asyncio.Lock] = {}

    async def consume_live(
        self,
        binding: StreamBinding,
        events: AsyncIterator[MarketRecord],
        progress: ProgressSink,
    ) -> None:
        iterator = events.__aiter__()
        try:
            async for record in iterator:
                sample = _require_oi(record, binding)
                try:
                    await self._persist(
                        binding,
                        sample,
                        query_frontier=sample.sample_time,
                    )
                except SourceContractError as error:
                    await self._gap(
                        binding,
                        sample.sample_time,
                        sample.sample_time + timedelta(microseconds=1),
                        error.code,
                    )
                    raise
                await progress(
                    binding.requirement.stream_key,
                    _progress(
                        await self._repository.get_checkpoint(binding.requirement.stream_key),
                        sample.sample_time,
                        True,
                    ),
                )
        finally:
            closer = getattr(iterator, "aclose", None)
            if closer is not None:
                await closer()

    async def catch_up(
        self,
        binding: StreamBinding,
        frontier: datetime,
        source: RecentSource,
        progress: ProgressSink,
    ) -> None:
        key = binding.requirement.stream_key
        checkpoint = await self._repository.get_checkpoint(key)
        earliest = frontier - self._historical_window
        start = _backfill_start(checkpoint, earliest)
        reason: str | None = None
        exhausted = True
        if start < earliest:
            reason = "provider_history_unavailable"
            await self._gap(
                binding,
                start,
                earliest,
                reason,
            )
            start = earliest
        if checkpoint is not None:
            await self._record_progress(binding, checkpoint, backfill_cursor=start)
        try:
            async for record in source.fetch(
                instrument_id=binding.instrument_id,
                market_type=binding.market_type,
                symbol=binding.symbol,
                feed_type=self.feed_type,
                start=start,
                end=frontier + timedelta(microseconds=1),
            ):
                sample = _require_oi(record, binding)
                if sample.sample_time <= frontier:
                    await self._persist(
                        binding,
                        sample,
                        backfill_cursor=sample.sample_time,
                    )
        except SourceContractError as error:
            await self._gap(binding, start, frontier, error.code)
            await progress(
                key,
                _progress(
                    await self._repository.get_checkpoint(key),
                    frontier,
                    False,
                    error.code,
                ),
            )
            raise
        except SourceUnavailable as error:
            if error.code != "provider_history_unavailable":
                await self._gap(binding, start, frontier, error.code)
                await progress(
                    key,
                    _progress(
                        await self._repository.get_checkpoint(key),
                        frontier,
                        False,
                        error.code,
                    ),
                )
                raise
            reason = error.code
            exhausted = False
            await self._gap(binding, start, frontier, reason)
        checkpoint = await self._repository.get_checkpoint(key)
        if checkpoint is not None and exhausted:
            await self._record_progress(
                binding,
                checkpoint,
                query_frontier=frontier,
                backfill_cursor=frontier,
            )
            checkpoint = await self._repository.get_checkpoint(key)
        hot = checkpoint is not None and checkpoint.last_event_time >= frontier - timedelta(
            seconds=60
        )
        await progress(key, _progress(checkpoint, frontier, hot, reason))

    async def _persist(
        self,
        binding: StreamBinding,
        sample: OpenInterestSample,
        *,
        query_frontier: datetime | None = None,
        backfill_cursor: datetime | None = None,
    ) -> None:
        key = binding.requirement.stream_key
        async with self._locks.setdefault(key, asyncio.Lock()):
            current = await self._repository.get_checkpoint(key)
            position = sample.sample_time
            if current is not None:
                position = max(position, current.last_event_time)
            payload = _progress_payload(
                current,
                query_frontier=query_frontier,
                backfill_cursor=backfill_cursor,
            )
            dirty_start = _floor_five_minutes(sample.sample_time)
            await self._uow.commit(
                CanonicalBatch(
                    key,
                    binding.instrument_id,
                    self.feed_type,
                    (sample,),
                    CheckpointToken(position, None, payload),
                    dirty_start,
                    dirty_start + timedelta(minutes=5),
                ),
                self._writer,
            )

    async def _record_progress(
        self,
        binding: StreamBinding,
        checkpoint: CheckpointToken,
        *,
        query_frontier: datetime | None = None,
        backfill_cursor: datetime | None = None,
    ) -> None:
        key = binding.requirement.stream_key
        async with self._locks.setdefault(key, asyncio.Lock()):
            current = await self._repository.get_checkpoint(key) or checkpoint
            await self._uow.commit(
                CanonicalBatch(
                    key,
                    binding.instrument_id,
                    self.feed_type,
                    (),
                    CheckpointToken(
                        current.last_event_time,
                        current.last_native_sequence,
                        _progress_payload(
                            current,
                            query_frontier=query_frontier,
                            backfill_cursor=backfill_cursor,
                        ),
                    ),
                ),
                self._writer,
            )

    async def _gap(
        self,
        binding: StreamBinding,
        start: datetime,
        end: datetime,
        reason: str,
    ) -> None:
        if start >= end:
            end = start + timedelta(microseconds=1)
        await self._gaps.record(
            GapSpec(
                binding.requirement.stream_key,
                binding.instrument_id,
                self.feed_type.value,
                start,
                end,
                None,
                None,
            ),
            reason,
        )


def _require_oi(record: MarketRecord, binding: StreamBinding) -> OpenInterestSample:
    if (
        not isinstance(record, OpenInterestSample)
        or record.instrument_id != binding.instrument_id
        or (record.source, record.resolution_seconds)
        not in {("current_poll", 60), ("historical_rest", 300)}
    ):
        raise SourceContractError("open_interest_record_required")
    return record


def _floor_five_minutes(value: datetime) -> datetime:
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    elapsed = int((value - epoch).total_seconds())
    return epoch + timedelta(seconds=elapsed // 300 * 300)


def _backfill_start(checkpoint: CheckpointToken | None, default: datetime) -> datetime:
    return _checkpoint_time(checkpoint, "source_backfill_cursor_v1") or default


def _progress_payload(
    checkpoint: CheckpointToken | None,
    *,
    query_frontier: datetime | None = None,
    backfill_cursor: datetime | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {}
    for key, value in (
        ("source_query_frontier_v1", query_frontier),
        ("source_backfill_cursor_v1", backfill_cursor),
    ):
        if value is None:
            continue
        previous = _checkpoint_time(checkpoint, key)
        if previous is not None:
            value = max(previous, value)
        payload[key] = value.isoformat().replace("+00:00", "Z")
    return payload


def _checkpoint_time(checkpoint: CheckpointToken | None, key: str) -> datetime | None:
    if checkpoint is None or key not in checkpoint.checkpoint:
        return None
    value = checkpoint.checkpoint[key]
    if not isinstance(value, str):
        raise SourceContractError("checkpoint_payload_invalid")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise SourceContractError("checkpoint_payload_invalid") from None
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise SourceContractError("checkpoint_payload_invalid")
    return parsed


def _progress(
    checkpoint: CheckpointToken | None,
    frontier: datetime,
    complete: bool,
    reason: str | None = None,
) -> StreamProgress:
    return StreamProgress(
        StreamPhase.CURRENT if complete else StreamPhase.FAILED,
        True,
        checkpoint is not None,
        complete,
        frontier,
        frontier if complete else (None if checkpoint is None else checkpoint.last_event_time),
        frontier if checkpoint is not None else None,
        reason,
    )
