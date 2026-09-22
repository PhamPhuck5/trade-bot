"""Settled-funding ingestion with query-frontier freshness."""

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timedelta

from historian.domain.market import FeedType, FundingSettlement, MarketRecord
from historian.domain.statistics import DurationCode, bucket_for
from historian.exchanges.base import RecentSource
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.ingestion.base import StreamBinding
from historian.repositories.checkpoints import CanonicalBatch, CheckpointToken, IngestionUnitOfWork
from historian.repositories.funding import FundingBatchWriter, FundingRepository
from historian.repositories.gaps import GapRepository, GapSpec
from historian.runtime.models import StreamPhase, StreamProgress
from historian.runtime.providers import ProgressSink


class FundingPipeline:
    feed_type = FeedType.FUNDING

    def __init__(
        self,
        *,
        ingestion_uow: IngestionUnitOfWork,
        writer: FundingBatchWriter,
        repository: FundingRepository,
        gaps: GapRepository,
        recent_window: timedelta = timedelta(days=31),
    ) -> None:
        if recent_window <= timedelta(0):
            raise ValueError("invalid_funding_pipeline_configuration")
        self._uow = ingestion_uow
        self._writer = writer
        self._repository = repository
        self._gaps = gaps
        self._recent_window = recent_window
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
                settlement = _require_funding(record, binding)
                try:
                    await self._persist(
                        binding,
                        settlement,
                        query_frontier=settlement.received_time,
                    )
                except SourceContractError as error:
                    await self._gap(
                        binding,
                        settlement.funding_time,
                        settlement.funding_time + timedelta(microseconds=1),
                        error.code,
                    )
                    raise
                await progress(
                    binding.requirement.stream_key,
                    _progress(
                        await self._repository.get_checkpoint(binding.requirement.stream_key),
                        settlement.received_time,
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
        start = frontier - self._recent_window if checkpoint is None else checkpoint.last_event_time
        try:
            async for record in source.fetch(
                instrument_id=binding.instrument_id,
                market_type=binding.market_type,
                symbol=binding.symbol,
                feed_type=self.feed_type,
                start=start,
                end=frontier + timedelta(microseconds=1),
            ):
                settlement = _require_funding(record, binding)
                if settlement.funding_time <= frontier:
                    await self._persist(binding, settlement, query_frontier=frontier)
            checkpoint = await self._repository.get_checkpoint(key)
            if checkpoint is not None:
                await self._record_query_frontier(binding, checkpoint, frontier)
                checkpoint = await self._repository.get_checkpoint(key)
            await progress(key, _progress(checkpoint, frontier, True))
        except (SourceContractError, SourceUnavailable) as error:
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

    async def _persist(
        self,
        binding: StreamBinding,
        settlement: FundingSettlement,
        *,
        query_frontier: datetime | None = None,
    ) -> None:
        key = binding.requirement.stream_key
        async with self._locks.setdefault(key, asyncio.Lock()):
            current = await self._repository.get_checkpoint(key)
            position = settlement.funding_time
            if current is not None:
                position = max(position, current.last_event_time)
            payload = _query_payload(current, query_frontier)
            dirty_start = bucket_for(DurationCode.PT1M, settlement.funding_time).start
            await self._uow.commit(
                CanonicalBatch(
                    key,
                    binding.instrument_id,
                    self.feed_type,
                    (settlement,),
                    CheckpointToken(position, None, payload),
                    dirty_start,
                    dirty_start + timedelta(minutes=1),
                ),
                self._writer,
            )

    async def _record_query_frontier(
        self,
        binding: StreamBinding,
        checkpoint: CheckpointToken,
        frontier: datetime,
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
                        _query_payload(current, frontier),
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


def _require_funding(record: MarketRecord, binding: StreamBinding) -> FundingSettlement:
    if (
        not isinstance(record, FundingSettlement)
        or record.instrument_id != binding.instrument_id
        or record.source != "funding_rate_rest"
    ):
        raise SourceContractError("funding_record_required")
    return record


def _query_payload(
    checkpoint: CheckpointToken | None, frontier: datetime | None
) -> dict[str, object]:
    if frontier is None:
        return {}
    if checkpoint is not None:
        previous = checkpoint.checkpoint.get("source_query_frontier_v1")
        if isinstance(previous, str):
            try:
                frontier = max(
                    frontier,
                    datetime.fromisoformat(previous.replace("Z", "+00:00")),
                )
            except (TypeError, ValueError):
                raise SourceContractError("checkpoint_payload_invalid") from None
    return {"source_query_frontier_v1": frontier.isoformat().replace("+00:00", "Z")}


def _progress(
    checkpoint: CheckpointToken | None,
    query_frontier: datetime,
    complete: bool,
    reason: str | None = None,
) -> StreamProgress:
    return StreamProgress(
        StreamPhase.CURRENT if complete else StreamPhase.FAILED,
        True,
        checkpoint is not None,
        complete,
        query_frontier,
        query_frontier if complete else None,
        query_frontier if complete else None,
        reason,
    )
