"""Live-first ingestion for authoritative one-minute exchange candles."""

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timedelta

from historian.domain.market import Candle, FeedType, MarketRecord
from historian.exchanges.base import RecentSource
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.ingestion.base import StreamBinding
from historian.repositories.candles import CandleBatchWriter, CandleRepository
from historian.repositories.checkpoints import CanonicalBatch, CheckpointToken, IngestionUnitOfWork
from historian.repositories.gaps import GapRepository, GapSpec
from historian.runtime.models import StreamPhase, StreamProgress
from historian.runtime.providers import ProgressSink


class CandlePipeline:
    feed_type = FeedType.CANDLE

    def __init__(
        self,
        *,
        ingestion_uow: IngestionUnitOfWork,
        candle_writer: CandleBatchWriter,
        candle_repository: CandleRepository,
        gaps: GapRepository,
        batch_size: int = 100,
        recent_window: timedelta = timedelta(days=7),
        live_flush_interval: float = 1.0,
    ) -> None:
        if (
            batch_size <= 0
            or recent_window <= timedelta(0)
            or isinstance(live_flush_interval, bool)
            or live_flush_interval <= 0
        ):
            raise ValueError("invalid_candle_pipeline_configuration")
        self._uow = ingestion_uow
        self._writer = candle_writer
        self._candles = candle_repository
        self._gaps = gaps
        self._batch_size = batch_size
        self._recent_window = recent_window
        self._live_flush_interval = live_flush_interval
        self._ready: dict[str, asyncio.Event] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._frontiers: dict[str, datetime] = {}

    def _gate(self, key: str) -> asyncio.Event:
        return self._ready.setdefault(key, asyncio.Event())

    async def consume_live(
        self, binding: StreamBinding, events: AsyncIterator[MarketRecord], progress: ProgressSink
    ) -> None:
        key = binding.requirement.stream_key
        gate = self._gate(key)
        pending: list[Candle] = []
        iterator = events.__aiter__()
        next_record: asyncio.Task[MarketRecord] | None = None
        reason: str | None = None
        pending_since: float | None = None
        try:
            await gate.wait()
            checkpoint = await self._candles.get_checkpoint(key)
            latest = None if checkpoint is None else checkpoint.last_event_time
            while True:
                if next_record is None:
                    next_record = asyncio.create_task(_next_record(iterator))
                timeout = None
                if pending_since is not None:
                    timeout = max(
                        0.0,
                        self._live_flush_interval
                        - (asyncio.get_running_loop().time() - pending_since),
                    )
                done, _ = await asyncio.wait(
                    {next_record},
                    timeout=timeout,
                )
                if not done:
                    await self._persist(binding, tuple(pending))
                    pending.clear()
                    pending_since = None
                    checkpoint = await self._candles.get_checkpoint(key)
                    await progress(
                        key,
                        _progress(
                            checkpoint,
                            self._frontiers[key],
                            reason is None,
                            reason,
                        ),
                    )
                    continue
                try:
                    record = next_record.result()
                except StopAsyncIteration:
                    next_record = None
                    break
                next_record = None
                candle = _require_candle(record, binding)
                if latest is not None and candle.open_time > latest + timedelta(minutes=1):
                    await self._gap(
                        binding,
                        latest + timedelta(minutes=1),
                        candle.open_time,
                        "candle_minute_missing",
                    )
                    reason = "candle_minute_missing"
                if not pending:
                    pending_since = asyncio.get_running_loop().time()
                pending.append(candle)
                latest = max(latest or candle.open_time, candle.open_time)
                self._frontiers[key] = max(
                    self._frontiers.get(key, candle.open_time), candle.open_time
                )
                if len(pending) >= self._batch_size:
                    await self._persist(binding, tuple(pending))
                    pending.clear()
                    pending_since = None
                    checkpoint = await self._candles.get_checkpoint(key)
                    await progress(
                        key,
                        _progress(
                            checkpoint,
                            self._frontiers[key],
                            reason is None,
                            reason,
                        ),
                    )
            if pending:
                await self._persist(binding, tuple(pending))
                pending.clear()
                pending_since = None
                checkpoint = await self._candles.get_checkpoint(key)
                await progress(
                    key,
                    _progress(checkpoint, self._frontiers[key], reason is None, reason),
                )
        except asyncio.CancelledError:
            if pending:
                flush = asyncio.create_task(self._persist(binding, tuple(pending)))
                try:
                    await asyncio.shield(flush)
                except asyncio.CancelledError:
                    await flush
            raise
        finally:
            if next_record is not None and not next_record.done():
                next_record.cancel()
                try:
                    await next_record
                except (asyncio.CancelledError, StopAsyncIteration):
                    pass
            gate.clear()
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
        self._gate(key).clear()
        self._frontiers[key] = frontier
        checkpoint = await self._candles.get_checkpoint(key)
        if checkpoint is not None and checkpoint.last_event_time > frontier:
            await progress(key, _progress(checkpoint, frontier, True))
            self._gate(key).set()
            return
        start = (
            frontier - self._recent_window + timedelta(minutes=1)
            if checkpoint is None
            else checkpoint.last_event_time
        )
        expected = (
            start
            if checkpoint is None
            else checkpoint.last_event_time + timedelta(minutes=1)
        )
        boundary = None if checkpoint is None else checkpoint.last_event_time
        boundary_eligible = boundary is not None
        pending: list[Candle] = []
        reason: str | None = None
        try:
            async for record in source.fetch(
                instrument_id=binding.instrument_id,
                market_type=binding.market_type,
                symbol=binding.symbol,
                feed_type=self.feed_type,
                start=start,
                end=frontier + timedelta(minutes=1),
            ):
                candle = _require_candle(record, binding)
                if candle.open_time < start:
                    continue
                if candle.open_time > frontier:
                    break
                if boundary_eligible and candle.open_time == boundary:
                    boundary_eligible = False
                    pending.append(candle)
                    if len(pending) >= self._batch_size:
                        await self._persist(binding, tuple(pending))
                        pending.clear()
                    continue
                if boundary is not None and candle.open_time > boundary:
                    boundary_eligible = False
                if candle.open_time < expected:
                    await self._gap(
                        binding,
                        expected,
                        frontier + timedelta(minutes=1),
                        "recent_source_non_progress",
                    )
                    reason = "recent_source_non_progress"
                    break
                if candle.open_time > expected:
                    await self._gap(binding, expected, candle.open_time, "candle_minute_missing")
                    reason = "candle_minute_missing"
                expected = candle.open_time + timedelta(minutes=1)
                pending.append(candle)
                if len(pending) >= self._batch_size:
                    await self._persist(binding, tuple(pending))
                    pending.clear()
            if pending:
                await self._persist(binding, tuple(pending))
            if reason is None and expected <= frontier:
                await self._gap(
                    binding, expected, frontier + timedelta(minutes=1), "candle_minute_missing"
                )
                reason = "candle_minute_missing"
            checkpoint = await self._candles.get_checkpoint(key)
            await progress(key, _progress(checkpoint, frontier, reason is None, reason))
            if reason is None:
                self._gate(key).set()
        except (SourceContractError, SourceUnavailable) as error:
            await self._gap(binding, expected, frontier + timedelta(minutes=1), error.code)
            await progress(
                key, _progress(await self._candles.get_checkpoint(key), frontier, False, error.code)
            )
            raise

    async def record_live_gap(
        self, binding: StreamBinding, frontier: datetime, reason: str
    ) -> None:
        checkpoint = await self._candles.get_checkpoint(binding.requirement.stream_key)
        start = (
            frontier
            if checkpoint is None
            else checkpoint.last_event_time + timedelta(minutes=1)
        )
        await self._gap(binding, start, frontier + timedelta(minutes=1), reason)

    async def _persist(self, binding: StreamBinding, candles: tuple[Candle, ...]) -> None:
        key = binding.requirement.stream_key
        async with self._locks.setdefault(key, asyncio.Lock()):
            current = await self._candles.get_checkpoint(key)
            start = min(candle.open_time for candle in candles)
            end = max(candle.open_time for candle in candles) + timedelta(minutes=1)
            position = end - timedelta(minutes=1)
            if current is not None:
                position = max(position, current.last_event_time)
            await self._uow.commit(
                CanonicalBatch(
                    key,
                    binding.instrument_id,
                    self.feed_type,
                    candles,
                    CheckpointToken(position, None, {}),
                    start,
                    end,
                ),
                self._writer,
            )

    async def _gap(
        self, binding: StreamBinding, start: datetime, end: datetime, reason: str
    ) -> None:
        if start >= end:
            return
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


def _require_candle(record: MarketRecord, binding: StreamBinding) -> Candle:
    if (
        not isinstance(record, Candle)
        or record.instrument_id != binding.instrument_id
        or record.interval_seconds != 60
    ):
        raise SourceContractError("candle_record_required")
    return record


async def _next_record(iterator: AsyncIterator[MarketRecord]) -> MarketRecord:
    return await iterator.__anext__()


def _progress(
    checkpoint: CheckpointToken | None,
    frontier: datetime,
    complete: bool,
    reason: str | None = None,
) -> StreamProgress:
    committed = None if checkpoint is None else checkpoint.last_event_time
    fresh = committed is not None and committed >= frontier
    return StreamProgress(
        StreamPhase.CURRENT if complete and fresh else StreamPhase.FAILED,
        True,
        committed is not None,
        complete and fresh,
        frontier,
        committed,
        datetime.now(frontier.tzinfo) if committed is not None else None,
        reason if reason is not None else (None if fresh else "candle_frontier_uncommitted"),
    )
