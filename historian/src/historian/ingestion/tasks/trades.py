"""Live-first hot collection; raw replay remains the source of provisional minutes."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

from historian.domain.market import AggTrade, FeedType, MarketRecord
from historian.domain.statistics import DurationCode, TradeCoverage, TradeNamespaceWrite, bucket_for
from historian.exchanges.base import RecentSource
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.ingestion.base import FeedPipelineRegistry, StreamBinding
from historian.repositories.checkpoints import CanonicalBatch, CheckpointToken, IngestionUnitOfWork
from historian.repositories.gaps import GapRepository, GapSpec
from historian.repositories.statistics import StatisticsRepository
from historian.repositories.trades import TradeBatchWriter, TradeRepository
from historian.runtime.models import StreamPhase, StreamProgress
from historian.runtime.providers import ProgressSink
from historian.statistics.trades import reduce_trades


class TradeCollector:
    feed_type = FeedType.AGG_TRADE

    def __init__(
        self,
        *,
        ingestion_uow: IngestionUnitOfWork,
        trade_writer: TradeBatchWriter,
        trade_repository: TradeRepository,
        statistics_repository: StatisticsRepository,
        gaps: GapRepository,
        batch_size: int = 500,
        recent_window: timedelta = timedelta(days=1),
    ) -> None:
        if isinstance(batch_size, bool) or batch_size <= 0 or recent_window <= timedelta(0):
            raise ValueError("invalid_trade_collector_configuration")
        self._uow = ingestion_uow
        self._writer = trade_writer
        self._trades = trade_repository
        self._statistics = statistics_repository
        self._gaps = gaps
        self._batch_size = batch_size
        self._recent_window = recent_window
        self._ready: dict[str, asyncio.Event] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._source_watermarks: dict[str, datetime] = {}

    def _gate(self, key: str) -> asyncio.Event:
        return self._ready.setdefault(key, asyncio.Event())

    async def consume_live(
        self, binding: StreamBinding, events: AsyncIterator[MarketRecord], progress: ProgressSink
    ) -> None:
        key = binding.requirement.stream_key
        gate = self._gate(key)
        try:
            await gate.wait()
            async for record in events:
                trade = _require_trade(record, binding)
                source_watermark = max(
                    self._source_watermarks.get(key, trade.event_time), trade.event_time
                )
                self._source_watermarks[key] = source_watermark
                contiguous = await self._persist(binding, (trade,))
                checkpoint = await self._trades.get_checkpoint(key)
                await progress(
                    key,
                    _progress(
                        checkpoint,
                        source_watermark,
                        contiguous,
                        None if contiguous else "agg_trade_discontinuity",
                    ),
                )
                if not contiguous:
                    return
        finally:
            gate.clear()
            closer = getattr(events, "aclose", None)
            if closer is not None:
                await closer()

    async def record_live_gap(
        self, binding: StreamBinding, frontier: datetime, reason: str
    ) -> None:
        checkpoint = await self._trades.get_checkpoint(binding.requirement.stream_key)
        start = frontier if checkpoint is None else min(frontier, checkpoint.last_event_time)
        await self._gap(binding, start, frontier, reason)

    async def catch_up(
        self,
        binding: StreamBinding,
        frontier: datetime,
        source: RecentSource,
        progress: ProgressSink,
    ) -> None:
        key = binding.requirement.stream_key
        self._gate(key).clear()
        # This frontier belongs to the newly captured live session; old/replayed
        # events within that session must never erase or lower it.
        self._source_watermarks[key] = frontier
        checkpoint = await self._trades.get_checkpoint(key)
        start = frontier - self._recent_window if checkpoint is None else checkpoint.last_event_time
        last_time = start
        last_sequence = None if checkpoint is None else checkpoint.last_native_sequence
        pending: list[AggTrade] = []
        reason: str | None = None
        try:
            if start < frontier - self._recent_window:
                reason = "recent_repair_unsupported"
            elif start < frontier:
                async for record in source.fetch(
                    instrument_id=binding.instrument_id,
                    market_type=binding.market_type,
                    symbol=binding.symbol,
                    feed_type=self.feed_type,
                    start=start,
                    end=frontier + timedelta(microseconds=1),
                ):
                    trade = _require_trade(record, binding)
                    if trade.event_time > frontier:
                        break
                    if trade.event_time < start:
                        continue
                    # Replayed boundary identities still pass through the writer's conflict check.
                    if last_sequence is not None and trade.native_aggregate_id < last_sequence:
                        reason = "recent_source_non_progress"
                        break
                    if last_sequence is not None and trade.native_aggregate_id > last_sequence + 1:
                        await self._gap(
                            binding,
                            last_time,
                            trade.event_time,
                            "agg_trade_discontinuity",
                            last_sequence + 1,
                            trade.native_aggregate_id - 1,
                        )
                        reason = "agg_trade_discontinuity"
                    pending.append(trade)
                    last_time = max(last_time, trade.event_time)
                    last_sequence = trade.native_aggregate_id
                    if len(pending) >= self._batch_size:
                        await self._persist(binding, tuple(pending))
                        pending.clear()
                if pending:
                    await self._persist(binding, tuple(pending))
                if last_time < frontier and reason is None:
                    reason = "recent_source_exhausted"
            if reason is not None:
                await self._gap(binding, last_time, frontier, reason)
            # Only bounded completion (committed or durably represented by gaps) publishes a floor.
            async with self._trades.pool.acquire() as connection, connection.transaction():
                await self._trades.initialize_retained_from(
                    connection, binding.instrument_id, start
                )
            checkpoint = await self._trades.get_checkpoint(key)
            await progress(key, _progress(checkpoint, frontier, reason is None, reason))
            if reason is None:
                self._gate(key).set()
        except (SourceUnavailable, SourceContractError) as error:
            await self._gap(binding, last_time, frontier, error.code)
            await progress(
                key, _progress(await self._trades.get_checkpoint(key), frontier, False, error.code)
            )
            raise

    async def _persist(self, binding: StreamBinding, trades: tuple[AggTrade, ...]) -> bool:
        key = binding.requirement.stream_key
        async with self._locks.setdefault(key, asyncio.Lock()):
            current = await self._trades.get_checkpoint(key)
            latest = max(trades, key=lambda trade: (trade.event_time, trade.native_aggregate_id))
            token = CheckpointToken(latest.event_time, latest.native_aggregate_id, {})
            if current is not None:
                token = CheckpointToken(
                    max(current.last_event_time, token.last_event_time),
                    max(current.last_native_sequence or 0, latest.native_aggregate_id),
                    {},
                )
            contiguous = True
            previous_sequence = None if current is None else current.last_native_sequence
            previous_time = latest.event_time if current is None else current.last_event_time
            for trade in sorted(trades, key=lambda item: item.native_aggregate_id):
                if previous_sequence is not None and trade.native_aggregate_id <= previous_sequence:
                    continue
                if (
                    previous_sequence is not None
                    and trade.native_aggregate_id > previous_sequence + 1
                ):
                    await self._gap(
                        binding,
                        previous_time,
                        trade.event_time,
                        "agg_trade_discontinuity",
                        previous_sequence + 1,
                        trade.native_aggregate_id - 1,
                    )
                    contiguous = False
                previous_sequence, previous_time = trade.native_aggregate_id, trade.event_time
            try:
                await self._uow.commit(
                    CanonicalBatch(key, binding.instrument_id, self.feed_type, trades, token),
                    self._writer,
                )
            except SourceContractError as error:
                await self._gap(
                    binding, min(t.event_time for t in trades), latest.event_time, error.code
                )
                raise
            return contiguous

    async def _gap(
        self,
        binding: StreamBinding,
        start: datetime,
        end: datetime,
        reason: str,
        first: int | None = None,
        last: int | None = None,
    ) -> None:
        await self._gaps.record(
            GapSpec(
                binding.requirement.stream_key,
                binding.instrument_id,
                self.feed_type.value,
                min(start, end),
                max(start, end) + timedelta(microseconds=1),
                first,
                last,
            ),
            reason,
        )


def _require_trade(record: MarketRecord, binding: StreamBinding) -> AggTrade:
    if not isinstance(record, AggTrade) or record.instrument_id != binding.instrument_id:
        raise SourceContractError("agg_trade_record_required")
    return record


def _progress(
    checkpoint: CheckpointToken | None,
    frontier: datetime | None,
    complete: bool,
    reason: str | None = None,
) -> StreamProgress:
    return StreamProgress(
        StreamPhase.CURRENT if complete else StreamPhase.FAILED,
        True,
        checkpoint is not None,
        complete,
        frontier,
        None if checkpoint is None else checkpoint.last_event_time,
        None if checkpoint is None else datetime.now(UTC),
        reason,
    )


class TradeMinuteFinalizer:
    def __init__(
        self,
        *,
        trade_repository: TradeRepository,
        statistics_repository: StatisticsRepository,
        required_namespaces: frozenset[str] = frozenset({"trades"}),
        feature_schema_version: int = 1,
    ) -> None:
        self._trades = trade_repository
        self._statistics = statistics_repository
        self._required = required_namespaces
        self._version = feature_schema_version

    async def run_once(self, now: datetime) -> int:
        count = 0
        async with self._trades.pool.acquire() as connection, connection.transaction():
            keys = await connection.fetch(
                "SELECT DISTINCT instrument_id,date_trunc('minute',event_time) AS start "
                "FROM market_trades WHERE event_time >= $1 AND event_time <= $2 "
                "ORDER BY instrument_id,start",
                now - timedelta(days=1),
                now,
            )
            for key in keys:
                bucket = bucket_for(DurationCode.PT1M, key["start"])
                existing = await connection.fetchval(
                    "SELECT coverage->'trades' FROM market_statistics WHERE instrument_id=$1 "
                    "AND duration_code='PT1M' AND start_time=$2 "
                    "AND feature_schema_version=$3 FOR UPDATE",
                    key["instrument_id"],
                    bucket.start,
                    self._version,
                )
                if existing is not None:
                    import json

                    coverage = json.loads(existing) if isinstance(existing, str) else existing
                    if (
                        coverage.get("state") == "verified"
                        and coverage.get("source") == "binance_archive"
                        and coverage.get("source_checksum")
                    ):
                        continue
                rows = await self._trades.read_range_on(
                    connection, key["instrument_id"], bucket.start, bucket.end
                )
                gaps = await connection.fetch(
                    "SELECT id FROM ingestion_gaps WHERE instrument_id=$1 "
                    "AND feed_type='agg_trade' "
                    "AND status <> 'resolved' AND gap_start < $3 AND gap_end > $2 ORDER BY id",
                    key["instrument_id"],
                    bucket.start,
                    bucket.end,
                )
                write = TradeNamespaceWrite(
                    key["instrument_id"],
                    bucket,
                    self._version,
                    min(now, bucket.end),
                    reduce_trades(rows),
                    TradeCoverage(
                        "provisional",
                        False,
                        False,
                        "live_recent",
                        None,
                        (),
                        None if not rows else rows[0].event_time,
                        None if not rows else rows[-1].event_time,
                        tuple(str(gap["id"]) for gap in gaps),
                    ),
                )
                await self._statistics.replace_trades_namespace(
                    connection, write, required_namespaces=self._required
                )
                count += 1
        return count


def register_trade_pipeline(
    pipelines: FeedPipelineRegistry,
    *,
    ingestion_uow: IngestionUnitOfWork,
    trade_writer: TradeBatchWriter,
    trade_repository: TradeRepository,
    statistics_repository: StatisticsRepository,
    gaps: GapRepository,
) -> TradeCollector:
    """Explicit composition hook; duplicate registration remains fatal."""
    collector = TradeCollector(
        ingestion_uow=ingestion_uow,
        trade_writer=trade_writer,
        trade_repository=trade_repository,
        statistics_repository=statistics_repository,
        gaps=gaps,
    )
    pipelines.register(collector)
    return collector
