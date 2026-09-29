"""Deterministic state and bounded controls for the Compose E2E runtime."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import MappingProxyType
from typing import Final

from historian.domain.market import (
    AggTrade,
    Candle,
    FeedType,
    FundingSettlement,
    MarketRecord,
    MarketType,
    OpenInterestSample,
)
from historian.exchanges.base import build_stream_key
from historian.ingestion.base import FeedPipeline, StreamBinding
from historian.ingestion.repair import RepairScheduler
from historian.repositories.gaps import GapClaim, GapRepository
from historian.repositories.instruments import MetadataRepository
from historian.repositories.trades import TradeRepository
from historian.runtime.models import (
    ProviderSpec,
    StreamPhase,
    StreamProgress,
    StreamRequirement,
)
from historian.runtime.providers import LiveSession, ProgressSink

HARD_COUNTER_NAMES: Final[tuple[str, ...]] = (
    "live_buffer_items",
    "archive_reducer_bucket_count",
    "arrow_batch_rows",
    "parquet_part_rows",
    "db_pool_checked_out",
    "supervisor_pending_tasks",
)
LOCKED_UNIQUE_TRADES: Final = 10_000
LOCKED_CANDLE_UPDATES: Final = 2_000
LOCKED_FUNDING_SETTLEMENTS: Final = 4
LOCKED_OPEN_INTEREST_OBSERVATIONS: Final = 20


@dataclass(frozen=True, slots=True)
class CounterSnapshot:
    live_buffer_items: int = 0
    archive_reducer_bucket_count: int = 0
    arrow_batch_rows: int = 0
    parquet_part_rows: int = 0
    db_pool_checked_out: int = 0
    supervisor_pending_tasks: int = 0


DEFAULT_LIMITS = CounterSnapshot(
    live_buffer_items=2_000,
    archive_reducer_bucket_count=5_000,
    arrow_batch_rows=10_000,
    parquet_part_rows=250_000,
    db_pool_checked_out=10,
    supervisor_pending_tasks=32,
)


class ManualClock:
    def __init__(self, initial: datetime) -> None:
        if initial.tzinfo is None or initial.utcoffset() is None:
            raise ValueError("manual_clock_requires_timezone")
        self._initial = initial
        self._current = initial

    def now(self) -> datetime:
        return self._current

    @property
    def initial(self) -> datetime:
        return self._initial

    def advance(self, seconds: int | float) -> datetime:
        if isinstance(seconds, bool) or seconds < 0:
            raise ValueError("clock_advance_must_be_nonnegative")
        self._current += timedelta(seconds=seconds)
        return self._current

    def reset(self) -> datetime:
        self._current = self._initial
        return self._current


class FakeRuntimeControlState:
    """Small deterministic state owner shared by fake provider and control routes."""

    def __init__(
        self,
        *,
        clock: ManualClock,
        seed: int,
        replay_boundary: int = 3,
        limits: CounterSnapshot = DEFAULT_LIMITS,
        initially_connected: bool = True,
    ) -> None:
        if isinstance(seed, bool) or seed < 0:
            raise ValueError("seed_must_be_nonnegative")
        if isinstance(replay_boundary, bool) or replay_boundary < 0:
            raise ValueError("replay_boundary_must_be_nonnegative")
        self.clock = clock
        self.seed = seed
        self.replay_boundary = replay_boundary
        self.limits = limits
        self._connected = asyncio.Event()
        if initially_connected:
            self._connected.set()
        self._running = asyncio.Event()
        self._running.set()
        self._cursor = 0
        self._history: list[int] = []
        self._trade_instants: dict[int, datetime] = {}
        self._replay_pending = False
        self._counters = CounterSnapshot()

    async def reset(self) -> None:
        self.clock.reset()
        self._cursor = 0
        self._history.clear()
        self._trade_instants.clear()
        self._replay_pending = False
        self._connected.set()
        self._running.set()
        self.reset_counters()

    def capture_frontiers(self, stream_keys: tuple[str, ...]) -> MappingProxyType[str, datetime]:
        instant = self.clock.now()
        return MappingProxyType({key: instant for key in sorted(set(stream_keys))})

    async def emit_ids(self, count: int) -> tuple[int, ...]:
        if isinstance(count, bool) or count < 0:
            raise ValueError("event_count_must_be_nonnegative")
        await self._connected.wait()
        await self._running.wait()
        replay = (
            tuple(self._history[-self.replay_boundary :])
            if self._replay_pending and self.replay_boundary
            else ()
        )
        self._replay_pending = False
        base = self.seed << 32
        created = tuple(base + self._cursor + offset for offset in range(count))
        for offset, identifier in enumerate(created, start=1):
            self._trade_instants[identifier] = self.clock.now() + timedelta(
                microseconds=self._cursor + offset
            )
        self._cursor += count
        self._history.extend(created)
        return replay + created

    def prime_trade_boundary(self, identifier: int, instant: datetime) -> None:
        if instant.tzinfo is None or instant.utcoffset() is None:
            raise ValueError("trade_identity_requires_timezone")
        base = self.seed << 32
        if identifier < base:
            raise ValueError("trade_identity_before_seed")
        self._trade_instants[identifier] = instant
        if identifier not in self._history:
            self._history.append(identifier)
        self._cursor = max(self._cursor, identifier - base + 1)

    def trade_instant(self, identifier: int) -> datetime:
        try:
            return self._trade_instants[identifier]
        except KeyError:
            raise ValueError("unknown_trade_identity") from None

    @property
    def unique_trade_count(self) -> int:
        return self._cursor

    @property
    def locked_trade_remainder(self) -> int:
        return max(0, LOCKED_UNIQUE_TRADES - self.unique_trade_count)

    @property
    def latest_trade_identity(self) -> tuple[int, datetime] | None:
        if not self._trade_instants:
            return None
        identifier = max(self._trade_instants)
        return identifier, self._trade_instants[identifier]

    def trade_repair_identity(self, frontier: datetime) -> tuple[int, datetime]:
        latest = self.latest_trade_identity
        if latest is None:
            return self.seed << 32, frontier
        identifier, instant = latest
        if instant < frontier:
            identifier += 1
            instant = frontier
            self.prime_trade_boundary(identifier, instant)
        return identifier, instant

    async def disconnect(self) -> None:
        self._connected.clear()
        self._replay_pending = bool(self._history)

    async def reconnect(self) -> None:
        self._connected.set()

    async def wait_connected(self) -> None:
        await self._connected.wait()

    async def pause(self) -> None:
        self._running.clear()

    async def resume(self) -> None:
        self._running.set()

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    @property
    def paused(self) -> bool:
        return not self._running.is_set()

    @property
    def counters(self) -> CounterSnapshot:
        return self._counters

    def set_counter(self, name: str, value: int) -> None:
        if name not in HARD_COUNTER_NAMES:
            raise ValueError("unknown_counter")
        if isinstance(value, bool) or value < 0:
            raise ValueError("counter_must_be_nonnegative")
        limit = asdict(self.limits)[name]
        if value > limit:
            raise ValueError("counter_limit_exceeded")
        self._counters = replace(self._counters, **{name: value})

    def observe_counter(self, name: str, value: int) -> None:
        self.set_counter(name, max(asdict(self._counters)[name], value))

    def reset_counters(self) -> None:
        self._counters = CounterSnapshot()


class FixtureArchiveSource:
    def __init__(self, fixture: Path) -> None:
        self._fixture = fixture

    def records(self) -> tuple[Mapping[str, object], ...]:
        document = json.loads(self._fixture.read_text(encoding="utf-8"))
        records = document.get("records") if isinstance(document, dict) else None
        if not isinstance(records, list) or any(not isinstance(item, dict) for item in records):
            raise ValueError("invalid_archive_fixture")
        return tuple(MappingProxyType(dict(item)) for item in records)


class DeterministicLiveSession:
    def __init__(
        self,
        bindings: tuple[StreamBinding, ...],
        frontiers: Mapping[str, datetime],
    ) -> None:
        self.bindings = bindings
        self.frontiers = MappingProxyType(dict(frontiers))
        self._closed = asyncio.Event()

    async def wait_closed(self) -> None:
        await self._closed.wait()

    def close(self) -> None:
        self._closed.set()


class DeterministicProviderRuntime:
    """Protocol-conformant fake source; real startup/readiness owns its lifecycle."""

    def __init__(
        self,
        spec: ProviderSpec,
        *,
        state: FakeRuntimeControlState,
        metadata: MetadataRepository,
        pipelines: Mapping[FeedType, FeedPipeline],
        gaps: GapRepository,
        trades: TradeRepository,
    ) -> None:
        self.provider_id = spec.id
        self.requirements = _requirements(spec)
        self._state = state
        self._metadata = metadata
        self._pipelines = MappingProxyType(dict(pipelines))
        self._gaps = gaps
        self._trades = trades
        self._bindings: tuple[StreamBinding, ...] | None = None
        self._session: DeterministicLiveSession | None = None
        self._queues: dict[str, asyncio.Queue[MarketRecord]] = {}
        self._progress: ProgressSink | None = None

    async def resolve_bindings(self) -> tuple[StreamBinding, ...]:
        if self._bindings is not None:
            return self._bindings
        instruments = await self._metadata.load_current_with_ids(self.provider_id)
        by_key = {
            (item.snapshot.market_type, item.snapshot.symbol): item.instrument_id
            for item in instruments
        }
        bindings: list[StreamBinding] = []
        for requirement in self.requirements:
            _provider, market, symbol, feed = requirement.stream_key.split(":", 3)
            market_type = MarketType(market)
            bindings.append(
                StreamBinding(
                    requirement=requirement,
                    instrument_id=by_key[(market_type, symbol)],
                    market_type=market_type,
                    symbol=symbol,
                    feed_type=FeedType(feed),
                )
            )
        self._bindings = tuple(bindings)
        return self._bindings

    @asynccontextmanager
    async def live(self, progress: ProgressSink) -> AsyncIterator[LiveSession]:
        await self._state.wait_connected()
        bindings = await self.resolve_bindings()
        frontiers = self._state.capture_frontiers(
            tuple(binding.requirement.stream_key for binding in bindings)
        )
        session = DeterministicLiveSession(bindings, frontiers)
        self._session = session
        self._progress = progress
        self._queues = {
            binding.requirement.stream_key: asyncio.Queue(
                maxsize=self._state.limits.live_buffer_items
            )
            for binding in bindings
        }
        for binding in bindings:
            await progress(
                binding.requirement.stream_key,
                StreamProgress(
                    StreamPhase.SUBSCRIBED,
                    True,
                    False,
                    False,
                    frontiers[binding.requirement.stream_key],
                    None,
                    None,
                    None,
                ),
            )
        tasks = [
            asyncio.create_task(
                self._pipelines[binding.feed_type].consume_live(
                    binding,
                    _queue_records(self._queues[binding.requirement.stream_key]),
                    progress,
                ),
                name=f"e2e-pipeline:{binding.requirement.stream_key}",
            )
            for binding in bindings
        ]
        self._state.observe_counter("supervisor_pending_tasks", len(tasks) + 1)
        try:
            yield session
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._queues.clear()
            self._session = None
            self._progress = None

    async def catch_up(self, frontiers: Mapping[str, datetime], progress: ProgressSink) -> None:
        for binding in await self.resolve_bindings():
            frontier = frontiers[binding.requirement.stream_key]
            try:
                pipeline = self._pipelines[binding.feed_type]
                if binding.feed_type is FeedType.AGG_TRADE:
                    checkpoint = await pipeline._trades.get_checkpoint(  # type: ignore[attr-defined]
                        binding.requirement.stream_key
                    )
                    if checkpoint is not None and checkpoint.last_native_sequence is not None:
                        self._state.prime_trade_boundary(
                            checkpoint.last_native_sequence,
                            checkpoint.last_event_time,
                        )
                source = _FixtureRecentSource(self._state)
                await pipeline.catch_up(
                    binding,
                    frontier,
                    source,
                    progress,
                )
                # The first candle repair intentionally records the bounded historical
                # gap. Replaying its authoritative frontier opens the real live gate.
                if binding.feed_type is FeedType.CANDLE:
                    await pipeline.catch_up(binding, frontier, source, progress)
                if binding.feed_type is FeedType.AGG_TRADE:
                    checkpoint = await self._pipelines[FeedType.AGG_TRADE]._trades.get_checkpoint(  # type: ignore[attr-defined]
                        binding.requirement.stream_key
                    )
                    if checkpoint is not None and checkpoint.last_native_sequence is not None:
                        self._state.prime_trade_boundary(
                            checkpoint.last_native_sequence,
                            checkpoint.last_event_time,
                        )
            except asyncio.CancelledError:
                raise
            except Exception:
                await progress(
                    binding.requirement.stream_key,
                    StreamProgress(
                        StreamPhase.FAILED,
                        True,
                        False,
                        False,
                        frontier,
                        None,
                        None,
                        "pipeline_error",
                    ),
                )
                if binding.requirement.required_for_ready:
                    raise
        await RepairScheduler(
            self._gaps,
            {feed.value: self._verify_repaired_gap for feed in FeedType},
        ).run_once(self._state.clock.now(), 100)

    async def _verify_repaired_gap(self, claim: GapClaim) -> bool:
        if claim.instrument_id is None:
            return False
        checkpoint = await self._trades.get_checkpoint(claim.stream_key)
        if (
            checkpoint is None
            or checkpoint.last_event_time + timedelta(microseconds=1) < claim.gap_end
        ):
            return False
        if (
            claim.feed_type != FeedType.AGG_TRADE.value
            or claim.first_sequence is None
            or claim.last_sequence is None
        ):
            return True
        async with self._trades.pool.acquire() as connection:
            count = await connection.fetchval(
                "SELECT count(*) FROM market_trades WHERE instrument_id=$1 "
                "AND native_aggregate_id BETWEEN $2 AND $3",
                claim.instrument_id,
                claim.first_sequence,
                claim.last_sequence,
            )
        return int(count) == claim.last_sequence - claim.first_sequence + 1

    async def emit_ids(self, identifiers: tuple[int, ...]) -> None:
        if self._session is None:
            raise RuntimeError("e2e_provider_not_connected")
        binding = next(
            item for item in self._session.bindings if item.feed_type is FeedType.AGG_TRADE
        )
        await self._emit_records(
            binding,
            tuple(
                _record(binding, self._state.trade_instant(identifier), identifier)
                for identifier in identifiers
            ),
        )

    async def emit_locked(self) -> dict[str, int]:
        if self._session is None:
            raise RuntimeError("e2e_provider_not_connected")
        bindings = {item.feed_type: item for item in self._session.bindings}
        identifiers = await self._state.emit_ids(max(0, self._state.locked_trade_remainder - 1))
        await self.emit_ids(identifiers)

        candle_binding = bindings[FeedType.CANDLE]
        candle_updates: list[MarketRecord] = []
        updates_per_candle = 100
        for index in range(1, LOCKED_CANDLE_UPDATES // updates_per_candle + 1):
            opened = self._state.clock.initial + timedelta(minutes=index)
            candle_updates.extend(
                _candle_record(
                    candle_binding,
                    opened,
                    closed=revision == updates_per_candle - 1,
                    revision=index * updates_per_candle + revision,
                )
                for revision in range(updates_per_candle)
            )
        await self._emit_records(candle_binding, tuple(candle_updates))

        funding_binding = bindings[FeedType.FUNDING]
        funding = tuple(
            _record(
                funding_binding,
                self._state.clock.initial + timedelta(hours=index - 1),
                index,
            )
            for index in range(1, LOCKED_FUNDING_SETTLEMENTS + 1)
        )
        await self._emit_records(funding_binding, funding)

        oi_binding = bindings[FeedType.OPEN_INTEREST]
        open_interest = tuple(
            _record(
                oi_binding,
                self._state.clock.initial + timedelta(minutes=index * 5),
                index,
            )
            for index in range(LOCKED_OPEN_INTEREST_OBSERVATIONS)
        )
        await self._emit_records(oi_binding, open_interest)
        self._state.clock.advance(4 * 3_600)
        heartbeat_ids = await self._state.emit_ids(self._state.locked_trade_remainder)
        await self.emit_ids(heartbeat_ids)
        await self.refresh_sparse_frontiers()
        trade_attempts = (*identifiers, *heartbeat_ids)
        return {
            "emitted": (
                len(trade_attempts)
                + LOCKED_CANDLE_UPDATES
                + LOCKED_FUNDING_SETTLEMENTS
                + LOCKED_OPEN_INTEREST_OBSERVATIONS
            ),
            "trade_attempts": len(trade_attempts),
            "unique_trades": self._state.unique_trade_count,
            "candle_updates": LOCKED_CANDLE_UPDATES,
            "funding_settlements": LOCKED_FUNDING_SETTLEMENTS,
            "open_interest_observations": LOCKED_OPEN_INTEREST_OBSERVATIONS,
        }

    async def refresh_sparse_frontiers(self) -> None:
        if self._session is None or self._progress is None:
            raise RuntimeError("e2e_provider_not_connected")
        source = _FixtureRecentSource(self._state)
        for binding in self._session.bindings:
            if binding.feed_type not in {FeedType.FUNDING, FeedType.OPEN_INTEREST}:
                continue
            await self._pipelines[binding.feed_type].catch_up(
                binding,
                self._state.clock.now(),
                source,
                self._progress,
            )

    async def emit_archive(self, records: tuple[Mapping[str, object], ...]) -> None:
        if self._session is None:
            raise RuntimeError("e2e_provider_not_connected")
        binding = next(item for item in self._session.bindings if item.feed_type is FeedType.CANDLE)
        replacements: list[MarketRecord] = []
        for record in records:
            minute = record.get("minute")
            revision = record.get("revision")
            if not isinstance(minute, int) or not isinstance(revision, int):
                raise ValueError("invalid_archive_fixture")
            replacements.append(
                _candle_record(
                    binding,
                    self._state.clock.initial + timedelta(minutes=minute),
                    closed=True,
                    revision=revision,
                    historical=True,
                )
            )
        await self._emit_records(binding, tuple(replacements))

    async def _emit_records(
        self, binding: StreamBinding, records: tuple[MarketRecord, ...]
    ) -> None:
        self._state.observe_counter("db_pool_checked_out", 1)
        queue = self._queues[binding.requirement.stream_key]
        for record in records:
            await queue.put(record)
            self._state.observe_counter("live_buffer_items", queue.qsize())
        await queue.join()

    def disconnect(self) -> None:
        if self._session is not None:
            self._session.close()

    async def record_disconnect_gap(self) -> None:
        if self._session is None:
            return
        binding = next(
            item for item in self._session.bindings if item.feed_type is FeedType.AGG_TRADE
        )
        await self._pipelines[FeedType.AGG_TRADE].record_live_gap(  # type: ignore[attr-defined]
            binding,
            self._state.clock.now(),
            "provider_disconnect",
        )


class E2EHarness:
    def __init__(
        self,
        *,
        state: FakeRuntimeControlState,
        archive: FixtureArchiveSource,
    ) -> None:
        self.state = state
        self.archive = archive
        self.runtime: DeterministicProviderRuntime | None = None
        self._reconcile: Callable[[], Awaitable[int]] | None = None
        self._resource_snapshot: Callable[[], Awaitable[Mapping[str, int]]] | None = None

    def bind_runtime(self, runtime: DeterministicProviderRuntime) -> None:
        if self.runtime is not None:
            raise RuntimeError("e2e_runtime_already_bound")
        self.runtime = runtime

    def bind_reconciler(self, reconcile: Callable[[], Awaitable[int]]) -> None:
        if self._reconcile is not None:
            raise RuntimeError("e2e_reconciler_already_bound")
        self._reconcile = reconcile

    def bind_resource_snapshot(self, snapshot: Callable[[], Awaitable[Mapping[str, int]]]) -> None:
        if self._resource_snapshot is not None:
            raise RuntimeError("e2e_resource_snapshot_already_bound")
        self._resource_snapshot = snapshot

    async def refresh_resource_counters(self) -> CounterSnapshot:
        if self._resource_snapshot is not None:
            for name, value in (await self._resource_snapshot()).items():
                self.state.observe_counter(name, value)
        return self.state.counters

    async def reset(self) -> None:
        await self.state.reset()

    async def disconnect(self) -> None:
        if self.runtime is not None:
            await self.runtime.record_disconnect_gap()
        await self.state.disconnect()
        if self.runtime is not None:
            self.runtime.disconnect()

    async def reconnect(self) -> None:
        await self.state.reconnect()

    async def emit(self, preset: str) -> dict[str, int]:
        if preset not in {"smoke", "locked"}:
            raise ValueError("unknown_workload_preset")
        if self.runtime is None:
            raise RuntimeError("e2e_runtime_not_bound")
        if preset == "locked":
            return await self.runtime.emit_locked()
        identifiers = await self.state.emit_ids(10)
        await self.runtime.emit_ids(identifiers)
        return {
            "emitted": len(identifiers),
            "trade_attempts": len(identifiers),
            "unique_trades": self.state.unique_trade_count,
            "candle_updates": 0,
            "funding_settlements": 0,
            "open_interest_observations": 0,
        }

    async def trigger_archive(self) -> dict[str, int]:
        if self.runtime is None or self._reconcile is None:
            raise RuntimeError("e2e_services_not_bound")
        records = self.archive.records()
        await self.runtime.emit_archive(records)
        changed = await self._reconcile()
        return {"records": len(records), "statistics_rows_changed": changed}


def _requirements(spec: ProviderSpec) -> tuple[StreamRequirement, ...]:
    requirements: list[StreamRequirement] = []
    for market in spec.markets:
        market_type = MarketType(market.type)
        for symbol in market.symbols:
            for feed_name, feed in market.feeds.items():
                if not feed.enabled:
                    continue
                requirements.append(
                    StreamRequirement(
                        stream_key=build_stream_key(
                            spec.id, market_type, symbol, FeedType(feed_name)
                        ),
                        provider_id=spec.id,
                        required_for_ready=feed.required_for_ready,
                        max_lag_seconds=feed.max_lag_seconds or feed.poll_seconds or 60,
                        disconnect_grace_seconds=spec.disconnect_grace_seconds,
                        poll_seconds=feed.poll_seconds,
                    )
                )
    return tuple(sorted(requirements, key=lambda item: item.stream_key))


class _FixtureRecentSource:
    def __init__(self, state: FakeRuntimeControlState) -> None:
        self._state = state

    async def fetch(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        symbol: str,
        feed_type: FeedType,
        start: datetime,
        end: datetime,
    ) -> AsyncIterator[MarketRecord]:
        requirement = StreamRequirement(
            "fixture", "e2e_primary", feed_type is FeedType.AGG_TRADE, 60, 5
        )
        binding = StreamBinding(requirement, instrument_id, market_type, symbol, feed_type)
        instant = end - timedelta(microseconds=1)
        identifier = self._state.seed << 32
        if feed_type is FeedType.AGG_TRADE:
            identifier, instant = self._state.trade_repair_identity(instant)
        if start <= instant < end:
            yield _record(binding, instant, identifier)


async def _queue_records(
    queue: asyncio.Queue[MarketRecord],
) -> AsyncIterator[MarketRecord]:
    pending = False
    try:
        while True:
            if pending:
                queue.task_done()
            record = await queue.get()
            pending = True
            yield record
    finally:
        if pending:
            queue.task_done()


def _record(binding: StreamBinding, instant: datetime, identifier: int) -> MarketRecord:
    historical = binding.requirement.stream_key == "fixture"
    if binding.feed_type is FeedType.AGG_TRADE:
        return AggTrade(
            binding.instrument_id,
            instant,
            identifier,
            identifier,
            identifier,
            Decimal("50000"),
            Decimal("0.001"),
            Decimal("50"),
            False,
            "rest_repair" if historical else "websocket",
            instant,
        )
    if binding.feed_type is FeedType.CANDLE:
        return _candle_record(
            binding,
            instant.replace(second=0, microsecond=0),
            closed=True,
            revision=identifier % 1_000,
            historical=historical,
        )
    if binding.feed_type is FeedType.FUNDING:
        return FundingSettlement(
            binding.instrument_id,
            instant,
            Decimal("0.0001"),
            Decimal("50000"),
            Decimal("49995"),
            480,
            "funding_rate_rest",
            instant,
        )
    return OpenInterestSample(
        binding.instrument_id,
        300 if historical else 60,
        instant,
        Decimal("1000"),
        Decimal("50000000"),
        "historical_rest" if historical else "current_poll",
        20 if historical else 10,
        instant,
    )


def _candle_record(
    binding: StreamBinding,
    opened: datetime,
    *,
    closed: bool,
    revision: int,
    historical: bool = False,
) -> Candle:
    close = Decimal("50005") + Decimal(revision) / Decimal("100")
    return Candle(
        binding.instrument_id,
        60,
        opened,
        opened + timedelta(minutes=1) - timedelta(microseconds=1),
        Decimal("50000"),
        max(Decimal("50010"), close),
        Decimal("49990"),
        close,
        Decimal("1"),
        close,
        10,
        Decimal("0.5"),
        close / Decimal("2"),
        closed,
        "exchange_rest" if historical else "exchange_ws",
        20 if historical else 10,
        opened + timedelta(seconds=revision + 1),
    )
