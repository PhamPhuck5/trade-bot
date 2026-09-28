"""Deterministic state and bounded controls for the Compose E2E runtime."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Mapping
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
from historian.repositories.instruments import MetadataRepository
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
        self._replay_pending = False
        self._counters = CounterSnapshot()

    async def reset(self) -> None:
        self.clock.reset()
        self._cursor = 0
        self._history.clear()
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
        self._cursor += count
        self._history.extend(created)
        return replay + created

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
    ) -> None:
        self.provider_id = spec.id
        self.requirements = _requirements(spec)
        self._state = state
        self._metadata = metadata
        self._pipelines = MappingProxyType(dict(pipelines))
        self._bindings: tuple[StreamBinding, ...] | None = None
        self._session: DeterministicLiveSession | None = None
        self._queues: dict[str, asyncio.Queue[MarketRecord]] = {}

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
        try:
            yield session
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._queues.clear()
            self._session = None

    async def catch_up(self, frontiers: Mapping[str, datetime], progress: ProgressSink) -> None:
        for binding in await self.resolve_bindings():
            frontier = frontiers[binding.requirement.stream_key]
            try:
                await self._pipelines[binding.feed_type].catch_up(
                    binding,
                    frontier,
                    _FixtureRecentSource(self._state.seed),
                    progress,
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

    async def emit_ids(self, identifiers: tuple[int, ...]) -> None:
        if self._session is None:
            raise RuntimeError("e2e_provider_not_connected")
        binding = next(
            item for item in self._session.bindings if item.feed_type is FeedType.AGG_TRADE
        )
        queue = self._queues[binding.requirement.stream_key]
        for offset, identifier in enumerate(identifiers, start=1):
            instant = self._state.clock.now() + timedelta(microseconds=offset)
            await queue.put(_record(binding, instant, identifier))
            self._state.set_counter("live_buffer_items", queue.qsize())

    def disconnect(self) -> None:
        if self._session is not None:
            self._session.close()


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

    def bind_runtime(self, runtime: DeterministicProviderRuntime) -> None:
        if self.runtime is not None:
            raise RuntimeError("e2e_runtime_already_bound")
        self.runtime = runtime

    async def reset(self) -> None:
        await self.state.reset()

    async def disconnect(self) -> None:
        await self.state.disconnect()
        if self.runtime is not None:
            self.runtime.disconnect()

    async def reconnect(self) -> None:
        await self.state.reconnect()

    async def emit(self, preset: str) -> tuple[int, ...]:
        count = {"smoke": 10, "locked": 12_000}.get(preset)
        if count is None:
            raise ValueError("unknown_workload_preset")
        identifiers = await self.state.emit_ids(count)
        if self.runtime is not None:
            await self.runtime.emit_ids(identifiers)
        return identifiers

    def trigger_archive(self) -> int:
        return len(self.archive.records())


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
    def __init__(self, seed: int) -> None:
        self._seed = seed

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
        if start <= instant < end:
            yield _record(binding, instant, self._seed << 32)


async def _queue_records(
    queue: asyncio.Queue[MarketRecord],
) -> AsyncIterator[MarketRecord]:
    while True:
        yield await queue.get()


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
        opened = instant.replace(second=0, microsecond=0)
        return Candle(
            binding.instrument_id,
            60,
            opened,
            opened + timedelta(minutes=1) - timedelta(microseconds=1),
            Decimal("50000"),
            Decimal("50010"),
            Decimal("49990"),
            Decimal("50005"),
            Decimal("1"),
            Decimal("50005"),
            10,
            Decimal("0.5"),
            Decimal("25002.5"),
            True,
            "exchange_rest" if historical else "exchange_ws",
            20 if historical else 10,
            instant,
        )
    if binding.feed_type is FeedType.FUNDING:
        return FundingSettlement(
            binding.instrument_id,
            instant,
            Decimal("0.0001"),
            Decimal("50000"),
            Decimal("49995"),
            480,
            "historical_rest" if historical else "current_poll",
            instant,
        )
    return OpenInterestSample(
        binding.instrument_id,
        60,
        instant,
        Decimal("1000"),
        Decimal("50000000"),
        "historical_rest" if historical else "current_poll",
        20 if historical else 10,
        instant,
    )
