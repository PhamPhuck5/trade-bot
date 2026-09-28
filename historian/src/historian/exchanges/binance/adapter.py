"""Binance capabilities plus the owned provider runtime composition."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Protocol, cast

from historian.domain.market import FeedType, MarketRecord, MarketType
from historian.exchanges.base import MarketCapabilities, build_stream_key
from historian.exchanges.binance.polling import BinancePollingSource, SuccessfulQuery
from historian.exchanges.binance.rest import BinanceRecentSource, BinanceRestClient
from historian.exchanges.binance.ws import BinanceLiveClient, BinanceLiveSession, live_session
from historian.exchanges.errors import (
    ProviderConfigError,
    SourceContractError,
    SourceUnavailable,
)
from historian.ingestion.base import FeedPipeline, FeedPipelineRegistry, StreamBinding
from historian.repositories.instruments import MetadataRepositoryError
from historian.runtime.models import (
    ProviderSpec,
    RedactedCredentials,
    StreamPhase,
    StreamProgress,
    StreamRequirement,
)
from historian.runtime.providers import (
    LiveSession,
    ProgressSink,
    ProviderRegistry,
    ProviderRuntime,
    ProviderTransientError,
)
from historian.services.metadata import MetadataServiceError

BINANCE_CAPABILITIES = MappingProxyType(
    {
        MarketType.SPOT: MarketCapabilities(
            live=frozenset({FeedType.AGG_TRADE, FeedType.CANDLE}),
            recent_backfill=frozenset({FeedType.AGG_TRADE, FeedType.CANDLE}),
            archive=frozenset({FeedType.AGG_TRADE, FeedType.CANDLE}),
            metadata=True,
        ),
        MarketType.USD_M_PERPETUAL: MarketCapabilities(
            live=frozenset(FeedType),
            recent_backfill=frozenset(FeedType),
            archive=frozenset({FeedType.AGG_TRADE, FeedType.CANDLE}),
            metadata=True,
        ),
    }
)

_WEBSOCKET_FEEDS = frozenset({FeedType.AGG_TRADE, FeedType.CANDLE})
RestFactory = Callable[
    [MarketType, RedactedCredentials], AbstractAsyncContextManager[BinanceRestClient]
]
LiveFactory = Callable[
    [MarketType, RedactedCredentials], AbstractAsyncContextManager[BinanceLiveClient]
]
Clock = Callable[[], datetime]


class RuntimeMetadata(Protocol):
    async def load_cached(self, provider_id: str) -> tuple[object, ...]: ...

    async def resolve_instrument_id(
        self, provider_id: str, market_type: MarketType, symbol: str
    ) -> int: ...


@dataclass(frozen=True, slots=True)
class _BindingDefinition:
    requirement: StreamRequirement
    market_type: MarketType
    symbol: str
    feed_type: FeedType


@dataclass(frozen=True, slots=True)
class _StreamEnd:
    pass


_STREAM_END = _StreamEnd()


class BinanceAdapter:
    name = "binance"

    def __init__(
        self,
        *,
        metadata: RuntimeMetadata | None = None,
        rest_factory: RestFactory | None = None,
        live_factory: LiveFactory | None = None,
        pipelines: FeedPipelineRegistry | None = None,
        clock: Clock | None = None,
        live_queue_maxsize: int = 1024,
    ) -> None:
        if (
            isinstance(live_queue_maxsize, bool)
            or not isinstance(live_queue_maxsize, int)
            or live_queue_maxsize <= 0
        ):
            raise ProviderConfigError("invalid_live_queue_maxsize")
        self._metadata = metadata
        self._rest_factory = rest_factory
        self._live_factory = live_factory
        self._pipelines = pipelines
        self._clock = clock or (lambda: datetime.now(UTC))
        self._live_queue_maxsize = live_queue_maxsize

    @staticmethod
    def capabilities(market_type: MarketType) -> MarketCapabilities:
        try:
            return BINANCE_CAPABILITIES[market_type]
        except KeyError:
            raise ProviderConfigError("unsupported_market") from None

    def expand_requirements(self, spec: ProviderSpec) -> tuple[StreamRequirement, ...]:
        requirements: list[StreamRequirement] = []
        stream_keys: set[str] = set()
        for market in spec.markets:
            try:
                market_type = MarketType(market.type)
            except ValueError:
                raise ProviderConfigError("unsupported_market") from None
            capabilities = self.capabilities(market_type)
            for symbol in market.symbols:
                for feed_name, feed in market.feeds.items():
                    if not feed.enabled:
                        continue
                    try:
                        feed_type = FeedType(feed_name)
                    except ValueError:
                        raise ProviderConfigError("unsupported_feed") from None
                    if feed_type not in capabilities.live:
                        code = (
                            "unsupported_required_live_feed"
                            if spec.required_for_ready and feed.required_for_ready
                            else "unsupported_feed"
                        )
                        raise ProviderConfigError(code)
                    if feed.max_lag_seconds is None:
                        raise ProviderConfigError("max_lag_seconds_required")
                    stream_key = build_stream_key(spec.id, market_type, symbol, feed_type)
                    if stream_key in stream_keys:
                        raise ProviderConfigError("duplicate_stream_key")
                    stream_keys.add(stream_key)
                    requirements.append(
                        StreamRequirement(
                            stream_key=stream_key,
                            provider_id=spec.id,
                            required_for_ready=(
                                spec.required_for_ready and feed.required_for_ready
                            ),
                            max_lag_seconds=feed.max_lag_seconds,
                            disconnect_grace_seconds=spec.disconnect_grace_seconds,
                            poll_seconds=feed.poll_seconds,
                        )
                    )
        return tuple(sorted(requirements, key=lambda item: item.stream_key))

    def build_runtime(
        self, spec: ProviderSpec, credentials: RedactedCredentials
    ) -> ProviderRuntime:
        requirements = self.expand_requirements(spec)
        definitions = _binding_definitions(spec, requirements)
        if self._metadata is None:
            raise ProviderConfigError("metadata_service_not_configured")
        if self._rest_factory is None:
            raise ProviderConfigError("binance_rest_factory_not_configured")
        if self._live_factory is None:
            raise ProviderConfigError("binance_live_factory_not_configured")
        if self._pipelines is None:
            raise ProviderConfigError("feed_pipeline_registry_not_configured")
        pipelines = {
            definition.feed_type: self._pipelines.require(definition.feed_type)
            for definition in definitions
        }
        return BinanceProviderRuntime(
            provider_id=spec.id,
            requirements=requirements,
            definitions=definitions,
            credentials=credentials,
            metadata=self._metadata,
            rest_factory=self._rest_factory,
            live_factory=self._live_factory,
            pipelines=pipelines,
            clock=self._clock,
            live_queue_maxsize=self._live_queue_maxsize,
        )


class BinanceProviderRuntime:
    """Own source lifetimes and dispatch canonical streams to registered pipelines."""

    def __init__(
        self,
        *,
        provider_id: str,
        requirements: tuple[StreamRequirement, ...],
        definitions: tuple[_BindingDefinition, ...],
        credentials: RedactedCredentials,
        metadata: RuntimeMetadata,
        rest_factory: RestFactory,
        live_factory: LiveFactory,
        pipelines: Mapping[FeedType, FeedPipeline],
        clock: Clock,
        live_queue_maxsize: int,
    ) -> None:
        self.provider_id = provider_id
        self.requirements = requirements
        self._definitions = definitions
        self._credentials = credentials
        self._metadata = metadata
        self._rest_factory = rest_factory
        self._live_factory = live_factory
        self._pipelines = MappingProxyType(dict(pipelines))
        self._clock = clock
        self._live_queue_maxsize = live_queue_maxsize
        self._active: _ActiveRuntime | None = None
        self._resolved_bindings: tuple[StreamBinding, ...] | None = None

    async def resolve_bindings(self) -> tuple[StreamBinding, ...]:
        if self._resolved_bindings is not None:
            return self._resolved_bindings
        try:
            await self._metadata.load_cached(self.provider_id)
            bindings = await self._resolve_bindings()
        except MetadataRepositoryError as error:
            raise ProviderTransientError("metadata_unavailable") from error
        except MetadataServiceError as error:
            if str(error) == "metadata_instrument_not_cached":
                raise ProviderTransientError("metadata_not_ready") from error
            raise
        self._resolved_bindings = bindings
        return bindings

    @asynccontextmanager
    async def live(self, progress: ProgressSink) -> AsyncIterator[LiveSession]:
        if self._active is not None:
            raise SourceContractError("provider_live_session_already_active")
        bindings = await self.resolve_bindings()
        bindings_by_market = _group_bindings(bindings)
        websocket_bindings_by_market = {
            market_type: tuple(
                binding for binding in market_bindings if binding.feed_type in _WEBSOCKET_FEEDS
            )
            for market_type, market_bindings in bindings_by_market.items()
        }
        stack = AsyncExitStack()
        await stack.__aenter__()
        primary_error: BaseException | None = None
        try:
            try:
                rest_clients: dict[MarketType, BinanceRestClient] = {}
                source_sessions: dict[MarketType, BinanceLiveSession] = {}
                for market_type in sorted(bindings_by_market, key=lambda item: item.value):
                    rest_clients[market_type] = await stack.enter_async_context(
                        self._rest_factory(market_type, self._credentials)
                    )
                    if websocket_bindings_by_market.get(market_type):
                        live_client = await stack.enter_async_context(
                            self._live_factory(market_type, self._credentials)
                        )
                        source_sessions[market_type] = await stack.enter_async_context(
                            live_session(live_client, websocket_bindings_by_market[market_type])
                        )

                frontiers = {
                    stream_key: frontier
                    for session in source_sessions.values()
                    for stream_key, frontier in session.frontiers.items()
                }
                polling = BinancePollingSource(rest_clients, clock=self._clock)
                for binding in bindings:
                    if binding.feed_type not in _WEBSOCKET_FEEDS:
                        frontiers[binding.requirement.stream_key] = (
                            await polling.capture_frontier(binding)
                        ).source_time
            except SourceUnavailable as error:
                raise ProviderTransientError("provider_unavailable") from error
            expected = {binding.requirement.stream_key for binding in bindings}
            if set(frontiers) != expected:
                raise SourceContractError("live_frontier_incomplete")
            active = _ActiveRuntime(
                bindings,
                frontiers,
                BinanceRecentSource(rest_clients, clock=self._clock),
                progress,
                self._clock,
                self._live_queue_maxsize,
                pipelines=self._pipelines,
                polling=polling,
            )
            self._active = active
            for binding in bindings:
                await active.report_subscribed(binding)

            task_group = await stack.enter_async_context(asyncio.TaskGroup())
            tasks: list[asyncio.Task[None]] = []
            stack.callback(_cancel_tasks, tasks)
            for market_type, session in source_sessions.items():
                tasks.append(
                    task_group.create_task(
                        active.route_source(session, bindings_by_market[market_type]),
                        name=f"binance-router:{self.provider_id}:{market_type.value}",
                    )
                )
            for binding in bindings:
                if binding.feed_type not in _WEBSOCKET_FEEDS:
                    tasks.append(
                        task_group.create_task(
                            active.poll_source(binding),
                            name=f"binance-poll:{self.provider_id}:{binding.requirement.stream_key}",
                        )
                    )
            for binding in bindings:
                tasks.append(
                    task_group.create_task(
                        active.consume_pipeline(binding, self._pipelines[binding.feed_type]),
                        name=f"binance-pipeline:{binding.requirement.stream_key}",
                    )
                )
            yield active
        except BaseException as error:
            primary_error = error
            raise
        finally:
            self._active = None
            try:
                await stack.aclose()
            except asyncio.CancelledError:
                raise
            except SourceUnavailable as error:
                if primary_error is None:
                    raise ProviderTransientError("provider_unavailable") from error

    async def catch_up(self, frontiers: Mapping[str, datetime], progress: ProgressSink) -> None:
        del progress  # The active wrapper preserves committed progress across failures.
        active = self._active
        if active is None:
            raise SourceContractError("provider_live_session_not_active")
        if dict(frontiers) != dict(active.frontiers):
            raise SourceContractError("catchup_frontier_mismatch")
        failures: list[BaseException] = []

        async def run(binding: StreamBinding) -> None:
            try:
                await self._pipelines[binding.feed_type].catch_up(
                    binding,
                    frontiers[binding.requirement.stream_key],
                    active.recent_source,
                    active.report,
                )
            except asyncio.CancelledError:
                raise
            except (ProviderTransientError, SourceUnavailable, OSError, TimeoutError):
                await active.report_failure(binding, "provider_unavailable")
                if binding.requirement.required_for_ready:
                    failures.append(ProviderTransientError("provider_unavailable"))
            except Exception as error:
                await active.report_failure(binding, "pipeline_error")
                if binding.requirement.required_for_ready:
                    failures.append(error)

        async with asyncio.TaskGroup() as group:
            for binding in active.bindings:
                group.create_task(
                    run(binding), name=f"binance-catchup:{binding.requirement.stream_key}"
                )
        if failures:
            raise failures[0]

    async def _resolve_bindings(self) -> tuple[StreamBinding, ...]:
        bindings: list[StreamBinding] = []
        for definition in self._definitions:
            instrument_id = await self._metadata.resolve_instrument_id(
                self.provider_id, definition.market_type, definition.symbol
            )
            bindings.append(
                StreamBinding(
                    definition.requirement,
                    instrument_id,
                    definition.market_type,
                    definition.symbol,
                    definition.feed_type,
                )
            )
        return tuple(bindings)


class _ActiveRuntime:
    def __init__(
        self,
        bindings: tuple[StreamBinding, ...],
        frontiers: Mapping[str, datetime],
        recent_source: BinanceRecentSource,
        progress: ProgressSink,
        clock: Clock,
        live_queue_maxsize: int,
        *,
        pipelines: Mapping[FeedType, FeedPipeline] | None = None,
        polling: BinancePollingSource | None = None,
    ) -> None:
        self.bindings = bindings
        self._pipelines = pipelines or {}
        self._polling = polling
        self.frontiers = MappingProxyType(dict(frontiers))
        self.recent_source = recent_source
        self._progress = progress
        self._clock = clock
        self._latest: dict[str, StreamProgress] = {}
        self._queues: dict[str, asyncio.Queue[MarketRecord | SuccessfulQuery | _StreamEnd]] = {
            binding.requirement.stream_key: asyncio.Queue(maxsize=live_queue_maxsize)
            for binding in bindings
        }
        self._disabled_streams: set[str] = set()
        self._terminal = asyncio.Event()
        self._failure: BaseException | None = None

    async def wait_closed(self) -> None:
        await self._terminal.wait()
        if self._failure is not None:
            raise self._failure

    @property
    def pending_events(self) -> Mapping[str, int]:
        return MappingProxyType({key: queue.qsize() for key, queue in self._queues.items()})

    async def report(self, stream_key: str, state: StreamProgress) -> None:
        if stream_key in self._disabled_streams and state.phase not in {
            StreamPhase.FAILED,
            StreamPhase.STOPPED,
        }:
            return
        self._latest[stream_key] = state
        await self._progress(stream_key, state)

    async def report_subscribed(self, binding: StreamBinding) -> None:
        frontier = self.frontiers[binding.requirement.stream_key]
        await self.report(
            binding.requirement.stream_key,
            StreamProgress(
                StreamPhase.SUBSCRIBED,
                True,
                False,
                False,
                frontier,
                None,
                None,
                None,
            ),
        )

    async def report_failure(self, binding: StreamBinding, reason_code: str) -> None:
        key = binding.requirement.stream_key
        previous = self._latest.get(key)
        if previous is None:
            previous = StreamProgress(
                StreamPhase.DECLARED, False, False, False, None, None, None, None
            )
        await self.report(
            key,
            replace(
                previous, phase=StreamPhase.FAILED, catchup_complete=False, reason_code=reason_code
            ),
        )

    async def route_source(
        self,
        session: BinanceLiveSession,
        bindings: tuple[StreamBinding, ...],
    ) -> None:
        by_key = {binding.requirement.stream_key: binding for binding in bindings}
        try:
            async for stream_key, record in session.events():
                try:
                    queue = self._queues[stream_key]
                    binding = by_key[stream_key]
                except KeyError:
                    raise SourceContractError("source_contract_error") from None
                if stream_key in self._disabled_streams:
                    continue
                try:
                    queue.put_nowait(record)
                except asyncio.QueueFull:
                    self._disabled_streams.add(stream_key)
                    pipeline = self._pipelines.get(binding.feed_type)
                    record_gap = getattr(pipeline, "record_live_gap", None)
                    if record_gap is not None:
                        await record_gap(
                            binding, self.frontiers[stream_key], "live_buffer_overflow"
                        )
                    await self.report_failure(binding, "live_buffer_overflow")
                    if binding.requirement.required_for_ready:
                        self._set_failure(ProviderTransientError("live_buffer_overflow"))
            await self._source_failed(
                tuple(by_key.values()), "provider_unavailable", retryable=True
            )
        except asyncio.CancelledError:
            raise
        except (ProviderTransientError, SourceUnavailable, OSError, TimeoutError):
            await self._source_failed(
                tuple(by_key.values()), "provider_unavailable", retryable=True
            )
        except Exception as error:
            await self._source_failed(tuple(by_key.values()), "source_contract_error", error=error)
        finally:
            for stream_key in by_key:
                if stream_key not in self._disabled_streams:
                    await self._queues[stream_key].put(_STREAM_END)

    async def poll_source(self, binding: StreamBinding) -> None:
        interval = binding.requirement.poll_seconds
        if interval is None:
            await self._source_failed(
                (binding,),
                "poll_interval_missing",
                error=SourceContractError("poll_interval_missing"),
            )
            return
        try:
            if self._polling is None:
                raise SourceContractError("polling_source_missing")
            async for record in self._polling.events(binding, interval):
                if binding.requirement.stream_key in self._disabled_streams:
                    return
                try:
                    self._queues[binding.requirement.stream_key].put_nowait(record)
                except asyncio.QueueFull:
                    pipeline = self._pipelines.get(binding.feed_type)
                    record_gap = getattr(pipeline, "record_live_gap", None)
                    if record_gap is not None:
                        await record_gap(binding, self._clock(), "live_buffer_overflow")
                    await self.report_failure(binding, "live_buffer_overflow")
                    if binding.requirement.required_for_ready:
                        self._set_failure(ProviderTransientError("live_buffer_overflow"))
                    return
        except asyncio.CancelledError:
            raise
        except (ProviderTransientError, SourceUnavailable, OSError, TimeoutError):
            await self._source_failed((binding,), "provider_unavailable", retryable=True)
        except Exception as error:
            await self._source_failed((binding,), "source_contract_error", error=error)

    async def consume_pipeline(self, binding: StreamBinding, pipeline: FeedPipeline) -> None:
        try:
            await pipeline.consume_live(
                binding, cast(AsyncIterator[MarketRecord], self._events(binding)), self.report
            )
        except asyncio.CancelledError:
            raise
        except (ProviderTransientError, SourceUnavailable, OSError, TimeoutError):
            self._disabled_streams.add(binding.requirement.stream_key)
            await self.report_failure(binding, "provider_unavailable")
            if binding.requirement.required_for_ready:
                self._set_failure(ProviderTransientError("provider_unavailable"))
        except Exception as error:
            self._disabled_streams.add(binding.requirement.stream_key)
            await self.report_failure(binding, "pipeline_error")
            if binding.requirement.required_for_ready:
                self._set_failure(error)

    async def _events(
        self, binding: StreamBinding
    ) -> AsyncIterator[MarketRecord | SuccessfulQuery]:
        queue = self._queues[binding.requirement.stream_key]
        while True:
            item = await queue.get()
            if isinstance(item, _StreamEnd):
                return
            yield item

    async def _source_failed(
        self,
        bindings: tuple[StreamBinding, ...],
        reason_code: str,
        *,
        retryable: bool = False,
        error: BaseException | None = None,
    ) -> None:
        for binding in bindings:
            self._disabled_streams.add(binding.requirement.stream_key)
            await self.report_failure(binding, reason_code)
        if any(binding.requirement.required_for_ready for binding in bindings):
            self._set_failure(
                ProviderTransientError(reason_code)
                if retryable
                else error or RuntimeError(reason_code)
            )

    def _set_failure(self, error: BaseException) -> None:
        if self._failure is None:
            self._failure = error
        self._terminal.set()


def _binding_definitions(
    spec: ProviderSpec, requirements: tuple[StreamRequirement, ...]
) -> tuple[_BindingDefinition, ...]:
    by_key = {item.stream_key: item for item in requirements}
    definitions: list[_BindingDefinition] = []
    for market in spec.markets:
        market_type = MarketType(market.type)
        for symbol in market.symbols:
            for feed_name, feed in market.feeds.items():
                if not feed.enabled:
                    continue
                feed_type = FeedType(feed_name)
                key = build_stream_key(spec.id, market_type, symbol, feed_type)
                definitions.append(
                    _BindingDefinition(by_key[key], market_type, symbol.upper(), feed_type)
                )
    return tuple(sorted(definitions, key=lambda item: item.requirement.stream_key))


def _group_bindings(
    bindings: tuple[StreamBinding, ...],
) -> dict[MarketType, tuple[StreamBinding, ...]]:
    grouped: dict[MarketType, list[StreamBinding]] = {}
    for binding in bindings:
        grouped.setdefault(binding.market_type, []).append(binding)
    return {market: tuple(items) for market, items in grouped.items()}


def _cancel_tasks(tasks: list[asyncio.Task[None]]) -> None:
    for task in tasks:
        task.cancel()


def register_binance(registry: ProviderRegistry, adapter: BinanceAdapter) -> None:
    registry.register(adapter.name, adapter.build_runtime)
