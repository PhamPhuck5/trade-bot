"""Live-first provider startup and retry coordination."""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable
from datetime import UTC, datetime

from historian.runtime.bindings import ResolvedBindingCatalog
from historian.runtime.models import StartupPhase, StreamPhase, StreamProgress
from historian.runtime.providers import ProviderRuntime, ProviderTransientError
from historian.runtime.readiness import ReadinessRegistry

logger = logging.getLogger(__name__)


class StartupCoordinator:
    def __init__(
        self,
        providers: tuple[ProviderRuntime, ...],
        readiness: ReadinessRegistry,
        *,
        retry_initial_seconds: float,
        retry_max_seconds: float,
        progress_log_interval_seconds: float = 5,
        clock: Callable[[], datetime] | None = None,
        jitter: Callable[[], float] | None = None,
        binding_catalog: ResolvedBindingCatalog | None = None,
    ) -> None:
        self._providers = providers
        self._readiness = readiness
        self._retry_initial = retry_initial_seconds
        self._retry_max = retry_max_seconds
        self._clock = clock or (lambda: datetime.now(UTC))
        self._jitter = jitter or random.random
        self._progress_log_interval = progress_log_interval_seconds
        self._last_progress_log: dict[tuple[str, str], datetime] = {}
        self._last_phase: dict[str, StreamPhase] = {}
        self._first_data_logged: set[str] = set()
        self._binding_catalog = binding_catalog

    async def run(self) -> None:
        for provider in self._providers:
            for requirement in provider.requirements:
                await self._readiness.register_stream(requirement)
        if self._binding_catalog is not None:
            for provider in self._providers:
                await self._binding_catalog.publish(
                    provider.provider_id, await provider.resolve_bindings()
                )
        await self._readiness.set_startup_phase(StartupPhase.CONNECTING)
        await self._readiness.evaluate(self._clock())
        if not self._providers:
            while not self._readiness.snapshot().ready:
                await asyncio.sleep(1)
                await self._readiness.evaluate(self._clock())
            return
        async with asyncio.TaskGroup() as group:
            group.create_task(self._watch_readiness(), name="readiness-watchdog")
            for provider in self._providers:
                group.create_task(
                    self._run_provider(provider),
                    name=f"provider:{provider.provider_id}",
                )

    async def _watch_readiness(self) -> None:
        while True:
            await asyncio.sleep(1)
            await self._readiness.evaluate(self._clock())

    async def _run_provider(self, provider: ProviderRuntime) -> None:
        attempt = 0
        while True:
            try:
                await self._mark_provider(provider, StreamPhase.CONNECTING, "provider_connecting")
                async with provider.live(self._progress) as session:
                    if self._binding_catalog is not None:
                        await self._binding_catalog.publish(provider.provider_id, session.bindings)
                    await self._readiness.set_startup_phase(StartupPhase.CATCHING_UP)
                    logger.info(
                        "provider catch-up started",
                        extra={
                            "event": "provider_catchup_started",
                            "provider_id": provider.provider_id,
                        },
                    )
                    for stream_key, frontier in sorted(session.frontiers.items()):
                        logger.info(
                            "provider catch-up frontier captured",
                            extra={
                                "event": "provider_catchup_frontier",
                                "provider_id": provider.provider_id,
                                "stream_key": stream_key,
                                "frontier_time": frontier,
                            },
                        )
                    await provider.catch_up(session.frontiers, self._progress)
                    attempt = 0
                    await session.wait_closed()
                    await self._mark_provider(
                        provider, StreamPhase.STALE, "provider_session_closed"
                    )
            except asyncio.CancelledError:
                raise
            except (ProviderTransientError, OSError, TimeoutError):
                await self._mark_provider(provider, StreamPhase.FAILED, "provider_unavailable")
                delay = min(self._retry_initial * (2**attempt), self._retry_max)
                delay += delay * min(max(self._jitter(), 0.0), 1.0) * 0.2
                attempt += 1
                logger.warning(
                    "provider retry scheduled",
                    extra={
                        "event": "provider_retry_scheduled",
                        "provider_id": provider.provider_id,
                        "attempt": attempt,
                        "reason_code": "provider_unavailable",
                    },
                )
                await asyncio.sleep(delay)

    async def _mark_provider(
        self, provider: ProviderRuntime, phase: StreamPhase, reason: str
    ) -> None:
        for requirement in provider.requirements:
            await self._progress(
                requirement.stream_key,
                StreamProgress(phase, False, False, False, None, None, None, reason),
            )

    async def _progress(self, stream_key: str, progress: StreamProgress) -> None:
        was_ready = self._readiness.snapshot().ready
        await self._readiness.update_stream(stream_key, progress)
        snapshot = await self._readiness.evaluate(self._clock())
        event = {
            StreamPhase.CONNECTING: "provider_connecting",
            StreamPhase.SUBSCRIBED: "provider_subscribed",
            StreamPhase.CATCHING_UP: "provider_catchup_progress",
            StreamPhase.CURRENT: "provider_catchup_completed",
        }.get(progress.phase)
        state_change = self._last_phase.get(stream_key) is not progress.phase
        self._last_phase[stream_key] = progress.phase
        if event is not None and self._should_log(stream_key, event, state_change):
            logger.info(
                "provider progress",
                extra={
                    "event": event,
                    "stream_key": stream_key,
                    "frontier_time": progress.source_watermark,
                    "checkpoint_time": progress.committed_watermark,
                    "reason_code": progress.reason_code,
                },
            )
        if progress.first_valid_persisted and stream_key not in self._first_data_logged:
            first_data_event = "provider_first_data_persisted"
            self._first_data_logged.add(stream_key)
            logger.info(
                "provider first data persisted",
                extra={"event": first_data_event, "stream_key": stream_key},
            )
        if snapshot.ready != was_ready:
            logger.info(
                "readiness changed",
                extra={
                    "event": "readiness_changed",
                    "startup_phase": snapshot.startup_phase.value,
                    "reason_code": snapshot.blockers[0] if snapshot.blockers else None,
                },
            )

    def _should_log(self, stream_key: str, event: str, state_change: bool) -> bool:
        key = (stream_key, event)
        now = self._clock()
        previous = self._last_progress_log.get(key)
        if state_change or previous is None:
            self._last_progress_log[key] = now
            return True
        if (now - previous).total_seconds() >= self._progress_log_interval:
            self._last_progress_log[key] = now
            return True
        return False
