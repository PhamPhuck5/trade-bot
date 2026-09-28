from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from historian.domain.market import FeedType, MarketType
from historian.ingestion.base import StreamBinding
from historian.runtime.models import (
    StreamPhase,
    StreamProgress,
    StreamRequirement,
)
from historian.runtime.providers import LiveSession, ProgressSink

NOW = datetime(2026, 1, 1, tzinfo=UTC)


class FakeLiveSession:
    def __init__(self, frontier: datetime, binding: StreamBinding) -> None:
        self._frontiers = {binding.requirement.stream_key: frontier}
        self.bindings = (binding,)
        self._closed = asyncio.Event()

    @property
    def frontiers(self) -> Mapping[str, datetime]:
        return self._frontiers

    async def wait_closed(self) -> None:
        await self._closed.wait()


class FakeProvider:
    provider_id = "fake_primary"

    def __init__(
        self,
        *,
        transient_failures: int = 0,
        frontier: datetime = NOW,
        provider_id: str = "fake_primary",
        feed_type: FeedType = FeedType.AGG_TRADE,
        required_for_ready: bool = True,
        live_unavailable: bool = False,
        instrument_id: int = 1,
    ) -> None:
        self.provider_id = provider_id
        self.calls: list[str] = []
        self.live_active = False
        self.transient_failures = transient_failures
        self.frontier = frontier
        self.live_unavailable = live_unavailable
        stream_key = (
            "fake:spot:BTCUSDT:agg_trade"
            if provider_id == "fake_primary" and feed_type is FeedType.AGG_TRADE
            else f"{provider_id}:spot:BTCUSDT:{feed_type.value}"
        )
        self.requirements = (StreamRequirement(stream_key, provider_id, required_for_ready, 30, 5),)
        self.binding = StreamBinding(
            self.requirements[0],
            instrument_id,
            MarketType.SPOT,
            "BTCUSDT",
            feed_type,
        )

    async def resolve_bindings(self) -> tuple[StreamBinding, ...]:
        return (self.binding,)

    @asynccontextmanager
    async def live(self, progress: ProgressSink) -> AsyncIterator[LiveSession]:
        from historian.runtime.startup import ProviderTransientError

        self.calls.append("live_enter")
        if self.live_unavailable:
            raise ProviderTransientError("temporary")
        if self.transient_failures:
            self.transient_failures -= 1
            raise ProviderTransientError("temporary")
        self.live_active = True
        session = FakeLiveSession(self.frontier, self.binding)
        await progress(
            self.requirements[0].stream_key,
            StreamProgress(
                StreamPhase.SUBSCRIBED,
                True,
                False,
                False,
                self.frontier,
                None,
                None,
                None,
            ),
        )
        try:
            yield session
        finally:
            self.live_active = False
            self.calls.append("live_exit")

    async def catch_up(self, frontiers: Mapping[str, datetime], progress: ProgressSink) -> None:
        assert self.live_active
        self.calls.append("catch_up")
        frontier = frontiers[self.requirements[0].stream_key]
        await progress(
            self.requirements[0].stream_key,
            StreamProgress(
                StreamPhase.CURRENT,
                True,
                True,
                True,
                frontier,
                frontier,
                frontier,
                None,
            ),
        )
