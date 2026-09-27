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
        self._frontiers = {"fake:spot:BTCUSDT:agg_trade": frontier}
        self.bindings = (binding,)
        self._closed = asyncio.Event()

    @property
    def frontiers(self) -> Mapping[str, datetime]:
        return self._frontiers

    async def wait_closed(self) -> None:
        await self._closed.wait()


class FakeProvider:
    provider_id = "fake_primary"

    def __init__(self, *, transient_failures: int = 0, frontier: datetime = NOW) -> None:
        self.calls: list[str] = []
        self.live_active = False
        self.transient_failures = transient_failures
        self.frontier = frontier
        self.requirements = (
            StreamRequirement("fake:spot:BTCUSDT:agg_trade", "fake_primary", True, 30, 5),
        )

    @asynccontextmanager
    async def live(self, progress: ProgressSink) -> AsyncIterator[LiveSession]:
        from historian.runtime.startup import ProviderTransientError

        self.calls.append("live_enter")
        if self.transient_failures:
            self.transient_failures -= 1
            raise ProviderTransientError("temporary")
        self.live_active = True
        session = FakeLiveSession(
            self.frontier,
            StreamBinding(
                self.requirements[0],
                1,
                MarketType.SPOT,
                "BTCUSDT",
                FeedType.AGG_TRADE,
            ),
        )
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
