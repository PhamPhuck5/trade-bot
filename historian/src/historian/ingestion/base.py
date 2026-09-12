"""Feed-pipeline contracts and explicit handler registration."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from historian.domain.market import FeedType, MarketRecord, MarketType
from historian.exchanges.base import RecentSource
from historian.exchanges.errors import ProviderConfigError
from historian.runtime.models import StreamRequirement
from historian.runtime.providers import ProgressSink


@dataclass(frozen=True, slots=True)
class StreamBinding:
    requirement: StreamRequirement
    instrument_id: int
    market_type: MarketType
    symbol: str
    feed_type: FeedType


class FeedPipeline(Protocol):
    @property
    def feed_type(self) -> FeedType: ...

    async def consume_live(
        self,
        binding: StreamBinding,
        events: AsyncIterator[MarketRecord],
        progress: ProgressSink,
    ) -> None: ...

    async def catch_up(
        self,
        binding: StreamBinding,
        frontier: datetime,
        source: RecentSource,
        progress: ProgressSink,
    ) -> None: ...


class FeedPipelineRegistry:
    def __init__(self) -> None:
        self._pipelines: dict[FeedType, FeedPipeline] = {}

    def register(self, pipeline: FeedPipeline) -> None:
        if pipeline.feed_type in self._pipelines:
            raise ProviderConfigError("duplicate_feed_pipeline")
        self._pipelines[pipeline.feed_type] = pipeline

    def require(self, feed_type: FeedType) -> FeedPipeline:
        try:
            return self._pipelines[feed_type]
        except KeyError:
            raise ProviderConfigError("feed_pipeline_not_registered") from None
