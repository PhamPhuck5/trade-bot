"""Capability and source contracts shared by exchange adapters."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from historian.domain.market import FeedType, MarketRecord, MarketType
from historian.runtime.models import ProviderSpec, RedactedCredentials, StreamRequirement
from historian.runtime.providers import ProviderRuntime


@dataclass(frozen=True, slots=True)
class MarketCapabilities:
    live: frozenset[FeedType]
    recent_backfill: frozenset[FeedType]
    archive: frozenset[FeedType]
    metadata: bool


class RecentSource(Protocol):
    def fetch(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        symbol: str,
        feed_type: FeedType,
        start: datetime,
        end: datetime,
    ) -> AsyncIterator[MarketRecord]: ...


class ExchangeAdapter(Protocol):
    name: str

    def capabilities(self, market_type: MarketType) -> MarketCapabilities: ...

    def expand_requirements(self, spec: ProviderSpec) -> tuple[StreamRequirement, ...]: ...

    def build_runtime(
        self, spec: ProviderSpec, credentials: RedactedCredentials
    ) -> ProviderRuntime: ...


def build_stream_key(
    provider_id: str,
    market_type: MarketType,
    symbol: str,
    feed_type: FeedType,
) -> str:
    return f"{provider_id}:{market_type.value}:{symbol.upper()}:{feed_type.value}"
