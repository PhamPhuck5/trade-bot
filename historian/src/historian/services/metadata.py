"""Provider metadata cache/bootstrap orchestration."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime
from typing import Protocol

from historian.domain.market import InstrumentSnapshot, MarketType
from historian.repositories.instruments import CurrentInstrument, MetadataApplyResult
from historian.runtime.models import ProviderSpec

logger = logging.getLogger(__name__)


class MetadataRepositoryPort(Protocol):
    async def apply(
        self, snapshot: InstrumentSnapshot, observed_at: datetime
    ) -> MetadataApplyResult: ...

    async def load_current(self, exchange: str) -> tuple[InstrumentSnapshot, ...]: ...

    async def load_current_with_ids(self, exchange: str) -> tuple[CurrentInstrument, ...]: ...


class MetadataSource(Protocol):
    async def fetch_instruments(self) -> tuple[InstrumentSnapshot, ...]: ...


DegradedReporter = Callable[[str, str], Awaitable[None]]


class MetadataServiceError(RuntimeError):
    """A stable service error which does not expose provider payloads."""


class MetadataService:
    def __init__(
        self,
        repository: MetadataRepositoryPort,
        providers: Mapping[str, ProviderSpec],
        sources: Mapping[str, MetadataSource],
        *,
        degraded: DegradedReporter | None = None,
    ) -> None:
        self._repository = repository
        self._providers = dict(providers)
        self._sources = dict(sources)
        self._degraded = degraded
        self._instrument_ids: dict[tuple[str, MarketType, str], int] = {}

    async def load_cached(self, provider_id: str) -> tuple[InstrumentSnapshot, ...]:
        spec = self._provider(provider_id)
        load_with_ids = getattr(self._repository, "load_current_with_ids", None)
        if load_with_ids is None:
            return await self._repository.load_current(spec.adapter)
        records = await load_with_ids(spec.adapter)
        self._cache_records(spec.id, records)
        return tuple(record.snapshot for record in records)

    async def resolve_instrument_id(
        self, provider_id: str, market_type: MarketType, symbol: str
    ) -> int:
        self._provider(provider_id)
        key = (provider_id, market_type, symbol.upper())
        try:
            return self._instrument_ids[key]
        except KeyError:
            raise MetadataServiceError("metadata_instrument_not_cached") from None

    async def refresh_provider(
        self, provider_id: str, observed_at: datetime
    ) -> tuple[MetadataApplyResult, ...]:
        spec = self._provider(provider_id)
        try:
            source = self._sources[provider_id]
        except KeyError:
            raise MetadataServiceError("metadata_source_not_configured") from None
        snapshots = await source.fetch_instruments()
        selected, missing = enforce_allowlist(spec, snapshots)
        results_list: list[MetadataApplyResult] = []
        for item in selected:
            result = await self._repository.apply(item, observed_at)
            results_list.append(result)
            self._instrument_ids[(provider_id, item.market_type, item.exchange_symbol.upper())] = (
                result.instrument_id
            )
        results = tuple(results_list)
        if missing:
            logger.warning(
                "configured instrument metadata is missing",
                extra={
                    "event": "metadata_refresh_degraded",
                    "provider_id": provider_id,
                    "reason_code": "metadata_allowlist_missing",
                    "missing_count": len(missing),
                },
            )
            if self._degraded is not None:
                await self._degraded(provider_id, "metadata_allowlist_missing")
        return results

    def _cache_records(self, provider_id: str, records: tuple[CurrentInstrument, ...]) -> None:
        for record in records:
            snapshot = record.snapshot
            self._instrument_ids[
                (provider_id, snapshot.market_type, snapshot.exchange_symbol.upper())
            ] = record.instrument_id

    def _provider(self, provider_id: str) -> ProviderSpec:
        try:
            return self._providers[provider_id]
        except KeyError:
            raise MetadataServiceError("unknown_provider") from None


def enforce_allowlist(
    spec: ProviderSpec,
    snapshots: tuple[InstrumentSnapshot, ...],
) -> tuple[tuple[InstrumentSnapshot, ...], tuple[tuple[MarketType, str], ...]]:
    by_key: dict[tuple[MarketType, str], InstrumentSnapshot] = {}
    for item in snapshots:
        if item.exchange != spec.adapter:
            raise MetadataServiceError("metadata_source_exchange_mismatch")
        key = (item.market_type, item.exchange_symbol.upper())
        if key in by_key:
            raise MetadataServiceError("duplicate_metadata_instrument")
        by_key[key] = item

    selected: list[InstrumentSnapshot] = []
    missing: list[tuple[MarketType, str]] = []
    for market in spec.markets:
        try:
            market_type = MarketType(market.type)
        except ValueError:
            raise MetadataServiceError("unsupported_market") from None
        for configured_symbol in market.symbols:
            key = (market_type, configured_symbol.upper())
            selected_item = by_key.get(key)
            if selected_item is None:
                missing.append(key)
            else:
                selected.append(selected_item)
    return tuple(selected), tuple(missing)
