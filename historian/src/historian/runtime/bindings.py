"""Atomic publication of provider-resolved stream bindings."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator, Mapping
from types import MappingProxyType

from historian.ingestion.base import StreamBinding


class ResolvedBindingCatalog(Mapping[str, StreamBinding]):
    """Expose no partial state, then publish one immutable complete snapshot."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._expected: dict[str, frozenset[str]] | None = None
        self._by_provider: dict[str, tuple[StreamBinding, ...]] = {}
        self._snapshot: Mapping[str, StreamBinding] = MappingProxyType({})

    async def configure(self, expected: Mapping[str, frozenset[str]]) -> None:
        normalized = {provider: frozenset(keys) for provider, keys in expected.items()}
        all_keys = [key for keys in normalized.values() for key in keys]
        if len(all_keys) != len(set(all_keys)):
            raise ValueError("resolved_binding_stream_key_duplicate")
        async with self._lock:
            if self._expected is not None:
                if self._expected != normalized:
                    raise ValueError("resolved_binding_catalog_reconfigured")
                return
            self._expected = normalized
            if not normalized:
                self._snapshot = MappingProxyType({})

    async def publish(self, provider_id: str, bindings: tuple[StreamBinding, ...]) -> None:
        ordered = tuple(sorted(bindings, key=lambda item: item.requirement.stream_key))
        keys = frozenset(item.requirement.stream_key for item in ordered)
        if len(keys) != len(ordered):
            raise ValueError("resolved_binding_stream_key_duplicate")
        async with self._lock:
            if self._expected is None:
                raise ValueError("resolved_binding_catalog_not_configured")
            if self._expected.get(provider_id) != keys:
                raise ValueError("resolved_binding_provider_mismatch")
            previous = self._by_provider.get(provider_id)
            if previous is not None:
                if previous != ordered:
                    raise ValueError("resolved_binding_snapshot_changed")
                return
            self._by_provider[provider_id] = ordered
            if set(self._by_provider) != set(self._expected):
                return
            all_bindings = sorted(
                (
                    binding
                    for provider_bindings in self._by_provider.values()
                    for binding in provider_bindings
                ),
                key=lambda binding: binding.requirement.stream_key,
            )
            complete = {binding.requirement.stream_key: binding for binding in all_bindings}
            self._snapshot = MappingProxyType(complete)

    def snapshot(self) -> Mapping[str, StreamBinding]:
        return self._snapshot

    def __getitem__(self, key: str) -> StreamBinding:
        return self._snapshot[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._snapshot)

    def __len__(self) -> int:
        return len(self._snapshot)
