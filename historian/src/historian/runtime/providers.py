"""Strict provider configuration and adapter registry."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError

from historian.exchanges.errors import ProviderConfigError
from historian.runtime.models import (
    FeedSpec,
    MarketSpec,
    ProviderSpec,
    RedactedCredentials,
    StreamProgress,
    StreamRequirement,
)

if TYPE_CHECKING:
    from historian.ingestion.base import StreamBinding

ProgressSink = Callable[[str, StreamProgress], Awaitable[None]]
_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_POLLING_FEEDS = frozenset({"funding", "open_interest"})


class ProviderTransientError(RuntimeError):
    """A provider condition which should retry without terminating the process."""


class LiveSession(Protocol):
    @property
    def bindings(self) -> tuple[StreamBinding, ...]: ...

    @property
    def frontiers(self) -> Mapping[str, datetime]: ...

    async def wait_closed(self) -> None: ...


class ProviderRuntime(Protocol):
    @property
    def provider_id(self) -> str: ...

    @property
    def requirements(self) -> tuple[StreamRequirement, ...]: ...

    async def resolve_bindings(self) -> tuple[StreamBinding, ...]: ...

    def live(self, progress: ProgressSink) -> AbstractAsyncContextManager[LiveSession]: ...

    async def catch_up(self, frontiers: Mapping[str, datetime], progress: ProgressSink) -> None: ...


ProviderFactory = Callable[[ProviderSpec, RedactedCredentials], ProviderRuntime]


class _FeedDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool
    required_for_ready: bool
    max_lag_seconds: int | None = Field(default=None, gt=0)
    poll_seconds: int | None = Field(default=None, gt=0)


class _MarketDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: str = Field(min_length=1)
    symbols: list[str] = Field(min_length=1)
    feeds: dict[str, _FeedDocument] = Field(min_length=1)


class _ProviderDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1)
    adapter: str = Field(min_length=1)
    enabled: bool
    required_for_ready: bool
    environment: str = Field(min_length=1)
    disconnect_grace_seconds: int = Field(gt=0)
    credential_env: dict[str, str]
    markets: list[_MarketDocument] = Field(min_length=1)


class _RootDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    config_version: int
    api_only: bool = False
    providers: list[_ProviderDocument] = Field(min_length=1)


@dataclass(frozen=True, slots=True)
class ProviderConfiguration:
    providers: tuple[ProviderSpec, ...]
    credentials: Mapping[str, RedactedCredentials]
    api_only: bool = False


def _fail(code: str) -> None:
    raise ProviderConfigError(code)


def load_provider_configuration(
    path: Path, *, environ: Mapping[str, str] | None = None
) -> ProviderConfiguration:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise ProviderConfigError("invalid_provider_config") from error
    if not isinstance(raw, dict) or raw.get("config_version") != 1:
        _fail("unsupported_config_version")
    try:
        document = _RootDocument.model_validate(raw)
    except ValidationError as error:
        raise ProviderConfigError("invalid_provider_config") from error

    ids = [provider.id for provider in document.providers]
    if len(ids) != len(set(ids)):
        _fail("duplicate_provider_id")
    if not document.api_only and not any(provider.enabled for provider in document.providers):
        _fail("no_enabled_provider")
    if document.api_only and any(provider.enabled for provider in document.providers):
        _fail("api_only_provider_enabled")

    environment = os.environ if environ is None else environ
    specs: list[ProviderSpec] = []
    credential_sets: dict[str, RedactedCredentials] = {}
    for provider in document.providers:
        market_types = [market.type for market in provider.markets]
        if len(market_types) != len(set(market_types)):
            _fail("duplicate_market_type")
        markets: list[MarketSpec] = []
        for market in provider.markets:
            if len(market.symbols) != len(set(market.symbols)):
                _fail("duplicate_symbol")
            if not all(symbol.strip() for symbol in market.symbols):
                _fail("invalid_provider_config")
            if not any(feed.enabled for feed in market.feeds.values()):
                _fail("no_enabled_feed")
            feeds: dict[str, FeedSpec] = {}
            for name, feed in market.feeds.items():
                if feed.enabled and feed.max_lag_seconds is None:
                    _fail("max_lag_seconds_required")
                if feed.enabled and name in _POLLING_FEEDS and feed.poll_seconds is None:
                    _fail("poll_seconds_required")
                if name not in _POLLING_FEEDS and feed.poll_seconds is not None:
                    _fail("poll_seconds_not_allowed")
                feeds[name] = FeedSpec(**feed.model_dump())
            markets.append(MarketSpec(market.type, tuple(market.symbols), feeds))

        secrets: dict[str, SecretStr] = {}
        for logical_name, variable_name in provider.credential_env.items():
            if not _ENV_NAME.fullmatch(variable_name):
                _fail("invalid_credential_env_name")
            value = environment.get(variable_name)
            if value is None or not value:
                _fail("missing_provider_credential")
            secrets[logical_name] = SecretStr(str(value))
        credential_sets[provider.id] = RedactedCredentials(secrets)
        specs.append(
            ProviderSpec(
                id=provider.id,
                adapter=provider.adapter,
                enabled=provider.enabled,
                required_for_ready=provider.required_for_ready,
                environment=provider.environment,
                markets=tuple(markets),
                disconnect_grace_seconds=provider.disconnect_grace_seconds,
                credential_env=dict(provider.credential_env),
            )
        )
    return ProviderConfiguration(tuple(specs), credential_sets, document.api_only)


class ProviderRegistry:
    def __init__(self) -> None:
        self._factories: dict[str, ProviderFactory] = {}

    def register(self, adapter: str, factory: ProviderFactory) -> None:
        if adapter in self._factories:
            raise ProviderConfigError("duplicate_provider_adapter")
        self._factories[adapter] = factory

    def build_all(
        self,
        specs: tuple[ProviderSpec, ...],
        credentials: Mapping[str, RedactedCredentials],
    ) -> tuple[ProviderRuntime, ...]:
        runtimes: list[ProviderRuntime] = []
        for spec in specs:
            if not spec.enabled:
                continue
            factory = self._factories.get(spec.adapter)
            if factory is None:
                raise ProviderConfigError(f"unknown_provider_adapter:{spec.adapter}")
            runtimes.append(factory(spec, credentials[spec.id]))
        return tuple(runtimes)
