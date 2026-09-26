"""Immutable runtime state and provider contracts."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from pydantic import SecretStr


class StartupPhase(StrEnum):
    MIGRATING = "migrating"
    INITIALIZING = "initializing"
    CONNECTING = "connecting"
    CATCHING_UP = "catching_up"
    READY = "ready"
    DEGRADED = "degraded"
    STOPPING = "stopping"
    FAILED = "failed"


class StreamPhase(StrEnum):
    DECLARED = "declared"
    CONNECTING = "connecting"
    SUBSCRIBED = "subscribed"
    CATCHING_UP = "catching_up"
    CURRENT = "current"
    STALE = "stale"
    FAILED = "failed"
    STOPPED = "stopped"


@dataclass(frozen=True, slots=True)
class StreamRequirement:
    stream_key: str
    provider_id: str
    required_for_ready: bool
    max_lag_seconds: int
    disconnect_grace_seconds: int
    poll_seconds: int | None = None


@dataclass(frozen=True, slots=True)
class FeedSpec:
    enabled: bool
    required_for_ready: bool
    max_lag_seconds: int | None
    poll_seconds: int | None


@dataclass(frozen=True, slots=True)
class MarketSpec:
    type: str
    symbols: tuple[str, ...]
    feeds: Mapping[str, FeedSpec]


@dataclass(frozen=True, slots=True)
class ProviderSpec:
    id: str
    adapter: str
    enabled: bool
    required_for_ready: bool
    environment: str
    markets: tuple[MarketSpec, ...]
    disconnect_grace_seconds: int
    credential_env: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class RedactedCredentials:
    values: Mapping[str, SecretStr]


@dataclass(frozen=True, slots=True)
class StreamProgress:
    phase: StreamPhase
    subscribed: bool
    first_valid_persisted: bool
    catchup_complete: bool
    source_watermark: datetime | None
    committed_watermark: datetime | None
    last_success_at: datetime | None
    reason_code: str | None


@dataclass(frozen=True, slots=True)
class ReadinessSnapshot:
    ready: bool
    startup_phase: StartupPhase
    checked_at: datetime
    blockers: tuple[str, ...]
    required_streams_current: int
    required_streams_total: int
    optional_streams_failed: int


@dataclass(frozen=True, slots=True)
class DataHealthSnapshot:
    status: str
    optional_streams_failed: int
    stream_count: int
