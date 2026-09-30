"""Immutable runtime state and provider contracts."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import SecretStr

from historian.domain.lifecycle import DataLifecycleState, RuntimeProfile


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


@dataclass(frozen=True, slots=True)
class HealthCodeCount:
    code: str
    count: int


@dataclass(frozen=True, slots=True)
class RequiredStreamsSnapshot:
    current: int
    total: int


@dataclass(frozen=True, slots=True)
class StreamHealthSnapshot:
    required_current: int = 0
    required_total: int = 0
    optional_current: int = 0
    optional_total: int = 0
    unresolved_gaps: int = 0


@dataclass(frozen=True, slots=True)
class WorkerHealthSnapshot:
    running: int = 0
    retrying: int = 0
    failed: int = 0
    critical_failed: int = 0
    noncritical_failed: int = 0
    archive_failed: int = 0
    export_failed: int = 0


@dataclass(frozen=True, slots=True)
class StorageHealthSnapshot:
    archive_disk_pressure: bool = False
    export_disk_pressure: bool = False
    abandoned_export_directories: int = 0


@dataclass(frozen=True, slots=True)
class StaticSelectionHealthSnapshot:
    selection_key: str
    static_end: datetime
    constrains_common_end: bool
    state: DataLifecycleState


@dataclass(frozen=True, slots=True)
class LifecycleHealthSnapshot:
    runtime_profile: RuntimeProfile
    training_export_profile: str
    raw_trade_collector: Literal["enabled", "intentionally_disabled"]
    static_cutoff_status: Literal["pending", "current", "unavailable"] = "pending"
    evaluation_time: datetime | None = None
    common_static_end: datetime | None = None
    selection_count: int = 0
    selection_static_cutoffs: tuple[StaticSelectionHealthSnapshot, ...] = ()
    daily_archive_grace_seconds: int = 0
    monthly_archive_grace_seconds: int = 0


@dataclass(frozen=True, slots=True)
class OperationalHealthSnapshot:
    readiness: ReadinessSnapshot
    ever_ready: bool
    readiness_blockers: tuple[str, ...]
    stream_issues: tuple[str, ...]
    operational_issues: tuple[str, ...]
    streams: StreamHealthSnapshot
    storage: StorageHealthSnapshot


@dataclass(frozen=True, slots=True)
class ReadinessHealthProjection:
    status: str
    startup_phase: str
    checked_at: datetime
    required_streams: RequiredStreamsSnapshot
    blockers: tuple[HealthCodeCount, ...]


@dataclass(frozen=True, slots=True)
class DataHealthProjection:
    status: str
    checked_at: datetime
    streams: StreamHealthSnapshot
    workers: WorkerHealthSnapshot
    issues: tuple[HealthCodeCount, ...]
    storage: StorageHealthSnapshot
    lifecycle: LifecycleHealthSnapshot
