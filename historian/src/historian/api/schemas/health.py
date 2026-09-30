"""Strict, versioned public health response models."""

from datetime import datetime
from typing import Literal

from historian.domain.lifecycle import DataLifecycleState, RuntimeProfile
from historian.services.serialization import PublicModel


class PublicHealthCount(PublicModel):
    code: str
    count: int


class PublicRequiredStreams(PublicModel):
    current: int
    total: int


class PublicStreamHealth(PublicModel):
    required_current: int
    required_total: int
    optional_current: int
    optional_total: int
    unresolved_gaps: int


class PublicWorkerHealth(PublicModel):
    running: int
    retrying: int
    failed: int


class PublicStorageHealth(PublicModel):
    archive_disk_pressure: bool
    export_disk_pressure: bool
    abandoned_export_directories: int


class PublicStaticSelectionHealth(PublicModel):
    static_end: datetime
    constrains_common_end: bool
    state: DataLifecycleState


class PublicLifecycleHealth(PublicModel):
    runtime_profile: RuntimeProfile
    training_export_profile: str
    raw_trade_collector: Literal["enabled", "intentionally_disabled"]
    static_cutoff_status: Literal["pending", "current", "unavailable"]
    evaluation_time: datetime | None
    common_static_end: datetime | None
    selection_count: int
    selection_static_cutoffs: tuple[PublicStaticSelectionHealth, ...]
    daily_archive_grace_seconds: int
    monthly_archive_grace_seconds: int


class PublicLiveness(PublicModel):
    version: Literal[1] = 1
    status: Literal["alive"] = "alive"


class PublicReadiness(PublicModel):
    version: Literal[1] = 1
    status: Literal["ready", "not_ready"]
    startup_phase: Literal[
        "migrating",
        "initializing",
        "catching_up",
        "serving",
        "stopping",
        "failed",
    ]
    checked_at: datetime
    required_streams: PublicRequiredStreams
    blockers: tuple[PublicHealthCount, ...]


class PublicDataHealth(PublicModel):
    version: Literal[1] = 1
    status: Literal["healthy", "degraded", "failed"]
    checked_at: datetime
    streams: PublicStreamHealth
    workers: PublicWorkerHealth
    issues: tuple[PublicHealthCount, ...]
    storage: PublicStorageHealth
    lifecycle: PublicLifecycleHealth
