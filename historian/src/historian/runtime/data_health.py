"""Public health uses known diagnostic codes, never exception or upstream text."""

import re
from collections import Counter
from datetime import timedelta
from typing import Literal

from historian.domain.lifecycle import RuntimeProfile, StaticCutoffSnapshot, StaticPolicy
from historian.runtime.models import (
    DataHealthProjection,
    HealthCodeCount,
    LifecycleHealthSnapshot,
    OperationalHealthSnapshot,
    ReadinessHealthProjection,
    RequiredStreamsSnapshot,
    StartupPhase,
    StaticSelectionHealthSnapshot,
    WorkerHealthSnapshot,
)

SAFE_CODES = frozenset(
    {
        "worker_archive_failed",
        "worker_archive_plan_failed",
        "worker_reconciliation_failed",
        "worker_raw_retention_failed",
        "worker_statistics_eol_failed",
        "worker_data_health_failed",
        "worker_metadata_failed",
        "worker_export_failed",
        "worker_export_cleanup_failed",
        "export_job_failed",
        "export_storage_unavailable",
        "range_not_finalized",
        "range_not_retained",
        "export_worker_cancelled",
        "archive_bootstrap_pending",
        "archive_disk_pressure",
        "archive_checksum_mismatch",
        "archive_size_limit",
        "archive_missing",
        "archive_not_yet_published",
        "archive_processing_interrupted",
        "archive_checksum_http_error",
        "archive_http_error",
        "archive_invalid_schema",
        "archive_invalid_row",
        "archive_invalid_zip",
        "archive_processing_failed",
        "statistics_eol_lag",
        "statistics_rebuild_waiting_namespaces",
        "raw_retention_blocked",
        "archive_not_completed",
        "archive_not_complete",
        "statistics_not_final",
        "minute_statistics_not_final",
        "unresolved_gap",
        "worker_failed",
        "database_unavailable",
        "provider_unavailable",
        "provider_connecting",
        "provider_session_closed",
        "pipeline_error",
        "agg_trade_identity_conflict",
        "agg_trade_sequence_gap",
        "recent_history_unavailable",
        "runtime_stopping",
    }
)


def safe_code(value: str) -> str:
    return value if value in SAFE_CODES else "diagnostic_redacted"


def safe_label(value: str) -> str:
    return value if re.fullmatch(r"[A-Za-z0-9_:.-]{1,200}", value) else "label_redacted"


_STARTUP_PHASES = {
    StartupPhase.MIGRATING: "migrating",
    StartupPhase.INITIALIZING: "initializing",
    StartupPhase.CONNECTING: "catching_up",
    StartupPhase.CATCHING_UP: "catching_up",
    StartupPhase.READY: "serving",
    StartupPhase.DEGRADED: "catching_up",
    StartupPhase.STOPPING: "stopping",
    StartupPhase.FAILED: "failed",
}

_READINESS_CODES = frozenset(
    {
        "required_stream_not_subscribed",
        "required_stream_has_no_persisted_data",
        "required_stream_catching_up",
        "required_stream_hot_gap",
        "required_stream_stale",
        "required_stream_failed",
        "database_unavailable",
        "schema_unavailable",
        "mcp_unavailable",
        "supervisor_unavailable",
        "critical_worker_failed",
    }
)

_OPERATIONAL_CODES = {
    "archive_bootstrap_pending": "archive_bootstrap_incomplete",
    "archive_not_complete": "archive_reconciliation_incomplete",
    "archive_not_completed": "archive_reconciliation_incomplete",
    "unresolved_gap": "historical_gap_unresolved",
    "raw_retention_blocked": "raw_retention_blocked",
    "statistics_eol_lag": "statistics_retention_blocked",
    "archive_disk_pressure": "archive_disk_pressure",
    "worker_metadata_failed": "noncritical_worker_failed",
}


def project_readiness(snapshot: OperationalHealthSnapshot) -> ReadinessHealthProjection:
    blockers = Counter(_readiness_code(code) for code in snapshot.readiness_blockers)
    return ReadinessHealthProjection(
        status="ready" if snapshot.readiness.ready else "not_ready",
        startup_phase=_STARTUP_PHASES[snapshot.readiness.startup_phase],
        checked_at=snapshot.readiness.checked_at,
        required_streams=RequiredStreamsSnapshot(
            current=snapshot.streams.required_current,
            total=snapshot.streams.required_total,
        ),
        blockers=_counts(blockers),
    )


def project_data_health(
    snapshot: OperationalHealthSnapshot,
    workers: WorkerHealthSnapshot | None = None,
    lifecycle: LifecycleHealthSnapshot | None = None,
) -> DataHealthProjection:
    worker_health = workers or WorkerHealthSnapshot()
    lifecycle_health = lifecycle or default_lifecycle_health()
    issues: Counter[str] = Counter()
    if not snapshot.ever_ready:
        issues["startup_in_progress"] += 1
    else:
        issues.update(snapshot.stream_issues)

    for code in snapshot.operational_issues:
        if code != "export_job_failed":
            issues[_OPERATIONAL_CODES.get(code, "internal_operational_issue")] += 1

    if snapshot.streams.unresolved_gaps:
        issues["historical_gap_unresolved"] += snapshot.streams.unresolved_gaps
    if snapshot.storage.archive_disk_pressure:
        issues["archive_disk_pressure"] += 1
    if snapshot.storage.export_disk_pressure:
        issues["export_disk_pressure"] += 1
    if snapshot.storage.abandoned_export_directories:
        issues["abandoned_export_staging"] += snapshot.storage.abandoned_export_directories

    worker_severity = {
        "critical_worker_failed": worker_health.critical_failed,
        "noncritical_worker_failed": worker_health.noncritical_failed,
        "archive_worker_failed": worker_health.archive_failed,
        "export_worker_failed": worker_health.export_failed,
    }
    for code, count in worker_severity.items():
        if count > 0:
            issues[code] += count
    if lifecycle_health.static_cutoff_status == "unavailable":
        issues["static_cutoff_unavailable"] += 1

    fatal_worker = any(
        count > 0
        for count in (
            worker_health.critical_failed,
            worker_health.archive_failed,
            worker_health.export_failed,
        )
    )
    failed = fatal_worker or (snapshot.ever_ready and not snapshot.readiness.ready)
    status = "failed" if failed else "degraded" if issues else "healthy"
    return DataHealthProjection(
        status=status,
        checked_at=snapshot.readiness.checked_at,
        streams=snapshot.streams,
        workers=worker_health,
        issues=_counts(issues),
        storage=snapshot.storage,
        lifecycle=lifecycle_health,
    )


def default_lifecycle_health(
    runtime_profile: RuntimeProfile = RuntimeProfile.NORMAL,
    *,
    raw_trade_collector: Literal["enabled", "intentionally_disabled"] = "enabled",
    static_cutoff_status: Literal["pending", "unavailable"] = "pending",
    policy: StaticPolicy | None = None,
) -> LifecycleHealthSnapshot:
    return LifecycleHealthSnapshot(
        runtime_profile=runtime_profile,
        training_export_profile="training_full_v1",
        raw_trade_collector=raw_trade_collector,
        static_cutoff_status=static_cutoff_status,
        daily_archive_grace_seconds=(
            _seconds(policy.daily_archive_grace) if policy is not None else 0
        ),
        monthly_archive_grace_seconds=(
            _seconds(policy.monthly_archive_grace) if policy is not None else 0
        ),
    )


def project_lifecycle_health(
    runtime_profile: RuntimeProfile,
    snapshot: StaticCutoffSnapshot,
    *,
    raw_trade_collector: Literal["enabled", "intentionally_disabled"],
    policy: StaticPolicy,
) -> LifecycleHealthSnapshot:
    return LifecycleHealthSnapshot(
        runtime_profile=runtime_profile,
        training_export_profile="training_full_v1",
        raw_trade_collector=raw_trade_collector,
        static_cutoff_status="current",
        evaluation_time=snapshot.evaluation_time,
        common_static_end=snapshot.common_static_end,
        selection_count=len(snapshot.by_selection),
        selection_static_cutoffs=tuple(
            StaticSelectionHealthSnapshot(
                selection_key=item.selection_key,
                static_end=item.static_end,
                constrains_common_end=item.constrains_common_end,
                state=item.state,
            )
            for item in snapshot.by_selection
        ),
        daily_archive_grace_seconds=_seconds(policy.daily_archive_grace),
        monthly_archive_grace_seconds=_seconds(policy.monthly_archive_grace),
    )


def _readiness_code(code: str) -> str:
    if code in _READINESS_CODES:
        return code
    component_codes = {
        "component_unhealthy:database": "database_unavailable",
        "component_unhealthy:schema": "schema_unavailable",
        "component_unhealthy:mcp_runtime": "mcp_unavailable",
        "component_unhealthy:supervisor": "supervisor_unavailable",
    }
    return component_codes.get(code, "internal_readiness_blocker")


def _counts(values: Counter[str]) -> tuple[HealthCodeCount, ...]:
    return tuple(
        HealthCodeCount(code=code, count=count)
        for code, count in sorted(values.items())
        if count > 0
    )


def _seconds(value: timedelta) -> int:
    return int(value.total_seconds())
