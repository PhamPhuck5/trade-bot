from datetime import UTC, datetime, timedelta

import pytest

from historian.runtime import data_health, models
from historian.runtime.models import (
    StartupPhase,
    StreamPhase,
    StreamProgress,
    StreamRequirement,
)
from historian.runtime.readiness import ReadinessRegistry

NOW = datetime(2026, 9, 20, tzinfo=UTC)


def progress(phase: StreamPhase = StreamPhase.CURRENT) -> StreamProgress:
    current = phase is StreamPhase.CURRENT
    return StreamProgress(
        phase=phase,
        subscribed=True,
        first_valid_persisted=current,
        catchup_complete=current,
        source_watermark=NOW,
        committed_watermark=NOW,
        last_success_at=NOW,
        reason_code=None,
    )


async def registry_with_components() -> ReadinessRegistry:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    for name in ("database", "schema", "mcp_runtime", "supervisor"):
        await registry.register_component(name, required=True)
        await registry.set_component(name, healthy=True)
    return registry


async def projections(
    registry: ReadinessRegistry,
    workers: object | None = None,
) -> tuple[object, object]:
    snapshot = await registry.operational_snapshot()  # type: ignore[attr-defined]
    ready = data_health.project_readiness(snapshot)  # type: ignore[attr-defined]
    data = data_health.project_data_health(snapshot, workers)  # type: ignore[attr-defined]
    return ready, data


@pytest.mark.asyncio
async def test_startup_projection_is_degraded_and_groups_sorted_public_blockers() -> None:
    registry = await registry_with_components()
    for key in ("provider-a:spot:BTCUSDT:agg_trade", "provider-b:spot:ETHUSDT:candle"):
        await registry.register_stream(StreamRequirement(key, "private-provider", True, 30, 5))
    await registry.set_component(
        "custom-secret-component",
        healthy=False,
        reason_code="secret-provider-error",
    )
    await registry.evaluate(NOW)

    ready, data = await projections(registry)

    assert ready.status == "not_ready"
    assert ready.startup_phase == "catching_up"
    assert [(item.code, item.count) for item in ready.blockers] == [
        ("internal_readiness_blocker", 1),
        ("required_stream_not_subscribed", 2),
    ]
    assert data.status == "degraded"
    assert [(item.code, item.count) for item in data.issues] == [("startup_in_progress", 1)]


@pytest.mark.asyncio
async def test_required_stream_evidence_maps_to_specific_blockers() -> None:
    registry = await registry_with_components()
    cases = (
        (
            "not-subscribed",
            StreamProgress(StreamPhase.DECLARED, False, False, False, None, None, None, None),
            "required_stream_not_subscribed",
        ),
        (
            "no-data",
            StreamProgress(StreamPhase.SUBSCRIBED, True, False, False, None, None, None, None),
            "required_stream_has_no_persisted_data",
        ),
        (
            "catchup",
            StreamProgress(StreamPhase.CATCHING_UP, True, True, False, NOW, NOW, NOW, None),
            "required_stream_catching_up",
        ),
    )
    for key, state, _expected in cases:
        await registry.register_stream(StreamRequirement(key, "provider", True, 30, 5))
        await registry.update_stream(key, state)
    await registry.evaluate(NOW)

    ready, _data = await projections(registry)

    assert [(item.code, item.count) for item in ready.blockers] == [
        ("required_stream_catching_up", 1),
        ("required_stream_has_no_persisted_data", 1),
        ("required_stream_not_subscribed", 1),
    ]


@pytest.mark.asyncio
async def test_optional_failure_degrades_data_without_revoking_readiness() -> None:
    registry = await registry_with_components()
    required = StreamRequirement("required", "provider", True, 30, 5)
    optional = StreamRequirement("optional", "provider", False, 30, 5)
    await registry.register_stream(required)
    await registry.register_stream(optional)
    await registry.update_stream(required.stream_key, progress())
    await registry.update_stream(optional.stream_key, progress(StreamPhase.FAILED))
    await registry.evaluate(NOW)

    ready, data = await projections(registry)

    assert ready.status == "ready"
    assert data.status == "degraded"
    assert data.streams.optional_current == 0
    assert data.streams.optional_total == 1
    assert [(item.code, item.count) for item in data.issues] == [("optional_stream_failed", 1)]


@pytest.mark.asyncio
async def test_optional_current_stream_that_ages_out_is_reported_stale() -> None:
    registry = await registry_with_components()
    required = StreamRequirement("required", "provider", True, 3_600, 5)
    optional = StreamRequirement("optional", "provider", False, 30, 5)
    await registry.register_stream(required)
    await registry.register_stream(optional)
    await registry.update_stream(required.stream_key, progress())
    await registry.update_stream(optional.stream_key, progress())
    await registry.evaluate(NOW)

    snapshot = await registry.operational_snapshot()
    assert snapshot.streams.optional_current == 1

    await registry.evaluate(NOW + timedelta(seconds=36))
    ready, data = await projections(registry)

    assert ready.status == "ready"
    assert data.status == "degraded"
    assert data.streams.optional_current == 0
    assert [(item.code, item.count) for item in data.issues] == [("optional_stream_stale", 1)]


@pytest.mark.parametrize(
    ("internal_code", "public_code"),
    [
        ("archive_bootstrap_pending", "archive_bootstrap_incomplete"),
        ("archive_not_complete", "archive_reconciliation_incomplete"),
        ("unresolved_gap", "historical_gap_unresolved"),
        ("raw_retention_blocked", "raw_retention_blocked"),
        ("statistics_eol_lag", "statistics_retention_blocked"),
        ("archive_disk_pressure", "archive_disk_pressure"),
        ("worker_metadata_failed", "noncritical_worker_failed"),
        ("unknown-private-code", "internal_operational_issue"),
    ],
)
@pytest.mark.asyncio
async def test_internal_issue_codes_map_to_closed_public_allowlist(
    internal_code: str,
    public_code: str,
) -> None:
    registry = await registry_with_components()
    await registry.degrade(internal_code, (internal_code,))
    await registry.evaluate(NOW)

    _ready, data = await projections(registry)

    assert data.status == "degraded"
    assert [(item.code, item.count) for item in data.issues] == [(public_code, 1)]


@pytest.mark.asyncio
async def test_bad_export_job_does_not_change_aggregate_data_health() -> None:
    registry = await registry_with_components()
    await registry.degrade("export_job_failed", ("range_not_finalized",))
    await registry.evaluate(NOW)

    _ready, data = await projections(registry)

    assert data.status == "healthy"
    assert data.issues == ()


@pytest.mark.parametrize(
    ("phase", "public_issue"),
    [
        (StreamPhase.STALE, "required_stream_stale"),
        (StreamPhase.FAILED, "required_stream_failed"),
    ],
)
@pytest.mark.asyncio
async def test_required_stream_regression_after_first_ready_fails_data_health(
    phase: StreamPhase,
    public_issue: str,
) -> None:
    registry = await registry_with_components()
    requirement = StreamRequirement("required", "provider", True, 30, 5)
    await registry.register_stream(requirement)
    await registry.update_stream(requirement.stream_key, progress())
    assert (await registry.evaluate(NOW)).ready
    await registry.update_stream(requirement.stream_key, progress(phase))
    await registry.evaluate(NOW + timedelta(seconds=1))

    ready, data = await projections(registry)

    assert ready.status == "not_ready"
    assert data.status == "failed"
    assert [(item.code, item.count) for item in data.issues] == [(public_issue, 1)]


@pytest.mark.asyncio
async def test_required_component_loss_after_first_ready_fails_data_health() -> None:
    registry = await registry_with_components()
    requirement = StreamRequirement("required", "provider", True, 30, 5)
    await registry.register_stream(requirement)
    await registry.update_stream(requirement.stream_key, progress())
    assert (await registry.evaluate(NOW)).ready
    await registry.set_component("database", healthy=False, reason_code="database_unavailable")
    await registry.evaluate(NOW)

    ready, data = await projections(registry)

    assert [(item.code, item.count) for item in ready.blockers] == [("database_unavailable", 1)]
    assert data.status == "failed"


@pytest.mark.parametrize(
    ("worker_fields", "status", "issue"),
    [
        ({"critical_failed": 1}, "failed", "critical_worker_failed"),
        ({"noncritical_failed": 1}, "degraded", "noncritical_worker_failed"),
        ({"archive_failed": 1}, "failed", "archive_worker_failed"),
        ({"export_failed": 1}, "failed", "export_worker_failed"),
    ],
)
@pytest.mark.asyncio
async def test_worker_failure_severity_matrix(
    worker_fields: dict[str, int],
    status: str,
    issue: str,
) -> None:
    registry = await registry_with_components()
    await registry.evaluate(NOW)
    workers = models.WorkerHealthSnapshot(running=7, retrying=0, failed=1, **worker_fields)

    _ready, data = await projections(registry, workers)

    assert data.status == status
    assert [(item.code, item.count) for item in data.issues] == [(issue, 1)]


@pytest.mark.asyncio
async def test_storage_projection_is_bounded_and_contains_no_source_details() -> None:
    registry = await registry_with_components()
    await registry.set_storage_details(
        {
            "gaps": [{"reason_code": "unresolved_gap", "count": 3}],
            "archive_disk_pressure": True,
            "export_disk_pressure": True,
            "abandoned_export_directories": 2,
            "path": "C:/secret/export",
            "provider_id": "private-provider",
        }
    )
    await registry.evaluate(NOW)

    _ready, data = await projections(registry)

    assert data.streams.unresolved_gaps == 3
    assert data.storage.archive_disk_pressure is True
    assert data.storage.export_disk_pressure is True
    assert data.storage.abandoned_export_directories == 2
    assert [(item.code, item.count) for item in data.issues] == [
        ("abandoned_export_staging", 2),
        ("archive_disk_pressure", 1),
        ("export_disk_pressure", 1),
        ("historical_gap_unresolved", 3),
    ]


@pytest.mark.asyncio
async def test_storage_projection_accepts_runtime_owner_shape() -> None:
    registry = await registry_with_components()
    await registry.set_storage_details(
        {
            "gaps": [
                {"reason_code": "provider_disconnect", "count": 2},
                {"reason_code": "agg_trade_discontinuity", "count": 3},
            ],
            "archive": [{"status": "failed", "reason_code": "archive_disk_pressure", "count": 1}],
            "eol": [],
            "eol_pending_rows": 0,
        }
    )
    await registry.evaluate(NOW)

    _ready, data = await projections(registry)

    assert data.streams.unresolved_gaps == 5
    assert data.storage.archive_disk_pressure is True


@pytest.mark.asyncio
async def test_public_startup_phase_is_a_stable_closed_enum() -> None:
    registry = await registry_with_components()
    expected = {
        StartupPhase.MIGRATING: "migrating",
        StartupPhase.INITIALIZING: "initializing",
        StartupPhase.CONNECTING: "catching_up",
        StartupPhase.CATCHING_UP: "catching_up",
        StartupPhase.READY: "serving",
        StartupPhase.DEGRADED: "catching_up",
        StartupPhase.STOPPING: "stopping",
        StartupPhase.FAILED: "failed",
    }
    for phase, public in expected.items():
        await registry.set_startup_phase(phase)
        ready, _data = await projections(registry)
        assert ready.startup_phase == public
