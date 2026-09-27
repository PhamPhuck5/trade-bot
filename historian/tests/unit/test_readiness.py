from datetime import UTC, datetime, timedelta

import pytest

from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.readiness import ReadinessRegistry

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def progress(*, phase: StreamPhase = StreamPhase.CURRENT, lag: int = 0) -> StreamProgress:
    watermark = NOW - timedelta(seconds=lag)
    return StreamProgress(
        phase=phase,
        subscribed=True,
        first_valid_persisted=True,
        catchup_complete=True,
        source_watermark=watermark,
        committed_watermark=watermark,
        last_success_at=watermark,
        reason_code=None,
    )


@pytest.mark.asyncio
async def test_required_stream_needs_evidence_catchup_freshness_and_stability() -> None:
    registry = ReadinessRegistry(recovery_stable_seconds=10)
    for component in ("database", "schema", "supervisor"):
        await registry.register_component(component, required=True)
        await registry.set_component(component, healthy=True)
    requirement = StreamRequirement("p:spot:BTC:trade", "p", True, 30, 5)
    await registry.register_stream(requirement)

    assert (await registry.evaluate(NOW)).ready is False
    await registry.update_stream(requirement.stream_key, progress())
    assert (await registry.evaluate(NOW)).ready is False
    assert (await registry.evaluate(NOW + timedelta(seconds=10))).ready is True

    stale = NOW + timedelta(seconds=36)
    snapshot = await registry.evaluate(stale)
    assert snapshot.ready is False
    assert "stream_stale:p:spot:BTC:trade" in snapshot.blockers


@pytest.mark.asyncio
async def test_optional_failure_degrades_data_without_blocking_ready() -> None:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    for component in ("database", "schema", "supervisor"):
        await registry.register_component(component, required=True)
        await registry.set_component(component, healthy=True)
    required = StreamRequirement("required", "p", True, 30, 5)
    optional = StreamRequirement("optional", "p", False, 30, 5)
    await registry.register_stream(required)
    await registry.register_stream(optional)
    await registry.update_stream("required", progress())
    await registry.update_stream("optional", progress(phase=StreamPhase.FAILED))

    assert (await registry.evaluate(NOW)).ready is True
    assert registry.data_health().status == "degraded"
    assert registry.snapshot().optional_streams_failed == 1


@pytest.mark.asyncio
async def test_database_loss_revokes_ready_immediately() -> None:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    for component in ("database", "schema", "supervisor"):
        await registry.register_component(component, required=True)
        await registry.set_component(component, healthy=True)
    requirement = StreamRequirement("required", "p", True, 30, 5)
    await registry.register_stream(requirement)
    await registry.update_stream("required", progress())
    assert (await registry.evaluate(NOW)).ready is True

    await registry.set_component("database", healthy=False, reason_code="database_unavailable")
    assert registry.snapshot().ready is False


@pytest.mark.asyncio
async def test_stream_snapshots_are_sorted_and_detached_from_later_updates() -> None:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    second = StreamRequirement("z-stream", "provider-z", False, 30, 5)
    first = StreamRequirement("a-stream", "provider-a", True, 30, 5)
    await registry.register_stream(second)
    await registry.register_stream(first)
    await registry.update_stream(first.stream_key, progress())

    before = await registry.stream_snapshots()
    await registry.update_stream(first.stream_key, progress(phase=StreamPhase.FAILED))
    after = await registry.stream_snapshots()

    assert [item.stream_key for item in before] == ["a-stream", "z-stream"]
    assert before[0].progress.phase is StreamPhase.CURRENT
    assert after[0].progress.phase is StreamPhase.FAILED
    assert before is not after
