from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.readiness import ReadinessRegistry

NOW = datetime(2026, 9, 15, tzinfo=UTC)


async def current_registry() -> ReadinessRegistry:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    await registry.register_stream(StreamRequirement("hot", "binance", True, 30, 0))
    await registry.update_stream(
        "hot", StreamProgress(StreamPhase.CURRENT, True, True, True, NOW, NOW, NOW, None)
    )
    await registry.evaluate(NOW)
    return registry


@pytest.mark.parametrize(
    "code", ["archive_disk_pressure", "archive_checksum_mismatch", "statistics_eol_lag"]
)
async def test_cold_failure_is_publicly_visible_without_revoking_hot_ready(code: str) -> None:
    registry = await current_registry()
    await registry.degrade(code, (code, "https://upstream/?token=secret"))
    assert (await registry.evaluate(NOW)).ready is True
    assert registry.data_health().status == "degraded"
    body = registry.data_details()
    assert code in str(body)
    assert "secret" not in str(body)
    await registry.clear_degradation(code)
    assert registry.data_health().status == "healthy"


async def test_unresolved_required_hot_gap_blocks_ready_until_resolved() -> None:
    registry = await current_registry()
    await registry.set_hot_gaps(frozenset({"hot"}))
    assert (await registry.evaluate(NOW)).ready is False
    await registry.set_hot_gaps(frozenset())
    assert (await registry.evaluate(NOW)).ready is True


@pytest.mark.parametrize("field", ["subscribed", "first_valid_persisted", "catchup_complete"])
async def test_hot_readiness_requires_each_committed_evidence(field: str) -> None:
    registry = await current_registry()
    state = StreamProgress(StreamPhase.CURRENT, True, True, True, NOW, NOW, NOW, None)
    await registry.update_stream("hot", replace(state, **{field: False}))
    assert (await registry.evaluate(NOW)).ready is False


async def test_catchup_cannot_claim_current_before_committed_frontier() -> None:
    registry = await current_registry()
    await registry.update_stream(
        "hot",
        StreamProgress(
            StreamPhase.CURRENT, True, True, True, NOW, NOW - timedelta(seconds=1), NOW, None
        ),
    )
    assert (await registry.evaluate(NOW)).ready is False


async def test_feed_health_never_exposes_url_shaped_labels() -> None:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    await registry.register_stream(
        StreamRequirement("https://x/?token=secret", "https://x/?token=secret", False, 30, 0)
    )
    assert "secret" not in str(registry.data_details())
