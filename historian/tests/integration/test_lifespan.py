"""Phase-07 hot readiness and data-health behavior."""

from datetime import UTC, datetime, timedelta

import pytest

from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.readiness import ReadinessRegistry


@pytest.mark.asyncio
async def test_required_hot_gap_and_poll_staleness_revoke_readiness() -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    readiness = ReadinessRegistry(recovery_stable_seconds=0)
    await readiness.register_stream(StreamRequirement("candle", "binance", True, 120, 30))
    await readiness.register_stream(StreamRequirement("funding", "binance", True, 300, 30, 300))
    await readiness.register_stream(StreamRequirement("open_interest", "binance", True, 60, 30, 60))
    await readiness.register_stream(StreamRequirement("optional", "binance", False, 60, 30))
    current = StreamProgress(StreamPhase.CURRENT, True, True, True, now, now, now, None)
    for key in ("candle", "funding", "open_interest"):
        await readiness.update_stream(key, current)
    assert (await readiness.evaluate(now)).ready

    await readiness.set_hot_gaps(frozenset({"candle"}))
    assert not (await readiness.evaluate(now)).ready
    await readiness.set_hot_gaps(frozenset())
    assert (await readiness.evaluate(now)).ready

    await readiness.update_stream(
        "optional",
        StreamProgress(
            StreamPhase.FAILED, False, False, False, None, None, None, "provider_unavailable"
        ),
    )
    assert (await readiness.evaluate(now)).ready
    assert readiness.data_health().status == "degraded"

    await readiness.degrade("archive_bootstrap_pending", ("archive_bootstrap_pending",))
    assert (await readiness.evaluate(now)).ready
    assert not (await readiness.evaluate(now + timedelta(seconds=91))).ready
