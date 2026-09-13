from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from historian.exchanges.errors import SourceUnavailable
from historian.ingestion.repair import RepairScheduler
from historian.repositories.gaps import GapClaim

NOW = datetime(2026, 1, 2, tzinfo=UTC)
GAP_ID = UUID("00000000-0000-0000-0000-000000000001")


def claim(*, attempt_count: int = 1, feed_type: str = "agg_trade") -> GapClaim:
    return GapClaim(
        id=GAP_ID,
        stream_key="binance:spot:BTCUSDT:agg_trade",
        instrument_id=7,
        feed_type=feed_type,
        gap_start=NOW - timedelta(minutes=2),
        gap_end=NOW - timedelta(minutes=1),
        first_sequence=10,
        last_sequence=20,
        attempt_count=attempt_count,
    )


@dataclass
class MemoryGaps:
    claims: tuple[GapClaim, ...]
    resolved: list[tuple[UUID, datetime]] = field(default_factory=list)
    retries: list[tuple[UUID, datetime, str]] = field(default_factory=list)

    async def claim_due(self, now: datetime, limit: int) -> tuple[GapClaim, ...]:
        result, self.claims = self.claims[:limit], self.claims[limit:]
        return result

    async def mark_resolved(self, gap_id: UUID, attempt_count: int, resolved_at: datetime) -> None:
        assert attempt_count > 0
        self.resolved.append((gap_id, resolved_at))

    async def mark_retry(
        self, gap_id: UUID, attempt_count: int, next_attempt_at: datetime, error_code: str
    ) -> None:
        assert attempt_count > 0
        self.retries.append((gap_id, next_attempt_at, error_code))


@pytest.mark.asyncio
async def test_scheduler_resolves_only_after_handler_success() -> None:
    gaps = MemoryGaps((claim(),))
    handler_completed = False

    async def repair(item: GapClaim) -> bool:
        nonlocal handler_completed
        assert gaps.resolved == []
        handler_completed = True
        return True

    processed = await RepairScheduler(gaps, {"agg_trade": repair}).run_once(NOW, 1)

    assert handler_completed is True
    assert processed == 1
    assert gaps.resolved == [(GAP_ID, NOW)]
    assert gaps.retries == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "expected_code"),
    [
        (SourceUnavailable("source_rate_limited"), "source_rate_limited"),
        (RuntimeError("postgresql://user:secret@db SELECT private_payload"), "repair_failed"),
    ],
)
async def test_scheduler_persists_only_stable_failure_codes(
    failure: Exception, expected_code: str
) -> None:
    gaps = MemoryGaps((claim(),))

    async def repair(item: GapClaim) -> bool:
        raise failure

    assert await RepairScheduler(gaps, {"agg_trade": repair}).run_once(NOW, 1) == 1

    assert len(gaps.retries) == 1
    assert gaps.retries[0][0] == GAP_ID
    assert gaps.retries[0][2] == expected_code


@pytest.mark.asyncio
async def test_scheduler_retry_is_exponential_and_capped_at_five_minutes() -> None:
    low = MemoryGaps((claim(attempt_count=1),))
    high = MemoryGaps((claim(attempt_count=100),))

    async def incomplete(item: GapClaim) -> bool:
        return False

    scheduler = RepairScheduler(low, {"agg_trade": incomplete})
    await scheduler.run_once(NOW, 1)
    await RepairScheduler(high, {"agg_trade": incomplete}).run_once(NOW, 1)

    assert low.retries == [(GAP_ID, NOW + timedelta(seconds=1), "repair_incomplete")]
    assert high.retries == [(GAP_ID, NOW + timedelta(minutes=5), "repair_incomplete")]


@pytest.mark.asyncio
async def test_scheduler_missing_handler_is_a_retry_not_raw_key_error() -> None:
    gaps = MemoryGaps((claim(feed_type="funding"),))

    assert await RepairScheduler(gaps, {}).run_once(NOW, 1) == 1

    assert gaps.retries == [(GAP_ID, NOW + timedelta(seconds=1), "repair_handler_not_registered")]


@pytest.mark.asyncio
async def test_scheduler_preserves_cancellation_for_stale_recovery() -> None:
    gaps = MemoryGaps((claim(),))

    async def cancelled(item: GapClaim) -> bool:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await RepairScheduler(gaps, {"agg_trade": cancelled}).run_once(NOW, 1)

    assert gaps.resolved == []
    assert gaps.retries == []
