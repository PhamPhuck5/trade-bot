import asyncio
from dataclasses import asdict
from datetime import UTC, datetime, timedelta

import pytest

from tests.e2e.fake_runtime import (
    HARD_COUNTER_NAMES,
    LOCKED_CANDLE_UPDATES,
    LOCKED_FUNDING_SETTLEMENTS,
    LOCKED_OPEN_INTEREST_OBSERVATIONS,
    LOCKED_UNIQUE_TRADES,
    CounterSnapshot,
    FakeRuntimeControlState,
    ManualClock,
)

START = datetime(2026, 1, 1, tzinfo=UTC)


def test_manual_clock_advances_and_reset_restores_initial_instant() -> None:
    clock = ManualClock(START)

    assert clock.advance(90) == START + timedelta(seconds=90)
    assert clock.now() == START + timedelta(seconds=90)
    assert clock.reset() == START
    with pytest.raises(ValueError, match="nonnegative"):
        clock.advance(-1)


@pytest.mark.asyncio
async def test_workload_ids_and_replays_are_deterministic_across_reset() -> None:
    runtime = FakeRuntimeControlState(clock=ManualClock(START), seed=0xA10)

    first = await runtime.emit_ids(4)
    await runtime.reset()
    second = await runtime.emit_ids(4)

    assert first == second
    assert len(first) == len(set(first)) == 4


def test_frontier_capture_is_sorted_immutable_and_uses_manual_clock() -> None:
    clock = ManualClock(START)
    runtime = FakeRuntimeControlState(clock=clock, seed=1)
    clock.advance(15)

    frontiers = runtime.capture_frontiers(("stream-b", "stream-a"))

    assert tuple(frontiers) == ("stream-a", "stream-b")
    assert tuple(frontiers.values()) == (clock.now(), clock.now())
    with pytest.raises(TypeError):
        frontiers["stream-c"] = clock.now()  # type: ignore[index]


@pytest.mark.asyncio
async def test_disconnect_blocks_emission_until_reconnect_then_replays_boundary() -> None:
    runtime = FakeRuntimeControlState(clock=ManualClock(START), seed=7, replay_boundary=2)
    initial = await runtime.emit_ids(3)
    await runtime.disconnect()
    blocked = asyncio.create_task(runtime.emit_ids(2))
    await asyncio.sleep(0)

    assert not blocked.done()
    await runtime.reconnect()

    assert await blocked == (*initial[-2:], initial[-1] + 1, initial[-1] + 2)


@pytest.mark.asyncio
async def test_replay_preserves_full_trade_identity_and_locked_unique_budget() -> None:
    runtime = FakeRuntimeControlState(clock=ManualClock(START), seed=7, replay_boundary=2)
    boundary_id = 7 << 32
    boundary_time = START - timedelta(microseconds=1)
    runtime.prime_trade_boundary(boundary_id, boundary_time)

    initial = await runtime.emit_ids(3)
    initial_identities = tuple((item, runtime.trade_instant(item)) for item in initial)
    await runtime.disconnect()
    await runtime.reconnect()
    replayed = await runtime.emit_ids(2)

    assert (
        tuple((item, runtime.trade_instant(item)) for item in replayed[:2])
        == (initial_identities[-2:])
    )
    assert runtime.unique_trade_count == 6
    assert runtime.locked_trade_remainder == LOCKED_UNIQUE_TRADES - 6


def test_locked_workload_budget_is_frozen() -> None:
    assert (
        LOCKED_UNIQUE_TRADES,
        LOCKED_CANDLE_UPDATES,
        LOCKED_FUNDING_SETTLEMENTS,
        LOCKED_OPEN_INTEREST_OBSERVATIONS,
    ) == (10_000, 2_000, 4, 20)


def test_trade_repair_advances_one_sequence_at_a_new_frontier() -> None:
    runtime = FakeRuntimeControlState(clock=ManualClock(START), seed=7)
    base = 7 << 32
    runtime.prime_trade_boundary(base, START)

    repaired = runtime.trade_repair_identity(START + timedelta(seconds=6))

    assert repaired == (base + 1, START + timedelta(seconds=6))
    assert runtime.trade_repair_identity(START + timedelta(seconds=6)) == repaired
    assert runtime.unique_trade_count == 2


@pytest.mark.asyncio
async def test_pause_blocks_emission_until_resume_without_reconnect_replay() -> None:
    runtime = FakeRuntimeControlState(clock=ManualClock(START), seed=11)
    await runtime.pause()
    blocked = asyncio.create_task(runtime.emit_ids(1))
    await asyncio.sleep(0)

    assert not blocked.done()
    await runtime.resume()

    assert len(await blocked) == 1


def test_all_hard_counters_are_bounded_and_reset() -> None:
    limits = CounterSnapshot(10, 20, 30, 40, 5, 6)
    runtime = FakeRuntimeControlState(clock=ManualClock(START), seed=1, limits=limits)

    for name, limit in asdict(limits).items():
        runtime.set_counter(name, limit)
    assert tuple(asdict(runtime.counters)) == HARD_COUNTER_NAMES
    assert runtime.counters == limits

    with pytest.raises(ValueError, match="counter_limit_exceeded"):
        runtime.set_counter("live_buffer_items", 11)
    with pytest.raises(ValueError, match="unknown_counter"):
        runtime.set_counter("rss", 1)

    runtime.reset_counters()
    assert runtime.counters == CounterSnapshot()
