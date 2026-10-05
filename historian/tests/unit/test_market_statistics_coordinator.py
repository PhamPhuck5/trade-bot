import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from historian.domain.market import Candle, FeedType, MarketType, OpenInterestSample
from historian.domain.statistics import CoverageState, DurationCode, NamespaceWrite, bucket_for
from historian.ingestion.tasks.statistics import MarketStatisticsCoordinator
from historian.repositories.statistics import StatisticsRepository
from historian.statistics.candles import NamespaceBuildContext, build_candle_namespace
from historian.statistics.dirty import (
    StatisticsDirtyRange,
    add_dirty_range,
    append_dirty_range,
    read_dirty_ranges,
)
from historian.statistics.sparse import build_open_interest_namespace

START = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize("feed", [FeedType.FUNDING, FeedType.OPEN_INTEREST])
@pytest.mark.parametrize("has_later_observation", [False, True])
@pytest.mark.parametrize("concurrent_append", [False, True])
@pytest.mark.parametrize("offset_minutes", [0, 2])
@pytest.mark.asyncio
async def test_sparse_dirty_replay_bounds_actual_work_and_preserves_propagation_tail(
    feed,
    has_later_observation,
    concurrent_append,
    offset_minutes,
) -> None:
    start = START + timedelta(minutes=offset_minutes)
    original_end = start + timedelta(minutes=1)
    now = START + timedelta(days=277)
    later = START + timedelta(days=90)
    propagated_end = (
        later + (timedelta(minutes=5) if feed is FeedType.OPEN_INTEREST else timedelta())
        if has_later_observation
        else now
    )
    payload = add_dirty_range(
        {"statistics_dirty_generation": 1, "unrelated": "keep"}, start, original_end
    )

    class Connection:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchrow(self, *args):
            return {"instrument_id": 1, "feed_type": feed.value, "checkpoint": json.dumps(payload)}

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield Connection()

    coordinator = MarketStatisticsCoordinator(
        Pool(),
        StatisticsRepository(),
        bootstrap_start=START,
        enabled_feeds={},
        dirty_replay_duration=DurationCode.PT1M,
    )
    calls = []
    appended = False

    async def replay(instrument_id, replay_start, replay_end, namespaces, version, **kwargs):
        nonlocal payload, appended
        calls.append((replay_start, replay_end))
        assert kwargs["_rebuild_duration"] is DurationCode.PT1M
        if concurrent_append and not appended:
            payload = append_dirty_range(payload, start, original_end)
            appended = True
        return 1

    async def read_later(instrument_id, read_start, read_end):
        if has_later_observation and read_start <= later < read_end:
            return (SimpleNamespace(funding_time=later, sample_time=later),)
        return ()

    async def load_for_update(*args):
        return SimpleNamespace(token=SimpleNamespace(checkpoint=payload))

    async def replace_payload(connection, stream_key, token, updated):
        nonlocal payload
        payload = updated
        return True

    coordinator.recompute_exact_range = replay
    coordinator._funding.read_range = read_later
    coordinator._oi.read_range = read_later
    coordinator._checkpoints.load_for_update = load_for_update
    coordinator._checkpoints.replace_payload_if_position_unchanged = replace_payload

    assert await coordinator.recompute_dirty_stream("test:sparse", now) == 1
    assert calls == [
        (
            START if feed is FeedType.OPEN_INTEREST else start,
            (START if feed is FeedType.OPEN_INTEREST else start) + timedelta(days=7),
        )
    ]
    expected = [StatisticsDirtyRange(calls[0][1], propagated_end)]
    if concurrent_append:
        expected.insert(0, StatisticsDirtyRange(start, original_end))
    assert read_dirty_ranges(payload) == tuple(expected)
    assert payload["unrelated"] == "keep"
    if concurrent_append:
        assert payload["statistics_dirty_generation"] == 2

    # Drain the durable tail: every actual call is bounded, starts advance, and
    # propagation through the distant observation (or closed frontier) is not lost.
    for _ in range(50):
        if not read_dirty_ranges(payload):
            break
        await coordinator.recompute_dirty_stream("test:sparse", now)
    assert not read_dirty_ranges(payload)
    assert all(end - begin <= timedelta(days=7) for begin, end in calls)
    assert calls[-1][1] >= propagated_end
    assert all(
        right[0] > left[0]
        for left, right in zip(calls, calls[1:], strict=False)
        if left != calls[0] or not concurrent_append
    )


@pytest.mark.asyncio
async def test_historical_recompute_batches_pt1m_writes() -> None:
    class Connection:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchrow(self, *args):
            return {
                "market_type": "usd_m_perpetual",
                "exchange_symbol": "BTCUSDT",
                "onboard_time": START,
                "delivery_time": None,
            }

        async def fetchval(self, *args):
            return None

        async def fetch(self, *args):
            return ()

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield Connection()

    statistics = StatisticsRepository()
    coordinator = MarketStatisticsCoordinator(
        Pool(),
        statistics,
        bootstrap_start=START,
        enabled_feeds={},
    )

    async def read_closed_range(*args):
        return ()

    async def latest_closed_before(*args):
        return None

    batch_sizes: list[int] = []

    async def commit_batch(writes: list[NamespaceWrite]) -> int:
        batch_sizes.append(len(writes))
        return len(writes)

    coordinator._candles.read_closed_range = read_closed_range
    coordinator._candles.latest_closed_before = latest_closed_before
    coordinator._commit_namespace_batch = commit_batch
    changed = await coordinator.recompute_exact_range(
        1,
        START,
        START + timedelta(days=2),
        frozenset({"candles"}),
        1,
        _rebuild_duration=DurationCode.PT1M,
    )
    assert changed == 2880
    assert batch_sizes == [1500, 1380]


class _Connection:
    def __init__(self, frontier: datetime) -> None:
        self.frontier = frontier

    async def fetch(self, *args: object) -> tuple[object, ...]:
        return ()

    async def fetchval(self, *args: object) -> datetime:
        return self.frontier


class _Pool:
    def __init__(self, frontier: datetime) -> None:
        self.connection = _Connection(frontier)

    @asynccontextmanager
    async def acquire(self):
        yield self.connection


def _sample(minute: int, value: str, source: str, priority: int) -> OpenInterestSample:
    at = START + timedelta(minutes=minute)
    return OpenInterestSample(
        1,
        300 if source == "historical_rest" else 60,
        at,
        Decimal(value),
        None,
        source,
        priority,
        at,
    )


def _coordinator(frontier: datetime) -> MarketStatisticsCoordinator:
    return MarketStatisticsCoordinator(
        _Pool(frontier),  # type: ignore[arg-type]
        StatisticsRepository(),
        bootstrap_start=START,
        enabled_feeds={
            ("test", MarketType.USD_M_PERPETUAL, "BTCUSDT"): frozenset({FeedType.OPEN_INTEREST})
        },
    )


@pytest.mark.asyncio
async def test_closed_oi_slot_terminalizes_all_five_minutes_from_durable_frontier() -> None:
    coordinator = _coordinator(START + timedelta(minutes=5))

    async def read_range(*args: object):
        return ()

    async def latest_before(*args: object):
        return None

    coordinator._oi.read_range = read_range  # type: ignore[method-assign]
    coordinator._oi.latest_before = latest_before  # type: ignore[method-assign]
    writes = [
        await coordinator._build(
            "open_interest",
            1,
            MarketType.USD_M_PERPETUAL,
            bucket_for(DurationCode.PT1M, START + timedelta(minutes=minute)),
            1,
            START,
            None,
            "BTCUSDT",
        )
        for minute in range(6)
    ]

    assert all(write.coverage.terminal for write in writes[:5])
    assert all(write.coverage.state is CoverageState.SPARSE for write in writes[:5])
    assert all(write.source_cutoff == START + timedelta(minutes=5) for write in writes[:5])
    assert writes[5].coverage.state is CoverageState.PROVISIONAL


@pytest.mark.asyncio
async def test_oi_asof_carries_canonical_prior_slot_winner() -> None:
    coordinator = _coordinator(START + timedelta(minutes=10))
    winner = _sample(0, "200", "historical_rest", 20)
    loser = _sample(4, "100", "current_poll", 10)

    async def read_range(_instrument: int, start: datetime, end: datetime):
        return (winner, loser) if start == START and end == START + timedelta(minutes=5) else ()

    async def latest_before(*args: object):
        return loser

    coordinator._oi.read_range = read_range  # type: ignore[method-assign]
    coordinator._oi.latest_before = latest_before  # type: ignore[method-assign]
    write = await coordinator._build(
        "open_interest",
        1,
        MarketType.USD_M_PERPETUAL,
        bucket_for(DurationCode.PT1M, START + timedelta(minutes=5)),
        1,
        START,
        None,
        "BTCUSDT",
    )

    assert write.features.last_value_asof_end == Decimal("200")
    assert write.features.last_time_asof_end == winner.sample_time


@pytest.mark.asyncio
async def test_oi_hour_fold_counts_complete_slots_and_matches_direct_coverage() -> None:
    coordinator = _coordinator(START + timedelta(hours=1))
    hour = bucket_for(DurationCode.PT1H, START)
    selected = tuple(_sample(minute, "100", "historical_rest", 20) for minute in range(0, 60, 5))
    computed = {}
    for minute in range(60):
        minute_bucket = bucket_for(DurationCode.PT1M, START + timedelta(minutes=minute))
        rows = tuple(
            item for item in selected if minute_bucket.start <= item.sample_time < minute_bucket.end
        )
        computed[("open_interest", DurationCode.PT1M, minute_bucket.start)] = (
            build_open_interest_namespace(
                NamespaceBuildContext(1, minute_bucket, 1, hour.end, START, None, (), False, True),
                rows,
                None,
                raw_input_count=len(rows),
            )
        )

    async def load_children(*args: object, **kwargs: object):
        return ()

    coordinator._statistics.load_namespace_children = load_children  # type: ignore[method-assign]
    folded = await coordinator._fold_parent("open_interest", 1, hour, 1, computed)
    direct = build_open_interest_namespace(
        NamespaceBuildContext(1, hour, 1, hour.end, START, None, (), False, True),
        selected,
        None,
        raw_input_count=len(selected),
    )

    assert folded is not None
    assert folded.features == direct.features
    assert folded.coverage.expected_count == direct.coverage.expected_count == 12
    assert folded.coverage.state is direct.coverage.state is CoverageState.COMPLETE
    assert folded.coverage.field_availability == direct.coverage.field_availability


@pytest.mark.asyncio
async def test_candle_hour_fold_nullable_mask_matches_aggregate() -> None:
    coordinator = _coordinator(START + timedelta(hours=1))
    hour = bucket_for(DurationCode.PT1H, START)
    computed = {}
    candles = []
    for minute in range(60):
        at = START + timedelta(minutes=minute)
        candle = Candle(
            1,
            60,
            at,
            at + timedelta(minutes=1, microseconds=-1),
            Decimal("100"),
            Decimal("101"),
            Decimal("99"),
            Decimal("100"),
            Decimal("1"),
            None if minute == 1 else Decimal("100"),
            1,
            Decimal("1"),
            Decimal("100"),
            True,
            "exchange_archive",
            20,
            hour.end,
        )
        candles.append(candle)
        minute_bucket = bucket_for(DurationCode.PT1M, at)
        computed[("candles", DurationCode.PT1M, at)] = build_candle_namespace(
            NamespaceBuildContext(
                1, minute_bucket, 1, minute_bucket.end, START, None, (), False, True
            ),
            (candle,),
        )

    async def load_children(*args: object, **kwargs: object):
        return ()

    coordinator._statistics.load_namespace_children = load_children  # type: ignore[method-assign]
    folded = await coordinator._fold_parent("candles", 1, hour, 1, computed)
    direct = build_candle_namespace(
        NamespaceBuildContext(1, hour, 1, hour.end, START, None, (), False, True),
        candles,
    )

    assert folded is not None
    assert folded.features == direct.features
    assert folded.coverage.field_availability == direct.coverage.field_availability
    assert folded.coverage.field_availability["quote_volume"] is False
