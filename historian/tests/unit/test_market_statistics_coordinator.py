import weakref
from contextlib import asynccontextmanager
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from historian.domain.market import Candle, FeedType, MarketType, OpenInterestSample
from historian.domain.statistics import CoverageState, DurationCode, NamespaceWrite, bucket_for
from historian.ingestion.tasks.statistics import MarketStatisticsCoordinator
from historian.repositories.statistics import StatisticsRepository
from historian.statistics.candles import NamespaceBuildContext, build_candle_namespace
from historian.statistics.sparse import build_open_interest_namespace

START = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.mark.asyncio
async def test_historical_recompute_releases_committed_minute_writes() -> None:
    class TracedWrite(NamespaceWrite):
        pass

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
    references = []
    peak = 0
    persisted = 0

    async def build(namespace, instrument_id, market, bucket, version, *args):
        nonlocal peak
        value = build_candle_namespace(
            NamespaceBuildContext(
                1, bucket, 1, bucket.end, START, None, ("source-gap",), False, True
            ),
            (),
        )
        traced = TracedWrite(*(getattr(value, field.name) for field in fields(value)))
        references.append(weakref.ref(traced))
        peak = max(peak, sum(ref() is not None for ref in references))
        return traced

    async def persist(connection, write, **kwargs):
        nonlocal persisted
        persisted += 1

    coordinator._build = build
    statistics.replace_namespace = persist
    changed = await coordinator.recompute_exact_range(
        1,
        START,
        START + timedelta(days=1),
        frozenset({"candles"}),
        1,
        _rebuild_duration=DurationCode.PT1M,
    )
    assert changed == persisted == 1440
    assert peak <= 2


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
