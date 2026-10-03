from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Literal, cast

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.market import (
    Candle,
    FeedType,
    FundingSettlement,
    InstrumentSnapshot,
    MarketType,
    OpenInterestSample,
)
from historian.domain.statistics import (
    AsOfAvailability,
    Bucket,
    CandleFeatures,
    CoverageState,
    DurationCode,
    FundingFeatures,
    NamespaceCoverage,
    NamespaceWrite,
    OpenInterestFeatures,
    TradeCoverage,
    TradeFeatures,
    TradeNamespaceWrite,
    bucket_for,
)
from historian.ingestion.tasks.statistics import NAMESPACES, MarketStatisticsCoordinator
from historian.repositories.candles import CandleBatchWriter, CandleRepository
from historian.repositories.checkpoints import (
    CheckpointError,
    CheckpointRepository,
)
from historian.repositories.funding import FundingBatchWriter, FundingRepository
from historian.repositories.gaps import GapRepository, GapSpec
from historian.repositories.instruments import MetadataRepository
from historian.repositories.open_interest import OpenInterestBatchWriter, OpenInterestRepository
from historian.repositories.statistics import StatisticsRepository
from historian.statistics.candles import (
    NamespaceBuildContext,
    build_candle_namespace,
    fold_candle_children,
)
from historian.statistics.dirty import (
    StatisticsDirtyRange,
    add_dirty_range,
    append_dirty_range,
    read_dirty_ranges,
)
from historian.statistics.sparse import (
    FundingSchedule,
    FundingScheduleResolver,
    build_funding_namespace,
    build_open_interest_namespace,
    select_oi_slots,
)


class _SingleConnectionPool:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        yield self.connection


@pytest.fixture
async def market_statistics_db() -> AsyncIterator[tuple[asyncpg.Connection, int]]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    instrument_id = await connection.fetchval(
        "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
        "quote_asset,status) VALUES('binance','spot','BTC/USDT','BTCUSDT','BTC','USDT',"
        "'TRADING') RETURNING id"
    )
    try:
        yield connection, instrument_id
    finally:
        await connection.close()


def _coverage() -> NamespaceCoverage:
    return NamespaceCoverage(
        state=CoverageState.COMPLETE,
        terminal=True,
        expected_count=1,
        observed_count=1,
        raw_input_count=1,
        gap_ids=(),
        sources=("exchange_archive",),
        native_resolutions_seconds=(60,),
        field_availability={},
        reason_codes=(),
    )


def _trade_write(instrument_id: int, bucket: Bucket) -> TradeNamespaceWrite:
    return TradeNamespaceWrite(
        instrument_id=instrument_id,
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=bucket.start + timedelta(seconds=50),
        features=TradeFeatures(
            open=Decimal("100"),
            high=Decimal("100"),
            low=Decimal("100"),
            close=Decimal("100"),
            vwap=Decimal("100"),
            base_volume=Decimal("1"),
            quote_volume=Decimal("100"),
            taker_buy_base_volume=Decimal("1"),
            taker_sell_base_volume=Decimal("0"),
            aggregate_event_count=1,
            underlying_trade_count=1,
            first_sequence=1,
            last_sequence=1,
            min_quantity=Decimal("1"),
            max_quantity=Decimal("1"),
            mean_quantity=Decimal("1"),
            min_notional=Decimal("100"),
            max_notional=Decimal("100"),
            mean_notional=Decimal("100"),
        ),
        coverage=TradeCoverage(
            state="verified",
            terminal=True,
            complete=True,
            source="binance_archive",
            source_checksum="a" * 64,
            archive_import_ids=(),
            first_event_time=bucket.start + timedelta(seconds=1),
            last_event_time=bucket.start + timedelta(seconds=1),
            known_gap_ids=(),
        ),
    )


@pytest.mark.database
async def test_generic_namespace_replacement_preserves_siblings_and_max_cutoff(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bucket = Bucket(DurationCode.PT1M, start, start + timedelta(minutes=1))
    repository = StatisticsRepository()
    trades = _trade_write(instrument_id, bucket)
    candles = NamespaceWrite(
        instrument_id=instrument_id,
        namespace="candles",
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=start + timedelta(seconds=40),
        features=CandleFeatures(
            open=Decimal("99.0"),
            high=Decimal("101.00"),
            low=Decimal("98.000"),
            close=Decimal("100.0"),
            base_volume=Decimal("2.00"),
            quote_volume=Decimal("200.0"),
            trade_count=2,
            taker_buy_base_volume=Decimal("1.0"),
            taker_buy_quote_volume=Decimal("100.0"),
            observed_candles=1,
            expected_candles=1,
        ),
        coverage=_coverage(),
    )
    funding = NamespaceWrite(
        instrument_id=instrument_id,
        namespace="funding",
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=bucket.end,
        features=FundingFeatures(
            count=0,
            first_rate=None,
            first_time=None,
            last_rate=None,
            last_time=None,
            min_rate=None,
            max_rate=None,
            mean_rate=None,
            sum_rate=Decimal(0),
            last_rate_asof_end=None,
            last_time_asof_end=None,
            age_seconds=None,
            availability=AsOfAvailability.MISSING,
        ),
        coverage=_coverage(),
    )

    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection,
            trades,
            required_namespaces=frozenset({"trades", "candles", "funding"}),
        )
        await repository.replace_namespace(
            connection,
            candles,
            required_namespaces=frozenset({"trades", "candles", "funding"}),
        )
        await repository.replace_namespace(
            connection,
            funding,
            required_namespaces=frozenset({"trades", "candles", "funding"}),
        )

    row = await connection.fetchrow(
        "SELECT features::text,coverage::text,source_cutoff,is_final FROM market_statistics"
    )
    assert set(json.loads(row["features"])) == {"trades", "candles", "funding"}
    assert set(json.loads(row["coverage"])) == {"trades", "candles", "funding"}
    assert json.loads(row["features"])["candles"]["open"] == "99"
    assert row["source_cutoff"] == bucket.end
    assert row["is_final"] is True
    assert await repository.load_namespace_children(
        connection,
        namespace="candles",
        instrument_id=instrument_id,
        child_duration=DurationCode.PT1M,
        start=bucket.start,
        end=bucket.end,
        feature_schema_version=1,
    ) == (candles,)


@pytest.mark.database
async def test_batch_namespace_replacement_preserves_siblings_and_finality(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    buckets = tuple(
        Bucket(
            DurationCode.PT1M,
            start + timedelta(minutes=offset),
            start + timedelta(minutes=offset + 1),
        )
        for offset in range(2)
    )
    repository = StatisticsRepository()
    required = frozenset({"trades", "candles"})
    trades = tuple(_trade_write(instrument_id, bucket) for bucket in buckets)
    candles = tuple(
        NamespaceWrite(
            instrument_id=instrument_id,
            namespace="candles",
            bucket=bucket,
            feature_schema_version=1,
            source_cutoff=bucket.end,
            features=CandleFeatures(
                open=Decimal("99"),
                high=Decimal("101"),
                low=Decimal("98"),
                close=Decimal("100"),
                base_volume=Decimal("2"),
                quote_volume=Decimal("200"),
                trade_count=2,
                taker_buy_base_volume=Decimal("1"),
                taker_buy_quote_volume=Decimal("100"),
                observed_candles=1,
                expected_candles=1,
            ),
            coverage=_coverage(),
        )
        for bucket in buckets
    )

    async with connection.transaction():
        await repository.replace_trades_namespaces(
            connection,
            trades,
            required_namespaces=required,
        )
        await repository.replace_namespaces(
            connection,
            candles,
            required_namespaces=required,
        )

    rows = await connection.fetch(
        "SELECT start_time,features::text,coverage::text,source_cutoff,is_final "
        "FROM market_statistics ORDER BY start_time"
    )
    assert len(rows) == 2
    assert all(set(json.loads(row["features"])) == required for row in rows)
    assert all(set(json.loads(row["coverage"])) == required for row in rows)
    assert all(
        row["source_cutoff"] == bucket.end for row, bucket in zip(rows, buckets, strict=True)
    )
    assert all(row["is_final"] is True for row in rows)


@pytest.mark.database
@pytest.mark.parametrize("frontier_side", ["before", "after"])
async def test_empty_inactive_candle_namespace_persists_frontier_outside_bucket(
    market_statistics_db: tuple[asyncpg.Connection, int],
    frontier_side: str,
) -> None:
    connection, instrument_id = market_statistics_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bucket = Bucket(DurationCode.PT1M, start, start + timedelta(minutes=1))
    source_cutoff = (
        bucket.start - timedelta(days=1)
        if frontier_side == "before"
        else bucket.end + timedelta(days=1)
    )
    write = build_candle_namespace(
        NamespaceBuildContext(
            instrument_id=instrument_id,
            bucket=bucket,
            feature_schema_version=1,
            source_cutoff=source_cutoff,
            active_start=bucket.end,
            active_end=None,
            gap_ids=(),
            source_exhausted=True,
            applicable=True,
        ),
        [],
    )

    assert write.source_cutoff == source_cutoff
    assert write.coverage.state is CoverageState.UNAVAILABLE
    assert write.coverage.reason_codes == ("instrument_not_active",)

    async with connection.transaction():
        await StatisticsRepository().replace_namespace(
            connection,
            write,
            required_namespaces=frozenset({"candles"}),
        )

    row = await connection.fetchrow(
        "SELECT source_cutoff,coverage::text FROM market_statistics "
        "WHERE instrument_id=$1 AND duration_code='PT1M' AND start_time=$2",
        instrument_id,
        start,
    )
    assert row is not None
    assert row["source_cutoff"] == source_cutoff
    assert json.loads(row["coverage"])["candles"] == {
        "expected_count": 0,
        "field_availability": {
            "base_volume": False,
            "close": False,
            "high": False,
            "low": False,
            "open": False,
            "quote_volume": False,
            "taker_buy_base_volume": False,
            "taker_buy_quote_volume": False,
            "trade_count": False,
        },
        "gap_ids": [],
        "native_resolutions_seconds": [],
        "observed_count": 0,
        "raw_input_count": 0,
        "reason_codes": ["instrument_not_active"],
        "source_cutoff": source_cutoff.isoformat().replace("+00:00", "Z"),
        "sources": [],
        "state": "unavailable",
        "terminal": True,
    }


@pytest.mark.database
async def test_checkpoint_payload_replace_is_null_safe_and_position_guarded(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    await connection.execute(
        "INSERT INTO collector_checkpoints(stream_key,instrument_id,feed_type,checkpoint) "
        "VALUES('stream', $1, 'candle', "
        '\'{"statistics_dirty_v1":[{"start":"2026-01-01T00:00:00Z",'
        '"end":"2026-01-01T00:01:00Z"}]}\'::jsonb)',
        instrument_id,
    )
    repository = CheckpointRepository()

    async with connection.transaction():
        row = await repository.load_for_update(connection, "stream")
        assert await repository.replace_payload_if_position_unchanged(
            connection,
            "stream",
            row.token,
            {"cursor": 1},
        )
    assert json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='stream'"
        )
    ) == {"cursor": 1}

    stale = await repository.load_for_update(connection, "stream")
    moved = datetime(2026, 1, 1, tzinfo=UTC)
    await connection.execute(
        "UPDATE collector_checkpoints SET last_event_time=$1 WHERE stream_key='stream'",
        moved,
    )
    assert not await repository.replace_payload_if_position_unchanged(
        connection,
        "stream",
        stale.token,
        {"cursor": 2},
    )
    assert json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='stream'"
        )
    ) == {"cursor": 1}


@pytest.mark.database
async def test_checkpoint_load_rejects_malformed_dirty_payload(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    await connection.execute(
        "INSERT INTO collector_checkpoints(stream_key,instrument_id,feed_type,checkpoint) "
        "VALUES('bad-stream', $1, 'candle', "
        '\'{"statistics_dirty_v1":"bad"}\'::jsonb)',
        instrument_id,
    )

    with pytest.raises(CheckpointError, match="^checkpoint_statistics_dirty_invalid$"):
        await CheckpointRepository().load_for_update(connection, "bad-stream")


@pytest.mark.database
async def test_funding_schedule_resolver_uses_persisted_metadata_at_each_projected_point(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, _ = market_statistics_db
    pool = _SingleConnectionPool(connection)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    snapshot = InstrumentSnapshot(
        exchange="binance",
        market_type=MarketType.USD_M_PERPETUAL,
        symbol="ETH/USDT:USDT",
        exchange_symbol="ETHUSDT",
        base_asset="ETH",
        quote_asset="USDT",
        margin_asset="USDT",
        contract_type="PERPETUAL",
        contract_size=None,
        status="TRADING",
        price_precision=2,
        quantity_precision=3,
        tick_size=Decimal("0.01"),
        step_size=Decimal("0.001"),
        min_qty=Decimal("0.001"),
        max_qty=None,
        min_notional=Decimal("5"),
        funding_interval_minutes=480,
        onboard_time=start,
        delivery_time=None,
        metadata={},
    )
    metadata = MetadataRepository(pool)
    applied = await metadata.apply(snapshot, start)
    await metadata.apply(
        replace(snapshot, funding_interval_minutes=240),
        start + timedelta(hours=9),
    )
    anchor = FundingSettlement(
        instrument_id=applied.instrument_id,
        funding_time=start,
        funding_rate=Decimal("0.0001"),
        mark_price=None,
        index_price=None,
        funding_interval_minutes=480,
        source="funding_rate_rest",
        received_time=start + timedelta(minutes=1),
    )
    await FundingBatchWriter().write(connection, [anchor])

    schedule = await FundingScheduleResolver(
        FundingRepository(pool),
        metadata,
    ).resolve(applied.instrument_id, start, start + timedelta(days=1))

    assert schedule.expected_times == (
        start + timedelta(hours=8),
        start + timedelta(hours=16),
        start + timedelta(hours=20),
    )


@pytest.mark.database
async def test_funding_retry_replaces_only_funding_and_keeps_decimal_strings(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bucket = Bucket(DurationCode.PT1M, start, start + timedelta(minutes=1))
    context = NamespaceBuildContext(
        instrument_id=instrument_id,
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=bucket.end,
        active_start=start,
        active_end=None,
        gap_ids=(),
        source_exhausted=False,
        applicable=True,
    )

    def funding(rate: str) -> NamespaceWrite:
        row = FundingSettlement(
            instrument_id=instrument_id,
            funding_time=start + timedelta(seconds=10),
            funding_rate=Decimal(rate),
            mark_price=None,
            index_price=None,
            funding_interval_minutes=60,
            source="funding_rate_rest",
            received_time=start + timedelta(minutes=1),
        )
        return build_funding_namespace(
            context,
            (row,),
            None,
            FundingSchedule((row.funding_time,), True, None),
        )

    candles = NamespaceWrite(
        instrument_id=instrument_id,
        namespace="candles",
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=bucket.end,
        features=CandleFeatures(
            Decimal("1"),
            Decimal("1"),
            Decimal("1"),
            Decimal("1"),
            Decimal("1"),
            Decimal("1"),
            1,
            Decimal("1"),
            Decimal("1"),
            1,
            1,
        ),
        coverage=_coverage(),
    )
    open_interest = NamespaceWrite(
        instrument_id=instrument_id,
        namespace="open_interest",
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=bucket.end,
        features=OpenInterestFeatures(
            count=1,
            first_value=Decimal("10"),
            first_time=start + timedelta(seconds=5),
            last_value=Decimal("10"),
            last_time=start + timedelta(seconds=5),
            min_value=Decimal("10"),
            max_value=Decimal("10"),
            mean_value=Decimal("10"),
            absolute_change=Decimal("0"),
            relative_change=Decimal("0"),
            last_value_asof_end=Decimal("10"),
            last_time_asof_end=start + timedelta(seconds=5),
            age_seconds=55,
            availability=AsOfAvailability.OBSERVED,
            sum_value=Decimal("10"),
        ),
        coverage=_coverage(),
    )
    repository = StatisticsRepository()
    required = frozenset({"trades", "candles", "funding", "open_interest"})
    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection,
            _trade_write(instrument_id, bucket),
            required_namespaces=required,
        )
        await repository.replace_namespace(connection, candles, required_namespaces=required)
        await repository.replace_namespace(connection, open_interest, required_namespaces=required)
        await repository.replace_namespace(
            connection, funding("0.1000000000000000001"), required_namespaces=required
        )
        await repository.replace_namespace(
            connection, funding("0.0000000000000000002"), required_namespaces=required
        )

    row = await connection.fetchrow(
        "SELECT features::text,coverage::text,is_final FROM market_statistics "
        "WHERE instrument_id=$1 AND duration_code='PT1M' AND start_time=$2",
        instrument_id,
        start,
    )
    assert row is not None
    features = json.loads(row["features"])
    coverage = json.loads(row["coverage"])
    assert set(features) == {"trades", "candles", "funding", "open_interest"}
    assert set(coverage) == {"trades", "candles", "funding", "open_interest"}
    assert features["trades"]["close"] == "100"
    assert features["candles"]["close"] == "1"
    assert features["open_interest"]["last_value"] == "10"
    assert features["funding"]["sum_rate"] == "0.0000000000000000002"
    assert row["is_final"] is True


@pytest.mark.database
async def test_open_interest_full_slot_recompute_replaces_winner_without_future_leak(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    pool = _SingleConnectionPool(connection)
    repository = StatisticsRepository()
    oi_repository = OpenInterestRepository(pool)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=5)

    def sample(minute: int, value: str) -> OpenInterestSample:
        sample_time = start + timedelta(minutes=minute, seconds=30)
        return OpenInterestSample(
            instrument_id=instrument_id,
            resolution_seconds=60,
            sample_time=sample_time,
            open_interest=Decimal(value),
            open_interest_value=None,
            source="current_poll",
            source_priority=10,
            received_time=sample_time + timedelta(seconds=1),
        )

    async def recompute_slot() -> None:
        raw = tuple(await oi_repository.read_range(instrument_id, start, end))
        selected = select_oi_slots(raw, start, end)
        for minute in range(5):
            minute_start = start + timedelta(minutes=minute)
            minute_end = minute_start + timedelta(minutes=1)
            observed = tuple(
                item for item in selected if minute_start <= item.sample_time < minute_end
            )
            prior = max(
                (item for item in selected if item.sample_time < minute_start),
                key=lambda item: item.sample_time,
                default=None,
            )
            context = NamespaceBuildContext(
                instrument_id=instrument_id,
                bucket=Bucket(DurationCode.PT1M, minute_start, minute_end),
                feature_schema_version=1,
                source_cutoff=end,
                active_start=start,
                active_end=None,
                gap_ids=(),
                source_exhausted=False,
                applicable=True,
            )
            write = build_open_interest_namespace(
                context,
                observed,
                prior,
                raw_input_count=sum(minute_start <= item.sample_time < minute_end for item in raw),
            )
            async with connection.transaction():
                await repository.replace_namespace(
                    connection,
                    write,
                    required_namespaces=frozenset({"open_interest"}),
                )

    initial_rows = (sample(0, "100"), sample(1, "101"), sample(2, "102"))
    await OpenInterestBatchWriter().write(connection, initial_rows)
    await recompute_slot()

    initial = await connection.fetchrow(
        "SELECT features FROM market_statistics WHERE instrument_id=$1 "
        "AND duration_code='PT1M' AND start_time=$2",
        instrument_id,
        start + timedelta(minutes=2),
    )
    assert initial is not None
    assert json.loads(initial["features"])["open_interest"]["last_value"] == "102"

    replacement = sample(4, "104")
    await OpenInterestBatchWriter().write(connection, [replacement])
    await recompute_slot()

    rows = await connection.fetch(
        "SELECT start_time,features FROM market_statistics WHERE instrument_id=$1 "
        "AND duration_code='PT1M' AND start_time >= $2 AND start_time < $3 "
        "ORDER BY start_time",
        instrument_id,
        start,
        end,
    )
    features = [json.loads(row["features"])["open_interest"] for row in rows]
    assert [item["count"] for item in features] == [0, 0, 0, 0, 1]
    assert features[2]["last_value"] is None
    assert features[3]["last_value_asof_end"] is None
    assert features[4]["last_value"] == "104"


@pytest.mark.database
async def test_coordinator_restart_replays_dirty_and_writes_four_namespaces(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    pool = _SingleConnectionPool(connection)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    await CandleBatchWriter().write(
        connection,
        [
            Candle(
                instrument_id,
                60,
                start,
                end - timedelta(microseconds=1),
                Decimal("100"),
                Decimal("101"),
                Decimal("99"),
                Decimal("100"),
                Decimal("1"),
                Decimal("100"),
                1,
                Decimal("1"),
                Decimal("100"),
                True,
                "exchange_archive",
                20,
                end,
            )
        ],
    )
    await connection.execute(
        "INSERT INTO collector_checkpoints(stream_key,instrument_id,feed_type,"
        "last_event_time,checkpoint) "
        "VALUES('test:candle',$1,'candle',$2,$3::jsonb)",
        instrument_id,
        start,
        json.dumps(add_dirty_range({"statistics_dirty_generation": 1}, start, end)),
    )
    statistics = StatisticsRepository(pool, required_namespaces=NAMESPACES)
    async with connection.transaction():
        await statistics.replace_trades_namespace(
            connection,
            _trade_write(instrument_id, bucket_for(DurationCode.PT1M, start)),
            required_namespaces=NAMESPACES,
        )
    coordinator = MarketStatisticsCoordinator(
        pool,
        statistics,
        bootstrap_start=start,
        enabled_feeds={("test", MarketType.SPOT, "BTCUSDT"): frozenset({FeedType.CANDLE})},
        dirty_replay_duration=DurationCode.PT1M,
    )
    original = coordinator.recompute_exact_range

    async def crash(*args: object, **kwargs: object) -> int:
        raise RuntimeError("crash_before_statistics")

    coordinator.recompute_exact_range = crash  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="crash_before_statistics"):
        await coordinator.recompute_dirty_stream("test:candle", end)
    checkpoint = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='test:candle'"
        )
    )
    assert read_dirty_ranges(checkpoint)
    coordinator.recompute_exact_range = original  # type: ignore[method-assign]
    assert await coordinator.recompute_dirty_stream("test:candle", end) > 0
    checkpoint = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='test:candle'"
        )
    )
    assert not read_dirty_ranges(checkpoint)
    row = await connection.fetchrow(
        "SELECT features::text AS features,coverage::text AS coverage,is_final "
        "FROM market_statistics WHERE instrument_id=$1 AND duration_code='PT1M' AND start_time=$2",
        instrument_id,
        start,
    )
    assert set(json.loads(row["features"])) == NAMESPACES
    coverage = json.loads(row["coverage"])
    assert coverage["funding"]["reason_codes"] == ["not_applicable_to_market"]
    assert coverage["open_interest"]["reason_codes"] == ["not_applicable_to_market"]
    assert row["is_final"] is True


@pytest.mark.database
@pytest.mark.parametrize("append_seconds", [(60, 120), (30, 120), (0, 60)])
async def test_coordinator_clears_processed_prefix_and_keeps_concurrent_append(
    market_statistics_db: tuple[asyncpg.Connection, int],
    append_seconds: tuple[int, int],
) -> None:
    connection, instrument_id = market_statistics_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    first_end = start + timedelta(minutes=1)
    appended_start = start + timedelta(seconds=append_seconds[0])
    appended_end = start + timedelta(seconds=append_seconds[1])
    await connection.execute(
        "INSERT INTO collector_checkpoints(stream_key,instrument_id,feed_type,"
        "last_event_time,checkpoint) "
        "VALUES('test:overlap',$1,'candle',$2,$3::jsonb)",
        instrument_id,
        start,
        json.dumps(add_dirty_range({"statistics_dirty_generation": 1}, start, first_end)),
    )
    coordinator = MarketStatisticsCoordinator(
        _SingleConnectionPool(connection),
        StatisticsRepository(),
        bootstrap_start=start,
        enabled_feeds={("test", MarketType.SPOT, "BTCUSDT"): frozenset({FeedType.CANDLE})},
    )
    attempts = 0

    async def concurrent_append(*args: object, **kwargs: object) -> int:
        nonlocal attempts
        attempts += 1
        payload = json.loads(
            await connection.fetchval(
                "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='test:overlap'"
            )
        )
        payload = append_dirty_range(payload, appended_start, appended_end)
        await connection.execute(
            "UPDATE collector_checkpoints SET checkpoint=$1::jsonb WHERE stream_key='test:overlap'",
            json.dumps(payload),
        )
        return 1

    coordinator.recompute_exact_range = concurrent_append  # type: ignore[method-assign]
    assert await coordinator.recompute_dirty_stream("test:overlap", appended_end) == 1
    payload = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='test:overlap'"
        )
    )
    assert read_dirty_ranges(payload) == (StatisticsDirtyRange(appended_start, appended_end),)
    assert attempts == 1

    async def replay(*args: object, **kwargs: object) -> int:
        return 1

    coordinator.recompute_exact_range = replay  # type: ignore[method-assign]
    await coordinator.recompute_dirty_stream("test:overlap", appended_end)
    payload = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='test:overlap'"
        )
    )
    assert not read_dirty_ranges(payload)


@pytest.mark.database
async def test_coordinator_replays_only_one_bounded_dirty_window(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(days=10)
    await connection.execute(
        "INSERT INTO collector_checkpoints(stream_key,instrument_id,feed_type,"
        "last_event_time,checkpoint) VALUES('test:bounded',$1,'candle',$2,$3::jsonb)",
        instrument_id,
        start,
        json.dumps(add_dirty_range({"statistics_dirty_generation": 1}, start, end)),
    )
    coordinator = MarketStatisticsCoordinator(
        _SingleConnectionPool(connection),
        StatisticsRepository(),
        bootstrap_start=start,
        enabled_feeds={("test", MarketType.SPOT, "BTCUSDT"): frozenset({FeedType.CANDLE})},
        dirty_replay_duration=DurationCode.PT1M,
    )
    calls: list[tuple[datetime, datetime]] = []

    async def replay(
        _instrument_id: int,
        replay_start: datetime,
        replay_end: datetime,
        _namespaces: frozenset[str],
        _version: int,
        **_kwargs: object,
    ) -> int:
        calls.append((replay_start, replay_end))
        return 1

    coordinator.recompute_exact_range = replay  # type: ignore[method-assign]
    assert await coordinator.recompute_dirty_stream("test:bounded", end) == 1

    payload = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='test:bounded'"
        )
    )
    assert calls == [(start, start + timedelta(days=7))]
    assert read_dirty_ranges(payload) == (StatisticsDirtyRange(start + timedelta(days=7), end),)


@pytest.mark.database
async def test_dirty_replay_defers_current_minute_without_losing_checkpoint(market_statistics_db):
    connection, instrument_id = market_statistics_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    await connection.execute(
        "INSERT INTO collector_checkpoints(stream_key,instrument_id,feed_type,"
        "last_event_time,checkpoint) VALUES('test:open',$1,'candle',$2,$3::jsonb)",
        instrument_id,
        start,
        json.dumps(add_dirty_range({"statistics_dirty_generation": 1}, start, end)),
    )
    coordinator = MarketStatisticsCoordinator(
        _SingleConnectionPool(connection),
        StatisticsRepository(),
        bootstrap_start=start,
        enabled_feeds={("test", MarketType.SPOT, "BTCUSDT"): frozenset({FeedType.CANDLE})},
        dirty_replay_duration=DurationCode.PT1M,
    )
    calls = []

    async def replay(_instrument_id, replay_start, replay_end, *_args, **_kwargs):
        calls.append((replay_start, replay_end))
        return 1

    coordinator.recompute_exact_range = replay
    assert await coordinator.recompute_dirty_stream("test:open", start + timedelta(seconds=11)) == 0
    assert calls == []
    payload = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='test:open'"
        )
    )
    assert read_dirty_ranges(payload) == (StatisticsDirtyRange(start, end),)
    assert await coordinator.recompute_dirty_stream("test:open", end) == 1
    assert calls == [(start, end)]


@pytest.mark.database
async def test_coordinator_marks_provider_unavailable_old_oi_history_terminal(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    await GapRepository(_SingleConnectionPool(connection)).record(
        GapSpec("test:oi", instrument_id, "open_interest", start, end, None, None),
        "provider_history_unavailable",
    )
    coordinator = MarketStatisticsCoordinator(
        _SingleConnectionPool(connection),
        StatisticsRepository(),
        bootstrap_start=start,
        enabled_feeds={
            ("test", MarketType.USD_M_PERPETUAL, "BTCUSDT"): frozenset({FeedType.OPEN_INTEREST})
        },
    )
    write = await coordinator._build(
        "open_interest",
        instrument_id,
        MarketType.USD_M_PERPETUAL,
        bucket_for(DurationCode.PT1M, start),
        1,
        start,
        None,
        "BTCUSDT",
    )
    assert write.coverage.terminal
    assert write.coverage.reason_codes == ("provider_history_unavailable",)


@pytest.mark.database
async def test_batched_pt1m_rebuild_matches_single_bucket_builders(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    pool = _SingleConnectionPool(connection)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=2)
    await connection.execute(
        "UPDATE instruments SET market_type='usd_m_perpetual' WHERE id=$1",
        instrument_id,
    )
    candles = [
        Candle(
            instrument_id,
            60,
            start + timedelta(minutes=minute),
            start + timedelta(minutes=minute + 1, microseconds=-1),
            Decimal("100"),
            Decimal("101"),
            Decimal("99"),
            Decimal("100"),
            Decimal("1"),
            Decimal("100"),
            1,
            Decimal("1"),
            Decimal("100"),
            True,
            "exchange_archive",
            20,
            end,
        )
        for minute in range(2)
    ]
    await CandleBatchWriter().write(connection, candles)
    await FundingBatchWriter().write(
        connection,
        [
            FundingSettlement(
                instrument_id,
                start,
                Decimal("0.0001"),
                None,
                None,
                480,
                "funding_rate_rest",
                end,
            )
        ],
    )
    await OpenInterestBatchWriter().write(
        connection,
        [
            OpenInterestSample(
                instrument_id,
                300,
                start,
                Decimal("10"),
                Decimal("1000"),
                "historical_rest",
                20,
                end,
            )
        ],
    )
    frontier = (end + timedelta(minutes=5)).isoformat().replace("+00:00", "Z")
    for feed in (FeedType.FUNDING, FeedType.OPEN_INTEREST):
        await connection.execute(
            "INSERT INTO collector_checkpoints(stream_key,instrument_id,feed_type,checkpoint) "
            "VALUES($1,$2,$3,$4::jsonb)",
            f"test:{feed.value}",
            instrument_id,
            feed.value,
            json.dumps({"source_query_frontier_v1": frontier}),
        )
    repository = StatisticsRepository(pool, required_namespaces=NAMESPACES)
    coordinator = MarketStatisticsCoordinator(
        pool,
        repository,
        bootstrap_start=start,
        enabled_feeds={
            ("test", MarketType.USD_M_PERPETUAL, "BTCUSDT"): frozenset(
                {FeedType.CANDLE, FeedType.FUNDING, FeedType.OPEN_INTEREST}
            )
        },
        dirty_replay_duration=DurationCode.PT1M,
    )
    expected: dict[str, tuple[NamespaceWrite, ...]] = {}
    for namespace in ("candles", "funding", "open_interest"):
        expected[namespace] = tuple(
            [
                await coordinator._build(
                    namespace,
                    instrument_id,
                    MarketType.USD_M_PERPETUAL,
                    bucket_for(DurationCode.PT1M, start + timedelta(minutes=minute)),
                    1,
                    start,
                    None,
                    "BTCUSDT",
                )
                for minute in range(2)
            ]
        )

    assert (
        await coordinator.recompute_exact_range(
            instrument_id,
            start,
            end,
            frozenset({"candles", "funding", "open_interest"}),
            1,
            _rebuild_duration=DurationCode.PT1M,
        )
        == 6
    )
    for namespace in ("candles", "funding", "open_interest"):
        actual = await repository.load_namespace_children(
            connection,
            namespace=cast(Literal["candles", "funding", "open_interest"], namespace),
            instrument_id=instrument_id,
            child_duration=DurationCode.PT1M,
            start=start,
            end=end,
            feature_schema_version=1,
        )
        assert actual == expected[namespace]


@pytest.mark.database
async def test_old_minute_correction_folds_settled_hour_without_losing_finality(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    pool = _SingleConnectionPool(connection)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=1)

    def candle(minute: int, high: str, received: datetime) -> Candle:
        opened = start + timedelta(minutes=minute)
        return Candle(
            instrument_id,
            60,
            opened,
            opened + timedelta(minutes=1, microseconds=-1),
            Decimal("100"),
            Decimal(high),
            Decimal("99"),
            Decimal("100"),
            Decimal("1"),
            Decimal("100"),
            1,
            Decimal("1"),
            Decimal("100"),
            True,
            "exchange_archive",
            20,
            received,
        )

    await CandleBatchWriter().write(
        connection, [candle(minute, "101", end) for minute in range(60)]
    )
    statistics = StatisticsRepository(pool, required_namespaces=NAMESPACES)
    hour = bucket_for(DurationCode.PT1H, start)
    async with connection.transaction():
        await statistics.replace_trades_namespace(
            connection, _trade_write(instrument_id, hour), required_namespaces=NAMESPACES
        )
    coordinator = MarketStatisticsCoordinator(
        pool,
        statistics,
        bootstrap_start=start,
        enabled_feeds={("test", MarketType.SPOT, "BTCUSDT"): frozenset({FeedType.CANDLE})},
    )
    await coordinator.recompute_exact_range(
        instrument_id, start, end, frozenset({"candles", "funding", "open_interest"}), 1
    )
    before = await connection.fetchrow(
        "SELECT features::text AS features,is_final FROM market_statistics "
        "WHERE instrument_id=$1 AND duration_code='PT1H' AND start_time=$2",
        instrument_id,
        start,
    )
    assert before["is_final"] is True
    assert json.loads(before["features"])["candles"]["high"] == "101"

    assert (
        await CandleBatchWriter().write(connection, [candle(0, "110", end + timedelta(minutes=1))])
        == 1
    )
    await coordinator.recompute_exact_range(
        instrument_id,
        start,
        start + timedelta(minutes=1),
        frozenset({"candles", "funding", "open_interest"}),
        1,
    )
    after = await connection.fetchrow(
        "SELECT features::text AS features,is_final FROM market_statistics "
        "WHERE instrument_id=$1 AND duration_code='PT1H' AND start_time=$2",
        instrument_id,
        start,
    )
    assert after["is_final"] is True
    assert json.loads(after["features"])["candles"]["high"] == "110"


@pytest.mark.database
async def test_candle_namespace_replaces_exactly_and_folds_full_duration_hierarchy(
    market_statistics_db: tuple[asyncpg.Connection, int],
) -> None:
    connection, instrument_id = market_statistics_db
    pool = _SingleConnectionPool(connection)
    repository = StatisticsRepository()
    candle_repository = CandleRepository(pool)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    active_end = start + timedelta(minutes=2)

    def candle(minute: int, close: str, *, received_hours: int = 2) -> Candle:
        open_time = start + timedelta(minutes=minute)
        return Candle(
            instrument_id=instrument_id,
            interval_seconds=60,
            open_time=open_time,
            close_time=open_time + timedelta(minutes=1, milliseconds=-1),
            open=Decimal("100") + minute,
            high=Decimal("106"),
            low=Decimal("99"),
            close=Decimal(close),
            base_volume=Decimal("2"),
            quote_volume=Decimal("202"),
            trade_count=3,
            taker_buy_base_volume=Decimal("1"),
            taker_buy_quote_volume=Decimal("101"),
            is_closed=True,
            source="exchange_archive",
            source_priority=20,
            received_time=open_time + timedelta(hours=received_hours),
        )

    raw = (candle(0, "101"), candle(1, "102"))
    await CandleBatchWriter().write(connection, raw)

    minute_writes: list[NamespaceWrite] = []
    for minute in range(2):
        bucket = bucket_for(DurationCode.PT1M, start + timedelta(minutes=minute))
        rows = await candle_repository.read_closed_range(instrument_id, bucket.start, bucket.end)
        write = build_candle_namespace(
            NamespaceBuildContext(
                instrument_id=instrument_id,
                bucket=bucket,
                feature_schema_version=1,
                source_cutoff=bucket.end,
                active_start=start,
                active_end=active_end,
                gap_ids=(),
                source_exhausted=True,
                applicable=True,
            ),
            rows,
        )
        minute_writes.append(write)
        async with connection.transaction():
            if minute == 0:
                await repository.replace_trades_namespace(
                    connection,
                    _trade_write(instrument_id, bucket),
                    required_namespaces=frozenset({"trades", "candles"}),
                )
            await repository.replace_namespace(
                connection,
                write,
                required_namespaces=(
                    frozenset({"trades", "candles"}) if minute == 0 else frozenset({"candles"})
                ),
            )

    replacement = candle(0, "103", received_hours=3)
    assert await CandleBatchWriter().write(connection, [replacement]) == 1
    first_bucket = minute_writes[0].bucket
    replacement_write = build_candle_namespace(
        NamespaceBuildContext(
            instrument_id=instrument_id,
            bucket=first_bucket,
            feature_schema_version=1,
            source_cutoff=first_bucket.end,
            active_start=start,
            active_end=active_end,
            gap_ids=(),
            source_exhausted=True,
            applicable=True,
        ),
        await candle_repository.read_closed_range(
            instrument_id, first_bucket.start, first_bucket.end
        ),
    )
    async with connection.transaction():
        await repository.replace_namespace(
            connection,
            replacement_write,
            required_namespaces=frozenset({"trades", "candles"}),
        )
    minute_writes[0] = replacement_write

    minute_row = await connection.fetchrow(
        "SELECT features::text,coverage::text,source_cutoff,computed_at "
        "FROM market_statistics WHERE instrument_id=$1 AND duration_code='PT1M' "
        "AND start_time=$2",
        instrument_id,
        start,
    )
    minute_features = json.loads(minute_row["features"])
    assert set(minute_features) == {"trades", "candles"}
    assert minute_features["trades"]["close"] == "100"
    assert minute_features["candles"]["close"] == "103"
    assert minute_row["source_cutoff"] == replacement.close_time
    assert minute_row["source_cutoff"] != minute_row["computed_at"]

    async def write_parent(
        parent: Bucket,
        child_duration: DurationCode,
    ) -> NamespaceWrite:
        children = await repository.load_namespace_children(
            connection,
            namespace="candles",
            instrument_id=instrument_id,
            child_duration=child_duration,
            start=parent.start,
            end=parent.end,
            feature_schema_version=1,
        )
        features = fold_candle_children(item.features for item in children)
        source_cutoff = max(item.source_cutoff for item in children)
        write = NamespaceWrite(
            instrument_id=instrument_id,
            namespace="candles",
            bucket=parent,
            feature_schema_version=1,
            source_cutoff=source_cutoff,
            features=features,
            coverage=NamespaceCoverage(
                state=CoverageState.COMPLETE,
                terminal=True,
                expected_count=features.expected_candles,
                observed_count=features.observed_candles,
                raw_input_count=sum(item.coverage.raw_input_count for item in children),
                gap_ids=(),
                sources=("exchange_archive",),
                native_resolutions_seconds=(60,),
                field_availability=children[0].coverage.field_availability,
                reason_codes=(),
            ),
        )
        async with connection.transaction():
            await repository.replace_namespace(
                connection,
                write,
                required_namespaces=frozenset({"candles"}),
            )
        return write

    hour = await write_parent(bucket_for(DurationCode.PT1H, start), DurationCode.PT1M)
    day = await write_parent(bucket_for(DurationCode.P1D, start), DurationCode.PT1H)
    long_parents = [
        await write_parent(bucket_for(duration, start), DurationCode.P1D)
        for duration in (DurationCode.P1W, DurationCode.P1M, DurationCode.P1Y)
    ]

    expected_features = fold_candle_children(item.features for item in minute_writes)
    assert hour.features == expected_features
    assert day.features == expected_features
    assert all(item.features == expected_features for item in long_parents)
    assert all(item.source_cutoff == raw[1].close_time for item in [hour, day, *long_parents])
