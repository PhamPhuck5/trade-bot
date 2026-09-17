from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.statistics import (
    AsOfAvailability,
    Bucket,
    CandleFeatures,
    CoverageState,
    DurationCode,
    FundingFeatures,
    NamespaceCoverage,
    NamespaceWrite,
    TradeCoverage,
    TradeFeatures,
    TradeNamespaceWrite,
)
from historian.repositories.checkpoints import (
    CheckpointError,
    CheckpointRepository,
)
from historian.repositories.statistics import StatisticsRepository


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
