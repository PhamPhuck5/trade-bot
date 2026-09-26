from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import asyncpg
import pytest

from historian.domain.market import Candle, FeedType, MarketType
from historian.domain.statistics import DurationCode
from historian.ingestion.tasks.statistics import NAMESPACES, MarketStatisticsCoordinator
from historian.repositories.candles import CandleBatchWriter
from historian.repositories.statistics import StatisticsRepository
from tests.integration import test_retention_gate


@pytest.fixture
async def retention_db():
    async for item in test_retention_gate.retention_db.__wrapped__():
        yield item


class ExistingConnectionPool:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    @asynccontextmanager
    async def acquire(self):
        yield self.connection


async def seed(connection, instrument_id, count=3):
    start = datetime(2024, 1, 1, tzinfo=UTC)
    await connection.execute(
        "UPDATE instruments SET onboard_time=$1 WHERE id=$2", start, instrument_id
    )
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,is_final,features,coverage) "
        "SELECT $1,'PT1M',t,t+interval '1 minute',1,t+interval '1 minute',true,"
        '\'{"trades":{}}\',\'{"trades":{"terminal":true,"complete":true}}\' '
        "FROM generate_series($2::timestamptz,$3::timestamptz,interval '1 minute') t",
        instrument_id,
        start,
        start + timedelta(minutes=count - 1),
    )
    return start


async def delete(repository, instrument_id, limit=5000):
    return await repository.delete_eol_batch(
        instrument_id=instrument_id,
        duration=DurationCode.PT1M,
        feature_schema_version=1,
        cutoff=datetime(2025, 1, 1, tzinfo=UTC),
        limit=limit,
    )


@pytest.mark.database
async def test_eol_stops_at_missing_bucket_and_advances_atomically(retention_db):
    connection, instrument_id = retention_db
    start = await seed(connection, instrument_id)
    await connection.execute(
        "DELETE FROM market_statistics WHERE start_time=$1", start + timedelta(minutes=1)
    )
    repository = StatisticsRepository(
        ExistingConnectionPool(connection), required_parent_durations=frozenset()
    )
    assert await delete(repository, instrument_id) == 1
    assert await repository.get_eol_through(
        instrument_id, DurationCode.PT1M, 1
    ) == start + timedelta(minutes=1)
    assert await delete(repository, instrument_id) == 0
    assert await connection.fetchval("SELECT count(*) FROM market_statistics") == 1


@pytest.mark.database
async def test_eol_requires_final_parent_and_rechecks_archive_repair(retention_db):
    connection, instrument_id = retention_db
    start = await seed(connection, instrument_id)
    repository = StatisticsRepository(ExistingConnectionPool(connection))
    assert await delete(repository, instrument_id) == 0
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,is_final,features,coverage) "
        "VALUES($1,'PT1H',$2,$3,1,$3,true,'{\"trades\":{}}',"
        '\'{"trades":{"terminal":true,"complete":true}}\')',
        instrument_id,
        start,
        start + timedelta(hours=1),
    )
    await connection.execute(
        "INSERT INTO archive_imports(instrument_id,data_type,period_kind,period_start,period_end,"
        "source_url,status) VALUES($1,'aggTrades','daily',$2,$3,'fixture','stale')",
        instrument_id,
        start,
        start + timedelta(days=1),
    )
    assert await delete(repository, instrument_id) == 0
    await connection.execute("UPDATE archive_imports SET status='completed'")
    assert await delete(repository, instrument_id, limit=2) == 2
    assert await repository.get_eol_through(
        instrument_id, DurationCode.PT1M, 1
    ) == start + timedelta(minutes=2)


@pytest.mark.database
async def test_eol_never_infers_bootstrap_from_first_statistics_row(retention_db):
    connection, instrument_id = retention_db
    await seed(connection, instrument_id)
    await connection.execute("UPDATE instruments SET onboard_time=NULL")
    repository = StatisticsRepository(
        ExistingConnectionPool(connection), required_parent_durations=frozenset()
    )
    assert await delete(repository, instrument_id) == 0


@pytest.mark.database
async def test_eol_keeps_raw_dependency_and_rollback_keeps_boundary(retention_db):
    connection, instrument_id = retention_db
    start = await seed(connection, instrument_id)
    repository = StatisticsRepository(
        ExistingConnectionPool(connection), required_parent_durations=frozenset()
    )
    await connection.execute(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "VALUES($1,$2,1,1,1,1,false,'websocket',now())",
        instrument_id,
        start,
    )
    assert await delete(repository, instrument_id) == 0
    await connection.execute("DELETE FROM market_trades")
    with pytest.raises(RuntimeError):
        async with connection.transaction():
            assert await delete(repository, instrument_id) == 3
            raise RuntimeError("rollback")
    assert await repository.get_eol_through(instrument_id, DurationCode.PT1M, 1) is None
    assert await connection.fetchval("SELECT count(*) FROM market_statistics") == 3


@pytest.mark.database
async def test_default_eol_worker_deletes_nothing(retention_db):
    from historian.ingestion.tasks.retention import StatisticsEolWorker
    from historian.statistics.retention import StatisticsRetentionPolicy

    connection, instrument_id = retention_db
    await seed(connection, instrument_id)
    pool = ExistingConnectionPool(connection)
    worker = StatisticsEolWorker(
        pool, StatisticsRepository(pool), retention=StatisticsRetentionPolicy()
    )
    assert await worker.run_once(datetime(2025, 1, 1, tzinfo=UTC)) == 0
    assert await connection.fetchval("SELECT count(*) FROM market_statistics") == 3


@pytest.mark.database
async def test_expansion_keeps_boundary_until_sibling_namespace_is_present(retention_db):
    from historian.ingestion.tasks.retention import RetentionExpansionRebuilder
    from historian.statistics.retention import StatisticsRetentionPolicy

    connection, instrument_id = retention_db
    start = await seed(connection, instrument_id)
    await connection.execute(
        "INSERT INTO statistics_retention_state VALUES($1,'PT1M',1,$2,now())",
        instrument_id,
        start + timedelta(minutes=3),
    )
    pool = ExistingConnectionPool(connection)
    repository = StatisticsRepository(pool, required_namespaces=frozenset({"trades", "funding"}))
    worker = RetentionExpansionRebuilder(
        pool, repository, retention=StatisticsRetentionPolicy(), bootstrap_start=start
    )
    assert await worker.run_once(datetime(2025, 1, 1, tzinfo=UTC)) == 0
    assert await repository.get_eol_through(
        instrument_id, DurationCode.PT1M, 1
    ) == start + timedelta(minutes=3)
    await connection.execute(
        "UPDATE market_statistics SET features=features || '{\"funding\":{}}', "
        "coverage=coverage || '{\"funding\":{}}'"
    )
    assert await worker.run_once(datetime(2025, 1, 1, tzinfo=UTC)) == 1
    assert await repository.get_eol_through(instrument_id, DurationCode.PT1M, 1) == start


@pytest.mark.database
async def test_expansion_rebuilds_raw_candle_and_unavailable_sparse_namespaces(retention_db):
    from historian.ingestion.tasks.retention import RetentionExpansionRebuilder
    from historian.statistics.retention import StatisticsRetentionPolicy

    connection, instrument_id = retention_db
    start = await seed(connection, instrument_id, count=1)
    end = start + timedelta(minutes=1)
    await connection.execute(
        "UPDATE market_statistics SET coverage=jsonb_set("
        "coverage,'{trades,source_cutoff}',to_jsonb($1::text))",
        end.isoformat().replace("+00:00", "Z"),
    )
    await CandleBatchWriter().write(
        connection,
        [
            Candle(
                instrument_id,
                60,
                start,
                end - timedelta(microseconds=1),
                Decimal("1"),
                Decimal("2"),
                Decimal("1"),
                Decimal("2"),
                Decimal("1"),
                Decimal("2"),
                1,
                Decimal("1"),
                Decimal("2"),
                True,
                "exchange_archive",
                20,
                end,
            )
        ],
    )
    await connection.execute(
        "INSERT INTO statistics_retention_state VALUES($1,'PT1M',1,$2,now())",
        instrument_id,
        end,
    )
    pool = ExistingConnectionPool(connection)
    statistics = StatisticsRepository(pool, required_namespaces=NAMESPACES)
    coordinator = MarketStatisticsCoordinator(
        pool,
        statistics,
        bootstrap_start=start,
        enabled_feeds={("test", MarketType.SPOT, "BTCUSDT"): frozenset({FeedType.CANDLE})},
    )
    worker = RetentionExpansionRebuilder(
        pool,
        statistics,
        retention=StatisticsRetentionPolicy(),
        bootstrap_start=start,
        market_statistics=coordinator,
    )
    assert await worker.run_once(datetime(2025, 1, 1, tzinfo=UTC)) == 1
    row = await connection.fetchrow(
        "SELECT features::text AS features,coverage::text AS coverage "
        "FROM market_statistics WHERE instrument_id=$1 AND start_time=$2",
        instrument_id,
        start,
    )
    import json

    assert set(json.loads(row["features"])) == NAMESPACES
    assert await statistics.get_eol_through(instrument_id, DurationCode.PT1M, 1) == start


@pytest.mark.database
async def test_reconciler_requires_every_complete_child_and_preserves_siblings(retention_db):
    from historian.domain.statistics import TradeCoverage, TradeNamespaceWrite, bucket_for
    from historian.ingestion.tasks.retention import StatisticsReconciler
    from historian.statistics.trades import reduce_trades

    connection, instrument_id = retention_db
    start = datetime(2024, 1, 1, tzinfo=UTC)
    pool = ExistingConnectionPool(connection)
    repository = StatisticsRepository(pool)
    for minute in range(60):
        bucket = bucket_for(DurationCode.PT1M, start + timedelta(minutes=minute))
        await repository.replace_trades_namespace(
            connection,
            TradeNamespaceWrite(
                instrument_id,
                bucket,
                1,
                bucket.end,
                reduce_trades([]),
                TradeCoverage(
                    "verified", True, True, "binance_archive", "a" * 64, (), None, None, ()
                ),
            ),
            required_namespaces=frozenset({"trades"}),
        )
    reconciler = StatisticsReconciler(pool, repository)
    assert (
        await reconciler.recompute_range(instrument_id, start, start + timedelta(minutes=1), 1) == 1
    )
    assert (
        await connection.fetchval(
            "SELECT is_final FROM market_statistics WHERE duration_code='PT1H'"
        )
        is True
    )
    await connection.execute(
        'UPDATE market_statistics SET features=features || \'{"funding":{"value":7}}\' '
        "WHERE duration_code='PT1H'"
    )
    await connection.execute(
        "DELETE FROM market_statistics WHERE duration_code='PT1M' AND start_time=$1", start
    )
    assert (
        await reconciler.recompute_range(instrument_id, start, start + timedelta(minutes=1), 1) == 0
    )
    assert (
        await connection.fetchval(
            "SELECT features->'funding'->>'value' FROM market_statistics WHERE duration_code='PT1H'"
        )
        == "7"
    )


@pytest.mark.database
async def test_raw_worker_reports_blockers_without_advancing_state(retention_db):
    from historian.ingestion.tasks.retention import RawTradeRetentionWorker
    from historian.repositories.trades import TradeRepository

    connection, instrument_id = retention_db
    start = datetime(2024, 1, 1, tzinfo=UTC)
    await connection.execute(
        "INSERT INTO raw_trade_retention_state VALUES($1,$2,now())", instrument_id, start
    )
    await connection.execute(
        "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,price,quantity,"
        "quote_quantity,buyer_is_maker,source,received_time) "
        "VALUES($1,$2,1,1,1,1,false,'websocket',now())",
        instrument_id,
        start,
    )
    pool = ExistingConnectionPool(connection)
    worker = RawTradeRetentionWorker(pool, TradeRepository(pool), raw_trade_retention_days=7)
    assert await worker.run_once(start + timedelta(days=8)) == 0
    assert set(worker.reason_codes) == {"archive_not_complete", "statistics_not_final"}
    assert await connection.fetchval("SELECT retained_from FROM raw_trade_retention_state") == start
