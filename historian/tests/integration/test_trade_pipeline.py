import asyncio
import hashlib
import json
import os
import tracemalloc
import zipfile
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.market import AggTrade, MarketType
from historian.domain.statistics import (
    Bucket,
    DurationCode,
    TradeCoverage,
    TradeFeatures,
    TradeNamespaceWrite,
)
from historian.exchanges.binance.archive.catalog import ArchiveObject, ArchivePeriodKind
from historian.exchanges.binance.archive.download import VerifiedArchive
from historian.ingestion.tasks.archive import ArchiveWorker
from historian.repositories.archive_imports import (
    ArchiveCommitResult,
    ArchiveImportPlanningState,
    ArchiveImportRepository,
    ArchiveRegistration,
)
from historian.repositories.statistics import StatisticsRepository
from historian.statistics.retention import StatisticsRetentionPolicy
from historian.statistics.trades import _StreamingBucketReducer


def _hot_trade(instrument_id: int, sequence: int = 10) -> AggTrade:
    instant = datetime(2026, 9, 10, 12, 0, sequence, tzinfo=UTC)
    return AggTrade(
        instrument_id,
        instant,
        sequence,
        sequence,
        sequence,
        Decimal("10"),
        Decimal("2"),
        Decimal("20"),
        False,
        "websocket",
        instant,
    )


def _hot_collector(pool, instrument_id):
    from historian.domain.market import FeedType
    from historian.ingestion.base import StreamBinding
    from historian.ingestion.tasks.trades import TradeCollector
    from historian.repositories.checkpoints import IngestionUnitOfWork
    from historian.repositories.gaps import GapRepository
    from historian.repositories.trades import TradeBatchWriter, TradeRepository
    from historian.runtime.models import StreamRequirement

    repository = TradeRepository(pool)
    binding = StreamBinding(
        StreamRequirement("hot", "binance", True, 60, 10),
        instrument_id,
        MarketType.SPOT,
        "BTCUSDT",
        FeedType.AGG_TRADE,
    )
    collector = TradeCollector(
        ingestion_uow=IngestionUnitOfWork(pool),
        trade_writer=TradeBatchWriter(),
        trade_repository=repository,
        statistics_repository=StatisticsRepository(pool),
        gaps=GapRepository(pool),
    )
    return collector, repository, binding


@pytest.mark.database
@pytest.mark.asyncio
async def test_live_progress_keeps_readiness_and_replay_cannot_lower_source_watermark(archive_db):
    from historian.runtime.readiness import ReadinessRegistry

    pool, instrument_id = archive_db
    collector, repository, binding = _hot_collector(pool, instrument_id)
    first, second = _hot_trade(instrument_id), _hot_trade(instrument_id, 11)
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    await registry.register_stream(binding.requirement)
    states = []

    async def progress(key, state):
        states.append(state)
        await registry.update_stream(key, state)

    class Recent:
        async def fetch(self, **kwargs):
            yield first

    await collector.catch_up(binding, first.event_time, Recent(), progress)
    assert (await registry.evaluate(first.event_time)).ready

    async def live():
        yield second
        yield first

    await collector.consume_live(binding, live(), progress)
    assert (await registry.evaluate(second.event_time)).ready
    assert states[-2].source_watermark == second.event_time
    assert states[-1].source_watermark == second.event_time
    assert (await repository.get_checkpoint("hot")).last_native_sequence == 11


@pytest.mark.database
@pytest.mark.asyncio
async def test_live_is_buffered_until_recent_and_cancel_closes_input(archive_db):
    pool, instrument_id = archive_db
    collector, repository, binding = _hot_collector(pool, instrument_id)
    first, second = _hot_trade(instrument_id), _hot_trade(instrument_id, 11)
    requested, release, live_closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
    states = []

    async def progress(key, state):
        states.append(state)

    class Recent:
        async def fetch(self, **kwargs):
            requested.set()
            await release.wait()
            yield first

    async def live():
        try:
            yield second
            await asyncio.Event().wait()
        finally:
            live_closed.set()

    live_task = asyncio.create_task(collector.consume_live(binding, live(), progress))
    recent_task = asyncio.create_task(
        collector.catch_up(binding, first.event_time, Recent(), progress)
    )
    await requested.wait()
    assert not live_closed.is_set()
    assert await repository.get_checkpoint("hot") is None
    release.set()
    await recent_task
    for _ in range(100):
        checkpoint = await repository.get_checkpoint("hot")
        if checkpoint is not None and checkpoint.last_native_sequence == 11:
            break
        await asyncio.sleep(0)
    assert checkpoint.last_native_sequence == 11
    live_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await live_task
    assert live_closed.is_set()
    assert (await repository.get_checkpoint("hot")).last_native_sequence == 11


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize("error_code", ["provider_unavailable", "source_pagination_stalled"])
async def test_recent_exhaustion_is_gapped_unready_and_failure_has_no_floor(archive_db, error_code):
    from historian.exchanges.errors import SourceContractError, SourceUnavailable

    pool, instrument_id = archive_db
    collector, repository, binding = _hot_collector(pool, instrument_id)
    frontier = _hot_trade(instrument_id).event_time
    states = []

    async def progress(key, state):
        states.append(state)

    class Failed:
        async def fetch(self, **kwargs):
            error_type = (
                SourceUnavailable if error_code == "provider_unavailable" else SourceContractError
            )
            raise error_type(error_code)
            yield

    with pytest.raises((SourceUnavailable, SourceContractError)):
        await collector.catch_up(binding, frontier, Failed(), progress)
    assert await repository.get_retained_from(instrument_id) is None
    assert states[-1].reason_code == error_code

    class Empty:
        async def fetch(self, **kwargs):
            return
            yield

    await collector.catch_up(binding, frontier, Empty(), progress)
    assert not states[-1].catchup_complete
    assert states[-1].reason_code == "recent_source_exhausted"
    assert await repository.get_retained_from(instrument_id) == frontier - timedelta(days=1)
    async with pool.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM ingestion_gaps WHERE status <> 'resolved'"
            )
            == 2
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_live_discontinuity_is_durable_before_degraded_progress(archive_db):
    pool, instrument_id = archive_db
    collector, repository, binding = _hot_collector(pool, instrument_id)
    first, skipped = _hot_trade(instrument_id), _hot_trade(instrument_id, 12)
    states = []

    async def progress(key, state):
        states.append(state)
        if state.reason_code == "agg_trade_discontinuity":
            async with pool.acquire() as connection:
                assert (
                    await connection.fetchval(
                        "SELECT count(*) FROM ingestion_gaps WHERE reason='agg_trade_discontinuity'"
                    )
                    == 1
                )

    class Recent:
        async def fetch(self, **kwargs):
            yield first

    await collector.catch_up(binding, first.event_time, Recent(), progress)

    async def live():
        yield skipped

    await collector.consume_live(binding, live(), progress)
    assert not states[-1].catchup_complete
    assert states[-1].reason_code == "agg_trade_discontinuity"


@pytest.mark.database
@pytest.mark.asyncio
async def test_live_overflow_records_gap_before_runtime_failure(archive_db):
    from historian.exchanges.binance.adapter import _ActiveRuntime

    pool, instrument_id = archive_db
    collector, repository, binding = _hot_collector(pool, instrument_id)
    frontier = _hot_trade(instrument_id).event_time

    async def progress(key, state):
        if state.reason_code == "live_buffer_overflow":
            async with pool.acquire() as connection:
                assert (
                    await connection.fetchval(
                        "SELECT count(*) FROM ingestion_gaps WHERE reason='live_buffer_overflow'"
                    )
                    == 1
                )

    active = _ActiveRuntime(
        (binding,),
        {"hot": frontier},
        None,
        progress,
        lambda: frontier,
        1,
        pipelines={binding.feed_type: collector},
    )

    class Session:
        async def events(self):
            yield "hot", _hot_trade(instrument_id)
            yield "hot", _hot_trade(instrument_id, 11)

    await active.route_source(Session(), (binding,))
    assert await repository.get_checkpoint("hot") is None


@pytest.mark.database
@pytest.mark.asyncio
async def test_live_recent_identity_conflict_is_atomic(
    archive_db: tuple[asyncpg.Pool, int],
) -> None:
    from historian.domain.market import FeedType
    from historian.exchanges.errors import SourceContractError
    from historian.repositories.checkpoints import (
        CanonicalBatch,
        CheckpointToken,
        IngestionUnitOfWork,
    )
    from historian.repositories.trades import TradeBatchWriter

    pool, instrument_id = archive_db
    trade = _hot_trade(instrument_id)
    uow = IngestionUnitOfWork(pool)
    batch = CanonicalBatch(
        "hot",
        instrument_id,
        FeedType.AGG_TRADE,
        (trade,),
        CheckpointToken(trade.event_time, 10, {}),
    )
    assert await uow.commit(batch, TradeBatchWriter()) == 1
    assert (
        await uow.commit(
            replace(batch, records=(replace(trade, source="rest_repair"),)), TradeBatchWriter()
        )
        == 0
    )
    with pytest.raises(SourceContractError, match="agg_trade_identity_conflict"):
        await uow.commit(
            replace(batch, records=(replace(trade, price=Decimal("11")),)), TradeBatchWriter()
        )
    async with pool.acquire() as connection:
        assert await connection.fetchval("SELECT price FROM market_trades") == Decimal("10")
        assert (
            await connection.fetchval("SELECT last_native_sequence FROM collector_checkpoints")
            == 10
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_recent_conflict_records_gap_and_rollback_keeps_raw_checkpoint(archive_db):
    from historian.exchanges.errors import SourceContractError
    from historian.repositories.checkpoints import CanonicalBatch, CheckpointToken
    from historian.repositories.trades import TradeBatchWriter

    pool, instrument_id = archive_db
    collector, repository, binding = _hot_collector(pool, instrument_id)
    first = _hot_trade(instrument_id)
    await collector._persist(binding, (first,))
    with pytest.raises(SourceContractError, match="agg_trade_identity_conflict"):
        await collector._persist(binding, (replace(first, quantity=Decimal("3")),))

    class FailedWriter(TradeBatchWriter):
        async def write(self, connection, records):
            await super().write(connection, records)
            raise RuntimeError("injected_checkpoint_failure")

    second = _hot_trade(instrument_id, 11)
    with pytest.raises(RuntimeError, match="injected_checkpoint_failure"):
        await collector._uow.commit(
            CanonicalBatch(
                "hot",
                instrument_id,
                binding.feed_type,
                (second,),
                CheckpointToken(second.event_time, 11, {}),
            ),
            FailedWriter(),
        )
    async with pool.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM market_trades") == 1
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM ingestion_gaps WHERE reason='agg_trade_identity_conflict'"
            )
            == 1
        )
    assert (await repository.get_checkpoint("hot")).last_native_sequence == 10


@pytest.mark.database
@pytest.mark.asyncio
async def test_recent_contiguous_batch_does_not_invent_gap(archive_db):
    pool, instrument_id = archive_db
    collector, repository, binding = _hot_collector(pool, instrument_id)
    await collector._persist(binding, (_hot_trade(instrument_id),))
    assert await collector._persist(
        binding, (_hot_trade(instrument_id, 11), _hot_trade(instrument_id, 12))
    )
    async with pool.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM ingestion_gaps") == 0


@pytest.mark.database
@pytest.mark.asyncio
async def test_provisional_never_replaces_verified_archive_or_old_minutes(archive_db):
    from historian.domain.statistics import bucket_for
    from historian.ingestion.tasks.trades import TradeMinuteFinalizer
    from historian.repositories.trades import TradeRepository
    from historian.statistics.trades import reduce_trades

    pool, instrument_id = archive_db
    collector, repository, binding = _hot_collector(pool, instrument_id)
    first = _hot_trade(instrument_id)
    await collector._persist(binding, (first,))
    bucket = bucket_for(DurationCode.PT1M, first.event_time)
    verified = TradeNamespaceWrite(
        instrument_id,
        bucket,
        1,
        bucket.end,
        reduce_trades((first,)),
        TradeCoverage(
            "verified",
            True,
            True,
            "binance_archive",
            "a" * 64,
            (),
            first.event_time,
            first.event_time,
            (),
        ),
    )
    async with pool.acquire() as connection, connection.transaction():
        await StatisticsRepository().replace_trades_namespace(
            connection, verified, required_namespaces=frozenset({"trades"})
        )
    finalizer = TradeMinuteFinalizer(
        trade_repository=TradeRepository(pool), statistics_repository=StatisticsRepository(pool)
    )
    assert await finalizer.run_once(first.event_time + timedelta(minutes=1)) == 0
    assert await finalizer.run_once(first.event_time + timedelta(days=2)) == 0
    async with pool.acquire() as connection:
        assert (
            await connection.fetchval("SELECT coverage->'trades'->>'state' FROM market_statistics")
            == "verified"
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_recent_retention_floor_and_provisional_recompute(
    archive_db: tuple[asyncpg.Pool, int],
) -> None:
    from historian.domain.market import FeedType
    from historian.ingestion.base import StreamBinding
    from historian.ingestion.tasks.trades import TradeCollector, TradeMinuteFinalizer
    from historian.repositories.checkpoints import IngestionUnitOfWork
    from historian.repositories.gaps import GapRepository
    from historian.repositories.trades import TradeBatchWriter, TradeRepository
    from historian.runtime.models import StreamRequirement

    pool, instrument_id = archive_db
    trade = _hot_trade(instrument_id)
    binding = StreamBinding(
        StreamRequirement("hot", "binance", True, 60, 10),
        instrument_id,
        MarketType.SPOT,
        "BTCUSDT",
        FeedType.AGG_TRADE,
    )
    repository = TradeRepository(pool)
    collector = TradeCollector(
        ingestion_uow=IngestionUnitOfWork(pool),
        trade_writer=TradeBatchWriter(),
        trade_repository=repository,
        statistics_repository=StatisticsRepository(pool),
        gaps=GapRepository(pool),
    )
    states = []

    async def progress(key, state):
        states.append(state)

    class Recent:
        async def fetch(self, **kwargs):
            assert kwargs["end"] == trade.event_time + timedelta(microseconds=1)
            yield trade

    await collector.catch_up(binding, trade.event_time, Recent(), progress)
    assert states[-1].catchup_complete
    floor = await repository.get_retained_from(instrument_id)
    assert floor is not None
    async with pool.acquire() as connection, connection.transaction():
        assert not await repository.initialize_retained_from(
            connection, instrument_id, floor - timedelta(days=1)
        )
    state = await repository.get_retention_state(instrument_id)
    assert state.updated_at is not None
    assert await repository.oldest_complete_day_before(trade.event_time + timedelta(days=2)) == (
        trade.event_time.replace(hour=0, minute=0, second=0),
        trade.event_time.replace(hour=0, minute=0, second=0) + timedelta(days=1),
    )
    assert await repository.get_retained_from(instrument_id) == floor
    finalizer = TradeMinuteFinalizer(
        trade_repository=repository, statistics_repository=StatisticsRepository(pool)
    )
    now = trade.event_time + timedelta(minutes=1)
    await finalizer.run_once(now)
    await finalizer.run_once(now)
    async with pool.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT features->'trades'->>'base_volume' FROM market_statistics"
            )
            == "2"
        )
        assert await connection.fetchval("SELECT is_final FROM market_statistics") is False


@pytest.fixture
async def statistics_db() -> AsyncIterator[tuple[str, asyncpg.Connection, int]]:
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
        yield dsn, connection, instrument_id
    finally:
        await connection.close()


@pytest.fixture
async def archive_db() -> AsyncIterator[tuple[asyncpg.Pool, int]]:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    setup = await asyncpg.connect(dsn)
    await setup.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(setup)
    instrument_id = await setup.fetchval(
        "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
        "quote_asset,status) VALUES('binance','usd_m_perpetual','BTC/USDT','BTCUSDT',"
        "'BTC','USDT','TRADING') RETURNING id"
    )
    await setup.close()
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    try:
        yield pool, instrument_id
    finally:
        await pool.close()


def _registration(instrument_id: int) -> ArchiveRegistration:
    start = datetime(2020, 1, 1, tzinfo=UTC)
    return ArchiveRegistration(
        instrument_id=instrument_id,
        data_type="aggTrades",
        resolution="",
        period_kind=ArchivePeriodKind.MONTHLY,
        period_start=start,
        period_end=datetime(2020, 2, 1, tzinfo=UTC),
        source_url="https://data.binance.vision/BTCUSDT-aggTrades-2020-01.zip",
        content_length=123,
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_archive_registration_is_idempotent_and_only_one_worker_claims(
    archive_db: tuple[asyncpg.Pool, int],
) -> None:
    pool, instrument_id = archive_db
    repository = ArchiveImportRepository(pool)
    registration = _registration(instrument_id)
    archive_id = await repository.register(registration)
    assert await repository.register(registration) == archive_id
    now = datetime(2026, 9, 9, tzinfo=UTC)

    first, second = await asyncio.gather(
        repository.claim_due(now),
        repository.claim_due(now),
    )

    assert sorted((len(first), len(second))) == [0, 1]
    claim = (first or second)[0]
    assert claim.id == archive_id
    assert claim.market_type is MarketType.USD_M_PERPETUAL
    assert claim.exchange_symbol == "BTCUSDT"
    assert claim.attempt_count == 1


@pytest.mark.database
async def test_archive_claim_scope_keeps_other_instrument_pending(archive_db):
    pool, btc_id = archive_db
    async with pool.acquire() as connection:
        eth_id = await connection.fetchval(
            "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
            "quote_asset,status) VALUES('binance','usd_m_perpetual','ETH/USDT','ETHUSDT',"
            "'ETH','USDT','TRADING') RETURNING id"
        )
    repository = ArchiveImportRepository(pool)
    await repository.register(_registration(eth_id))
    await repository.register(_registration(btc_id))
    instant = datetime(2026, 9, 9, tzinfo=UTC)
    assert await repository.claim_due(instant, instrument_ids=()) == ()
    claims = await repository.claim_due(instant, instrument_ids=(btc_id,))
    assert len(claims) == 1
    assert claims[0].instrument_id == btc_id
    async with pool.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT status FROM archive_imports WHERE instrument_id=$1", eth_id
            )
            == "pending"
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_training_reconciliation_scopes_dirty_replay_and_omits_parents(
    archive_db, monkeypatch
):
    from unittest.mock import AsyncMock

    from historian.config import Settings
    from historian.domain.lifecycle import RuntimeProfile
    from historian.runtime.providers import load_provider_configuration
    from historian.runtime.readiness import ReadinessRegistry
    from historian.runtime.trade_runtime import Phase6TradeRuntime

    pool, btc_id = archive_db
    async with pool.acquire() as connection:
        eth_id = await connection.fetchval(
            "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
            "quote_asset,status) VALUES('binance','usd_m_perpetual','ETH/USDT','ETHUSDT',"
            "'ETH','USDT','TRADING') RETURNING id"
        )
        for key, instrument_id in (("btc:dirty", btc_id), ("eth:dirty", eth_id)):
            await connection.execute(
                "INSERT INTO collector_checkpoints(stream_key,instrument_id,feed_type,checkpoint) "
                "VALUES($1,$2,'candle',$3::jsonb)",
                key,
                instrument_id,
                json.dumps({"statistics_dirty_v1": []}),
            )
    configuration = load_provider_configuration(
        Path(__file__).parents[2] / "providers.example.json"
    )
    actual = Phase6TradeRuntime(
        pool,
        configuration,
        Settings(
            database_url="postgresql://unused",
            api_key="unused",
            provider_config_path=Path("unused"),
            mcp_allowed_hosts=("localhost",),
            runtime_profile=RuntimeProfile.TRAINING_V1,
        ),
        ReadinessRegistry(recovery_stable_seconds=0),
    )
    actual._instruments = AsyncMock(return_value=({"id": btc_id},))
    replay = AsyncMock(return_value=0)
    actual.coordinator.recompute_dirty_stream = replay

    def forbidden(*_args, **_kwargs):
        pytest.fail("training source preparation must not finalize raw trades or rebuild parents")

    monkeypatch.setattr("historian.runtime.trade_runtime.TradeMinuteFinalizer", forbidden)
    monkeypatch.setattr("historian.runtime.trade_runtime.StatisticsReconciler", forbidden)
    await actual.reconcile()
    assert [call.args[0] for call in replay.await_args_list] == ["btc:dirty"]
    async with pool.acquire() as connection:
        assert await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key='eth:dirty'"
        ) == json.dumps({"statistics_dirty_v1": []})


@pytest.mark.database
@pytest.mark.asyncio
async def test_archive_ledger_enforces_sequence_progress_and_completion(
    archive_db: tuple[asyncpg.Pool, int],
) -> None:
    pool, instrument_id = archive_db
    repository = ArchiveImportRepository(pool)
    archive_id = await repository.register(_registration(instrument_id))
    claim = (await repository.claim_due(datetime(2026, 9, 9, tzinfo=UTC)))[0]
    checksum = "a" * 64
    await repository.mark_verified(archive_id, checksum, checksum, 123)
    await repository.mark_processing(archive_id)
    result = ArchiveCommitResult(
        row_count=2,
        min_event_time=datetime(2020, 1, 1, tzinfo=UTC),
        max_event_time=datetime(2020, 1, 1, 0, 1, tzinfo=UTC),
        first_native_sequence=10,
        last_native_sequence=11,
        processed_through=datetime(2020, 2, 1, tzinfo=UTC),
    )
    async with pool.acquire() as connection, connection.transaction():
        await repository.mark_progress(connection, claim.id, result)
        await repository.mark_completed(connection, claim.id, result)

    async with pool.acquire() as connection:
        row = await connection.fetchrow(
            "SELECT status,row_count,processed_through,completed_at "
            "FROM archive_imports WHERE id=$1",
            archive_id,
        )
    assert tuple(row[key] for key in ("status", "row_count", "processed_through")) == (
        "completed",
        2,
        result.processed_through,
    )
    assert row["completed_at"] is not None


@pytest.mark.database
@pytest.mark.asyncio
async def test_archive_retry_is_sanitized_due_and_stale_claims_recover(
    archive_db: tuple[asyncpg.Pool, int],
) -> None:
    pool, instrument_id = archive_db
    repository = ArchiveImportRepository(pool)
    archive_id = await repository.register(_registration(instrument_id))
    now = datetime(2026, 9, 9, tzinfo=UTC)
    await repository.claim_due(now)
    retry_at = now + timedelta(minutes=5)
    await repository.mark_retry(archive_id, retry_at, "secret=abc bad error")
    assert await repository.claim_due(now) == ()
    retried = await repository.claim_due(retry_at)
    assert retried[0].attempt_count == 2

    async with pool.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT last_error FROM archive_imports WHERE id=$1", archive_id
            )
            == "archive_failed"
        )
        await connection.execute(
            "UPDATE archive_imports SET updated_at=$2 WHERE id=$1",
            archive_id,
            now - timedelta(hours=2),
        )
    assert await repository.recover_abandoned(now - timedelta(hours=1)) == 1
    async with pool.acquire() as connection:
        row = await connection.fetchrow(
            "SELECT status,last_error,next_attempt_at FROM archive_imports WHERE id=$1", archive_id
        )
    assert tuple(row.values()) == ("failed", "archive_claim_stale", None)


class _FixtureDownloader:
    def __init__(self, verified: VerifiedArchive) -> None:
        self.verified = verified
        self.discarded: list[Path] = []

    async def fetch_checksum(self, _archive: ArchiveObject) -> str:
        return self.verified.actual_sha256

    async def fetch(self, _archive: ArchiveObject, expected_sha256: str) -> VerifiedArchive:
        assert expected_sha256 == self.verified.actual_sha256
        return self.verified

    async def discard(self, path: Path) -> None:
        self.discarded.append(path)


@pytest.mark.database
@pytest.mark.parametrize("minute_only", [False, True])
async def test_archive_training_prepares_minutes_without_coarse_replay(
    archive_db, tmp_path, minute_only
):
    pool, instrument_id = archive_db
    start = datetime(2020, 1, 1, tzinfo=UTC)
    path = tmp_path / "BTCUSDT-aggTrades-2020-01-01.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("BTCUSDT-aggTrades-2020-01-01.csv", "1,100,2,1,2,1577836800000,false\n")
    checksum = hashlib.sha256(path.read_bytes()).hexdigest()
    downloader = _FixtureDownloader(VerifiedArchive(path, checksum, path.stat().st_size))
    imports = ArchiveImportRepository(pool)
    await imports.register(
        replace(
            _registration(instrument_id),
            period_kind=ArchivePeriodKind.DAILY,
            period_end=start + timedelta(days=1),
            source_url="https://data.binance.vision/BTCUSDT-aggTrades-2020-01-01.zip",
        )
    )
    worker = ArchiveWorker(
        pool,
        imports,
        StatisticsRepository(),
        downloader,
        retention=StatisticsRetentionPolicy(),
        feature_schema_version=1,
        required_namespaces=frozenset({"trades"}),
        minute_only=minute_only,
    )
    assert await worker.run_once(start + timedelta(days=2)) == 1
    async with pool.acquire() as connection:
        counts = dict(
            await connection.fetch(
                "SELECT duration_code,count(*)::int FROM market_statistics GROUP BY duration_code"
            )
        )
        assert counts == ({"PT1M": 1440} if minute_only else {"PT1M": 1440, "PT1H": 24, "P1D": 1})
        assert await connection.fetchval("SELECT count(*) FROM market_trades") == 0
        assert await connection.fetchval("SELECT status FROM archive_imports") == "completed"
        features = json.loads(
            await connection.fetchval(
                "SELECT features->'trades' FROM market_statistics "
                "WHERE duration_code='PT1M' AND start_time=$1",
                start,
            )
        )
        assert features["aggregate_event_count"] == 1
        assert features["underlying_trade_count"] == 2


@pytest.mark.database
async def test_eol_children_rebuild_from_aligned_archive_without_raw(
    archive_db: tuple[asyncpg.Pool, int],
    tmp_path: Path,
) -> None:
    from historian.domain.statistics import bucket_for

    pool, instrument_id = archive_db
    csv_path = Path(__file__).parents[1] / "fixtures/binance/archive/usdm_monthly.csv"
    zip_path = tmp_path / "source.zip"
    with zipfile.ZipFile(zip_path, "w") as archive_zip:
        archive_zip.write(csv_path, "BTCUSDT-aggTrades-2020-01.csv")
    checksum = hashlib.sha256(zip_path.read_bytes()).hexdigest()
    downloader = _FixtureDownloader(VerifiedArchive(zip_path, checksum, zip_path.stat().st_size))
    imports = ArchiveImportRepository(pool)
    await imports.register(_registration(instrument_id))
    worker = ArchiveWorker(
        pool,
        imports,
        StatisticsRepository(pool),
        downloader,
        retention=StatisticsRetentionPolicy(
            {
                DurationCode.PT1M: 1,
                DurationCode.PT1H: 1,
                DurationCode.P1D: None,
                DurationCode.P1W: None,
                DurationCode.P1M: None,
                DurationCode.P1Y: None,
            }
        ),
        feature_schema_version=1,
        required_namespaces=frozenset({"trades"}),
    )
    now = datetime(2026, 9, 9, tzinfo=UTC)
    assert await worker.run_once(now) == 1
    bucket = bucket_for(DurationCode.P1D, datetime(2020, 1, 1, tzinfo=UTC))
    async with pool.acquire() as connection:
        await connection.execute("DELETE FROM market_statistics WHERE duration_code='P1D'")
    assert await worker.recompute_bucket(instrument_id, bucket, 1, now) is True
    async with pool.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM market_trades") == 0
        assert (
            await connection.fetchval(
                "SELECT coverage->'trades'->>'source_checksum' FROM market_statistics "
                "WHERE duration_code='P1D' AND start_time=$1",
                bucket.start,
            )
            == checksum
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_archive_worker_writes_only_retained_verified_statistics(
    archive_db: tuple[asyncpg.Pool, int], tmp_path: Path
) -> None:
    pool, instrument_id = archive_db
    csv_path = Path(__file__).parents[1] / "fixtures/binance/archive/usdm_monthly.csv"
    zip_path = tmp_path / "BTCUSDT-aggTrades-2020-01.zip"
    with zipfile.ZipFile(zip_path, "w") as archive_zip:
        archive_zip.write(csv_path, "BTCUSDT-aggTrades-2020-01.csv")
    checksum = hashlib.sha256(zip_path.read_bytes()).hexdigest()
    downloader = _FixtureDownloader(VerifiedArchive(zip_path, checksum, zip_path.stat().st_size))
    imports = ArchiveImportRepository(pool)
    await imports.register(_registration(instrument_id))
    retention = StatisticsRetentionPolicy(
        {
            DurationCode.PT1M: 90,
            DurationCode.PT1H: 730,
            DurationCode.P1D: None,
            DurationCode.P1W: None,
            DurationCode.P1M: None,
            DurationCode.P1Y: None,
        }
    )
    worker = ArchiveWorker(
        pool,
        imports,
        StatisticsRepository(),
        downloader,
        retention=retention,
        feature_schema_version=2,
        required_namespaces=frozenset({"trades"}),
        batch_size=500,
    )

    assert await worker.run_once(datetime(2026, 9, 9, tzinfo=UTC)) == 1

    async with pool.acquire() as connection:
        counts = dict(
            await connection.fetch(
                "SELECT duration_code,count(*)::int AS count FROM market_statistics "
                "GROUP BY duration_code"
            )
        )
        raw_count = await connection.fetchval("SELECT count(*) FROM market_trades")
        month = await connection.fetchrow(
            "SELECT features->'trades' AS features,coverage->'trades' AS coverage "
            "FROM market_statistics WHERE duration_code='P1M'"
        )
        status = await connection.fetchval(
            "SELECT status FROM archive_imports WHERE instrument_id=$1", instrument_id
        )
        assert (
            await connection.fetchval("SELECT min(feature_schema_version) FROM market_statistics")
            == 2
        )
    assert "PT1M" not in counts
    assert "PT1H" not in counts
    assert counts["P1D"] == 31
    assert counts["P1M"] == 1
    assert raw_count == 0
    assert json.loads(month["features"])["aggregate_event_count"] == 2
    assert json.loads(month["coverage"])["terminal"] is True
    assert json.loads(month["coverage"])["source_checksum"] == checksum
    assert json.loads(month["coverage"])["archive_import_ids"]
    assert status == "completed"
    assert downloader.discarded == [zip_path]
    snapshot = await ArchiveImportPlanningState(pool, downloader).inspect(
        ArchiveObject(
            instrument_id,
            MarketType.USD_M_PERPETUAL,
            "BTCUSDT",
            ArchivePeriodKind.MONTHLY,
            datetime(2020, 1, 1, tzinfo=UTC),
            datetime(2020, 2, 1, tzinfo=UTC),
            _registration(instrument_id).source_url,
            _registration(instrument_id).source_url + ".CHECKSUM",
            zip_path.stat().st_size,
        ),
        feature_schema_version=2,
    )
    assert snapshot.completed_checksum == checksum
    assert DurationCode.P1D in snapshot.completed_durations
    assert DurationCode.PT1H not in snapshot.completed_durations
    assert await worker.run_once(datetime(2026, 9, 9, tzinfo=UTC)) == 0

    with zipfile.ZipFile(zip_path, "w") as archive_zip:
        archive_zip.writestr(
            "BTCUSDT-aggTrades-2020-01.csv",
            csv_path.read_text() + "3,120,1,4,4,1580515199500,false,true\n",
        )
    changed_checksum = hashlib.sha256(zip_path.read_bytes()).hexdigest()
    downloader.verified = VerifiedArchive(zip_path, changed_checksum, zip_path.stat().st_size)
    async with pool.acquire() as connection:
        archive_id = await connection.fetchval("SELECT id FROM archive_imports")
    await imports.mark_stale(archive_id, changed_checksum)
    assert await worker.run_once(datetime(2026, 9, 9, tzinfo=UTC)) == 1
    async with pool.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT (features->'trades'->>'aggregate_event_count')::int "
                "FROM market_statistics WHERE duration_code='P1M'"
            )
            == 3
        )
        day_computed_at = await connection.fetchval(
            "SELECT min(computed_at) FROM market_statistics WHERE duration_code='P1D'"
        )
    retention.days[DurationCode.PT1H] = None
    await imports.register(_registration(instrument_id))
    assert await worker.run_once(datetime(2026, 9, 9, tzinfo=UTC)) == 1
    async with pool.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM market_statistics WHERE duration_code='PT1H'"
            )
            == 744
        )
        assert (
            await connection.fetchval(
                "SELECT min(computed_at) FROM market_statistics WHERE duration_code='P1D'"
            )
            == day_computed_at
        )


def test_archive_streaming_reducer_memory_is_independent_of_source_row_count() -> None:
    start = datetime(2020, 1, 1, tzinfo=UTC)
    reducer = _StreamingBucketReducer(DurationCode.P1D, start, start + timedelta(days=1))
    tracemalloc.start()
    try:
        for sequence in range(20_000):
            trade = AggTrade(
                1,
                start,
                sequence,
                sequence,
                sequence,
                Decimal("100"),
                Decimal("1"),
                Decimal("100"),
                False,
                "rest_repair",
                start,
            )
            assert tuple(reducer.add(trade)) == ()
        _, peak = tracemalloc.get_traced_memory()
        result = tuple(reducer.finish())[0]
    finally:
        tracemalloc.stop()
    assert result.features.aggregate_event_count == 20_000
    assert result.features.underlying_trade_count == 20_000
    assert peak < 512 * 1024


@pytest.mark.database
@pytest.mark.asyncio
async def test_archive_parent_crossing_sources_is_not_published_until_complete(
    archive_db: tuple[asyncpg.Pool, int], tmp_path: Path
) -> None:
    pool, instrument_id = archive_db
    imports = ArchiveImportRepository(pool)
    january = _registration(instrument_id)
    february = replace(
        january,
        period_start=datetime(2020, 2, 1, tzinfo=UTC),
        period_end=datetime(2020, 3, 1, tzinfo=UTC),
        source_url="https://data.binance.vision/BTCUSDT-aggTrades-2020-02.zip",
    )
    files: dict[str, VerifiedArchive] = {}
    for registration, payload in (
        (january, "1,100,2,1,2,1580515199000,false,true\n"),
        (february, ""),
    ):
        path = tmp_path / registration.source_url.rsplit("/", 1)[1]
        with zipfile.ZipFile(path, "w") as archive_zip:
            archive_zip.writestr(path.stem + ".csv", payload)
        files[registration.source_url] = VerifiedArchive(
            path, hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_size
        )

    class Downloader:
        async def fetch_checksum(self, archive: ArchiveObject) -> str:
            return files[archive.source_url].actual_sha256

        async def fetch(self, archive: ArchiveObject, expected_sha256: str) -> VerifiedArchive:
            assert expected_sha256 == files[archive.source_url].actual_sha256
            return files[archive.source_url]

        async def discard(self, path: Path) -> None:
            pass

    retention = StatisticsRetentionPolicy(
        {
            duration: 1
            if duration in (DurationCode.PT1M, DurationCode.PT1H, DurationCode.P1D)
            else None
            for duration in DurationCode
        }
    )
    worker = ArchiveWorker(
        pool,
        imports,
        StatisticsRepository(),
        Downloader(),
        retention=retention,
        feature_schema_version=1,
        required_namespaces=frozenset({"trades"}),
    )
    now = datetime(2026, 9, 9, tzinfo=UTC)
    await imports.register(january)
    assert await worker.run_once(now) == 1
    parent_start = datetime(2020, 1, 27, tzinfo=UTC)
    async with pool.acquire() as connection:
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM market_statistics "
                "WHERE duration_code='P1W' AND start_time=$1",
                parent_start,
            )
            == 0
        )
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM market_statistics WHERE duration_code='P1D'"
            )
            == 0
        )
    await imports.register(february)
    assert await worker.run_once(now) == 1
    async with pool.acquire() as connection:
        row = await connection.fetchrow(
            "SELECT features->'trades' AS features,coverage->'trades' AS coverage "
            "FROM market_statistics WHERE duration_code='P1W' AND start_time=$1",
            parent_start,
        )
    assert row is not None
    assert json.loads(row["features"])["aggregate_event_count"] == 1
    coverage = json.loads(row["coverage"])
    assert len(coverage["archive_import_ids"]) == 2
    assert (
        coverage["source_checksum"]
        == hashlib.sha256(
            "".join(files[item.source_url].actual_sha256 for item in (january, february)).encode()
        ).hexdigest()
    )


def _write(instrument_id: int, *, terminal: bool = True) -> TradeNamespaceWrite:
    start = datetime(2025, 1, 1, tzinfo=UTC)
    return TradeNamespaceWrite(
        instrument_id=instrument_id,
        bucket=Bucket(DurationCode.PT1M, start, start + timedelta(minutes=1)),
        feature_schema_version=1,
        source_cutoff=start + timedelta(seconds=50),
        features=TradeFeatures(
            open=Decimal("100.00"),
            high=Decimal("110"),
            low=Decimal("100"),
            close=Decimal("110.0"),
            vwap=Decimal("106.6666666666666666666666667"),
            base_volume=Decimal("3.0"),
            quote_volume=Decimal("320.00"),
            taker_buy_base_volume=Decimal("1"),
            taker_sell_base_volume=Decimal("2"),
            aggregate_event_count=2,
            underlying_trade_count=4,
            first_sequence=11,
            last_sequence=12,
            min_quantity=Decimal("1"),
            max_quantity=Decimal("2"),
            mean_quantity=Decimal("1.5"),
            min_notional=Decimal("100"),
            max_notional=Decimal("220"),
            mean_notional=Decimal("160"),
        ),
        coverage=TradeCoverage(
            state="verified" if terminal else "provisional",
            terminal=terminal,
            complete=terminal,
            source="binance_archive" if terminal else "live_recent",
            source_checksum="a" * 64 if terminal else None,
            archive_import_ids=("00000000-0000-0000-0000-000000000001",) if terminal else (),
            first_event_time=start + timedelta(seconds=10),
            last_event_time=start + timedelta(seconds=40),
            known_gap_ids=(),
        ),
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_statistics_replace_is_canonical_idempotent_and_preserves_siblings(
    statistics_db: tuple[str, asyncpg.Connection, int],
) -> None:
    _, connection, instrument_id = statistics_db
    write = _write(instrument_id)
    sibling_cutoff = write.bucket.end
    await connection.execute(
        "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
        "feature_schema_version,source_cutoff,features,coverage) VALUES($1,'PT1M',$2,$3,1,$3,"
        '\'{"candles":{"close":"99"}}\'::jsonb,'
        '\'{"candles":{"terminal":true,"source_cutoff":"2025-01-01T00:01:00Z"}}\'::jsonb)',
        instrument_id,
        write.bucket.start,
        write.bucket.end,
    )
    repository = StatisticsRepository()

    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection, write, required_namespaces=frozenset({"trades", "candles"})
        )
    first = await connection.fetchrow(
        "SELECT features::text,coverage::text,source_cutoff,is_final FROM market_statistics"
    )
    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection, write, required_namespaces=frozenset({"trades", "candles"})
        )
    retry = await connection.fetchrow(
        "SELECT features::text,coverage::text,source_cutoff,is_final FROM market_statistics"
    )

    features = json.loads(first["features"])
    coverage = json.loads(first["coverage"])
    assert retry["features"] == first["features"]
    assert retry["coverage"] == first["coverage"]
    assert features["candles"] == {"close": "99"}
    assert features["trades"]["open"] == "100"
    assert coverage["trades"]["source_cutoff"] == "2025-01-01T00:00:50Z"
    assert first["source_cutoff"] == sibling_cutoff
    assert first["is_final"] is True
    children = await repository.load_children(
        connection,
        instrument_id=instrument_id,
        child_duration=DurationCode.PT1M,
        start=write.bucket.start,
        end=write.bucket.end,
        feature_schema_version=1,
    )
    assert children == (write,)

    changed = replace(
        write,
        features=replace(write.features, close=Decimal("90"), quote_volume=Decimal("300")),
        coverage=replace(write.coverage, terminal=False, state="provisional", complete=False),
    )
    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection, changed, required_namespaces=frozenset({"trades", "candles"})
        )
    updated = await connection.fetchrow(
        "SELECT features::text,coverage::text,is_final FROM market_statistics"
    )
    assert json.loads(updated["features"])["trades"]["quote_volume"] == "300"
    assert json.loads(updated["features"])["candles"] == {"close": "99"}
    assert updated["is_final"] is False

    missing_sibling = replace(
        write,
        bucket=Bucket(
            DurationCode.PT1M,
            write.bucket.end,
            write.bucket.end + timedelta(minutes=1),
        ),
        source_cutoff=write.bucket.end + timedelta(seconds=50),
        coverage=replace(
            write.coverage,
            first_event_time=write.bucket.end + timedelta(seconds=10),
            last_event_time=write.bucket.end + timedelta(seconds=40),
        ),
    )
    async with connection.transaction():
        await repository.replace_trades_namespace(
            connection,
            missing_sibling,
            required_namespaces=frozenset({"trades", "candles"}),
        )
    assert (
        await connection.fetchval(
            "SELECT is_final FROM market_statistics WHERE start_time=$1",
            missing_sibling.bucket.start,
        )
        is False
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_statistics_same_key_writers_serialize(
    statistics_db: tuple[str, asyncpg.Connection, int],
) -> None:
    dsn, first_connection, instrument_id = statistics_db
    second_connection = await asyncpg.connect(dsn)
    repository = StatisticsRepository()
    first_write = _write(instrument_id)
    second_write = replace(first_write, features=replace(first_write.features, close=Decimal("90")))
    first_transaction = first_connection.transaction()
    await first_transaction.start()
    await repository.replace_trades_namespace(
        first_connection, first_write, required_namespaces=frozenset({"trades"})
    )

    async def replace_second() -> None:
        async with second_connection.transaction():
            await repository.replace_trades_namespace(
                second_connection,
                second_write,
                required_namespaces=frozenset({"trades"}),
            )

    second_task = asyncio.create_task(replace_second())
    await asyncio.sleep(0.05)
    assert not second_task.done()
    await first_transaction.commit()
    await asyncio.wait_for(second_task, timeout=2)
    try:
        stored_close = await second_connection.fetchval(
            "SELECT features->'trades'->>'close' FROM market_statistics"
        )
        assert stored_close == "90"
    finally:
        await second_connection.close()


@pytest.mark.database
@pytest.mark.asyncio
async def test_statistics_rejects_unaligned_or_non_utc_buckets_before_sql(
    statistics_db: tuple[str, asyncpg.Connection, int],
) -> None:
    _, connection, instrument_id = statistics_db
    write = _write(instrument_id)
    repository = StatisticsRepository()
    unaligned = replace(
        write,
        bucket=replace(
            write.bucket,
            start=write.bucket.start + timedelta(seconds=1),
        ),
    )
    non_utc = replace(write, source_cutoff=write.source_cutoff.replace(tzinfo=None))

    with pytest.raises(ValueError, match="bucket_must_be_aligned"):
        await repository.replace_trades_namespace(
            connection, unaligned, required_namespaces=frozenset({"trades"})
        )
    with pytest.raises(ValueError, match="timestamp_must_be_utc"):
        await repository.replace_trades_namespace(
            connection, non_utc, required_namespaces=frozenset({"trades"})
        )
