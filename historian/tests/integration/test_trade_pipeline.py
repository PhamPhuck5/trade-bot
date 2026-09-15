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
