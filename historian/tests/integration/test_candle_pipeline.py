import asyncio
import json
import os
import zipfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.market import Candle, FeedType, MarketType
from historian.domain.statistics import DurationCode
from historian.exchanges.binance.archive.catalog import ArchiveObject, ArchivePeriodKind
from historian.exchanges.binance.archive.download import VerifiedArchive
from historian.ingestion.base import StreamBinding
from historian.ingestion.tasks.candle_archive import CandleArchiveWorker
from historian.ingestion.tasks.candles import CandlePipeline
from historian.repositories.archive_imports import (
    ArchiveImportPlanningState,
    ArchiveImportRepository,
    ArchiveRegistration,
)
from historian.repositories.candles import CandleBatchWriter, CandleRepository
from historian.repositories.checkpoints import CanonicalBatch, CheckpointToken, IngestionUnitOfWork
from historian.repositories.gaps import GapRepository
from historian.runtime.models import StreamRequirement


class Pool:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        yield self.connection


@pytest.fixture
async def candle_db():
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
        yield connection, int(instrument_id)
    finally:
        await connection.close()


def make_candle(instrument_id: int, minute: int, *, priority: int = 20) -> Candle:
    opened = datetime(2026, 1, 1, 0, minute, tzinfo=UTC)
    return Candle(
        instrument_id,
        60,
        opened,
        opened + timedelta(seconds=59, milliseconds=999),
        Decimal("1"),
        Decimal("30"),
        Decimal("1"),
        Decimal(str(priority)),
        Decimal("3"),
        Decimal("4"),
        5,
        Decimal("1"),
        Decimal("2"),
        True,
        "exchange_rest" if priority == 20 else "exchange_ws",
        priority,
        opened + timedelta(minutes=2),
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_candle_pipeline_commits_rows_and_dirty_checkpoint_atomically(candle_db) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    pipeline = CandlePipeline(
        ingestion_uow=IngestionUnitOfWork(pool),
        candle_writer=CandleBatchWriter(),
        candle_repository=CandleRepository(pool),
        gaps=GapRepository(pool),
        recent_window=timedelta(minutes=2),
    )
    binding = StreamBinding(
        StreamRequirement("p:spot:BTC/USDT:candle", "p", True, 120, 30),
        instrument_id,
        MarketType.SPOT,
        "BTC/USDT",
        FeedType.CANDLE,
    )

    class Source:
        async def fetch(self, **kwargs):
            for minute in (0, 1):
                yield make_candle(instrument_id, minute)

    updates = []
    await pipeline.catch_up(
        binding,
        datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
        Source(),
        lambda key, progress: _append(updates, (key, progress)),
    )
    count = await connection.fetchval("SELECT count(*) FROM market_candles")
    payload = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key=$1",
            binding.requirement.stream_key,
        )
    )
    assert count == 2
    assert payload["statistics_dirty_v1"] == [
        {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:02:00Z"}
    ]
    assert updates[-1][1].catchup_complete is True


@pytest.mark.database
@pytest.mark.asyncio
async def test_uow_merges_dirty_ranges_from_the_locked_checkpoint(candle_db) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    uow = IngestionUnitOfWork(pool)
    stream_key = "p:spot:BTC/USDT:candle"
    first = make_candle(instrument_id, 0)
    second = make_candle(instrument_id, 1)
    await uow.commit(
        CanonicalBatch(
            stream_key,
            instrument_id,
            FeedType.CANDLE,
            (first,),
            CheckpointToken(first.open_time, None, {"cursor": "first"}),
            first.open_time,
            first.open_time + timedelta(minutes=1),
        ),
        CandleBatchWriter(),
    )
    await uow.commit(
        CanonicalBatch(
            stream_key,
            instrument_id,
            FeedType.CANDLE,
            (second,),
            CheckpointToken(second.open_time, None, {"cursor": "second"}),
            first.open_time + timedelta(seconds=30),
            second.open_time + timedelta(minutes=1),
        ),
        CandleBatchWriter(),
    )

    payload = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key=$1",
            stream_key,
        )
    )
    assert payload["cursor"] == "second"
    assert payload["statistics_dirty_generation"] == 2
    assert payload["statistics_dirty_v1"] == [
        {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:02:00Z"}
    ]
    assert [item["generation"] for item in payload["statistics_dirty_appends_v1"]] == [1, 2]


@pytest.mark.database
@pytest.mark.asyncio
async def test_uow_stale_incoming_dirty_payload_cannot_truncate_locked_range(
    candle_db,
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    stream_key = "p:spot:BTC/USDT:candle"
    position = datetime(2026, 1, 1, 0, 9, tzinfo=UTC)
    await connection.execute(
        """
        INSERT INTO collector_checkpoints(
            stream_key,instrument_id,feed_type,last_event_time,checkpoint
        ) VALUES($1,$2,'candle',$3,$4::jsonb)
        """,
        stream_key,
        instrument_id,
        position,
        json.dumps(
            {
                "cursor": "locked",
                "statistics_dirty_v1": [
                    {
                        "start": "2026-01-01T00:00:00Z",
                        "end": "2026-01-01T00:10:00Z",
                    }
                ],
            }
        ),
    )
    stale = {
        "cursor": "incoming",
        "statistics_dirty_generation": 99,
        "statistics_dirty_appends_v1": [
            {"generation": 99, "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:02:00Z"}
        ],
        "statistics_dirty_v1": [{"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:02:00Z"}],
    }

    await IngestionUnitOfWork(pool).commit(
        CanonicalBatch(
            stream_key,
            instrument_id,
            FeedType.CANDLE,
            (),
            CheckpointToken(position, None, stale),
        ),
        CandleBatchWriter(),
    )

    payload = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key=$1",
            stream_key,
        )
    )
    assert payload == {
        "cursor": "incoming",
        "statistics_dirty_v1": [{"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:10:00Z"}],
    }

    await connection.execute(
        "UPDATE collector_checkpoints SET checkpoint=$2::jsonb WHERE stream_key=$1",
        stream_key,
        json.dumps(
            {
                "cursor": "cleared",
                "statistics_dirty_v1": [
                    {
                        "start": "2026-01-01T00:05:00Z",
                        "end": "2026-01-01T00:10:00Z",
                    }
                ],
            }
        ),
    )
    await IngestionUnitOfWork(pool).commit(
        CanonicalBatch(
            stream_key,
            instrument_id,
            FeedType.CANDLE,
            (),
            CheckpointToken(position, None, stale),
            datetime(2026, 1, 1, 0, 11, tzinfo=UTC),
            datetime(2026, 1, 1, 0, 12, tzinfo=UTC),
        ),
        CandleBatchWriter(),
    )
    payload = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key=$1",
            stream_key,
        )
    )
    assert payload["statistics_dirty_v1"] == [
        {"start": "2026-01-01T00:05:00Z", "end": "2026-01-01T00:10:00Z"},
        {"start": "2026-01-01T00:11:00Z", "end": "2026-01-01T00:12:00Z"},
    ]


async def _append(target: list[object], value: object) -> None:
    target.append(value)


def _registration(instrument_id: int, *, data_type: str = "klines") -> ArchiveRegistration:
    return ArchiveRegistration(
        instrument_id=instrument_id,
        data_type=data_type,
        resolution="1m" if data_type == "klines" else "",
        period_kind=ArchivePeriodKind.DAILY,
        period_start=datetime(2026, 1, 1, tzinfo=UTC),
        period_end=datetime(2026, 1, 2, tzinfo=UTC),
        source_url=(
            "https://unit.test/BTCUSDT-1m-2026-01-01.zip"
            if data_type == "klines"
            else "https://unit.test/BTCUSDT-aggTrades-2026-01-01.zip"
        ),
        content_length=123,
    )


def _kline_zip(path: Path, closes: tuple[str, ...]) -> VerifiedArchive:
    rows = []
    for minute, close in enumerate(closes):
        opened = datetime(2026, 1, 1, 0, minute, tzinfo=UTC)
        open_us = int(opened.timestamp() * 1_000_000)
        close_us = open_us + 60_000_000 - 1
        rows.append(f"{open_us},10,30,1,{close},3,{close_us},4,5,1,2,0\n")
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("BTCUSDT-1m-2026-01-01.csv", "".join(rows))
    return VerifiedArchive(path=path, actual_sha256="a" * 64, byte_count=path.stat().st_size)


class ArchiveDownloader:
    def __init__(self, verified: VerifiedArchive, checksum: str = "a" * 64) -> None:
        self.verified = verified
        self.checksum = checksum
        self.fetches = 0
        self.discarded: list[Path] = []

    async def fetch_checksum(self, archive) -> str:
        return self.checksum

    async def fetch(self, archive, expected_sha256: str) -> VerifiedArchive:
        self.fetches += 1
        return VerifiedArchive(
            path=self.verified.path,
            actual_sha256=expected_sha256,
            byte_count=self.verified.byte_count,
        )

    async def discard(self, path: Path) -> None:
        self.discarded.append(path)


class CountingImports(ArchiveImportRepository):
    def __init__(self, pool) -> None:
        super().__init__(pool)
        self.completions = 0

    async def mark_completed(self, connection, claim_id, result) -> None:
        self.completions += 1
        await super().mark_completed(connection, claim_id, result)


class FinalFailImports(ArchiveImportRepository):
    async def mark_completed(self, connection, claim_id, result) -> None:
        raise OSError("fixture finalization failure")


@pytest.mark.database
@pytest.mark.asyncio
async def test_candle_archive_is_kline_only_and_finalizes_exact_batch_once(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = CountingImports(pool)
    agg_id = await imports.register(_registration(instrument_id, data_type="aggTrades"))
    kline_id = await imports.register(_registration(instrument_id))
    downloader = ArchiveDownloader(_kline_zip(tmp_path / "candles.zip", ("11", "12")))
    worker = CandleArchiveWorker(pool, imports, downloader, batch_size=2)

    assert await worker.run_once(datetime(2026, 2, 1, tzinfo=UTC)) == 1

    rows = await connection.fetch(
        "SELECT id,data_type,resolution,status,row_count,min_event_time,max_event_time "
        "FROM archive_imports ORDER BY data_type"
    )
    by_id = {row["id"]: row for row in rows}
    identity = tuple(
        by_id[kline_id][key] for key in ("data_type", "resolution", "status", "row_count")
    )
    assert identity == (
        "klines",
        "1m",
        "completed",
        2,
    )
    assert by_id[kline_id]["min_event_time"] == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    assert by_id[kline_id]["max_event_time"] == datetime(2026, 1, 1, 0, 1, tzinfo=UTC)
    assert by_id[agg_id]["status"] == "pending"
    assert imports.completions == 1
    assert downloader.discarded == [downloader.verified.path]


@pytest.mark.database
@pytest.mark.asyncio
async def test_same_checksum_skips_only_with_complete_closed_raw_count(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = ArchiveImportRepository(pool)
    registration = _registration(instrument_id)
    await imports.register(registration)
    downloader = ArchiveDownloader(_kline_zip(tmp_path / "candles.zip", ("11", "12")))
    worker = CandleArchiveWorker(pool, imports, downloader, batch_size=2)
    now = datetime(2026, 2, 1, tzinfo=UTC)
    assert await worker.run_once(now) == 1
    assert downloader.fetches == 1

    await imports.register(registration)
    assert await worker.run_once(now + timedelta(minutes=1)) == 1
    assert downloader.fetches == 1

    await connection.execute(
        "DELETE FROM market_candles WHERE instrument_id=$1 AND open_time=$2",
        instrument_id,
        datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
    )
    await imports.register(registration)
    assert await worker.run_once(now + timedelta(minutes=2)) == 1
    assert downloader.fetches == 2
    assert (
        await connection.fetchval(
            "SELECT count(*) FROM market_candles WHERE instrument_id=$1 AND is_closed",
            instrument_id,
        )
        == 2
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_kline_planning_state_reuses_completed_same_checksum_raw(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = ArchiveImportRepository(pool)
    registration = _registration(instrument_id)
    await imports.register(registration)
    downloader = ArchiveDownloader(_kline_zip(tmp_path / "candles.zip", ("11", "12")))
    worker = CandleArchiveWorker(pool, imports, downloader, batch_size=2)
    assert await worker.run_once(datetime(2026, 2, 1, tzinfo=UTC)) == 1

    snapshot = await ArchiveImportPlanningState(pool, downloader).inspect(
        ArchiveObject(
            instrument_id,
            MarketType.SPOT,
            "BTCUSDT",
            registration.period_kind,
            registration.period_start,
            registration.period_end,
            registration.source_url,
            registration.source_url + ".CHECKSUM",
            registration.content_length,
            data_type="klines",
            resolution="1m",
        ),
        feature_schema_version=1,
    )

    assert snapshot.completed_checksum == "a" * 64
    assert snapshot.completed_durations == frozenset({DurationCode.PT1M})


@pytest.mark.database
@pytest.mark.asyncio
async def test_changed_checksum_reconciles_but_newer_authoritative_row_wins(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = ArchiveImportRepository(pool)
    registration = _registration(instrument_id)
    await imports.register(registration)
    first = ArchiveDownloader(_kline_zip(tmp_path / "first.zip", ("11",)))
    worker = CandleArchiveWorker(pool, imports, first)
    first_now = datetime(2026, 2, 1, tzinfo=UTC)
    assert await worker.run_once(first_now) == 1

    await imports.register(registration)
    second = ArchiveDownloader(_kline_zip(tmp_path / "second.zip", ("12",)), checksum="b" * 64)
    worker = CandleArchiveWorker(pool, imports, second)
    assert await worker.run_once(first_now + timedelta(days=1)) == 1
    assert await connection.fetchval(
        "SELECT close FROM market_candles WHERE instrument_id=$1", instrument_id
    ) == Decimal("12")
    assert await connection.fetchval("SELECT actual_sha256 FROM archive_imports") == "b" * 64

    authoritative = make_candle(instrument_id, 0)
    authoritative = replace(
        authoritative,
        close=Decimal("29"),
        source="exchange_rest",
        source_priority=20,
        received_time=first_now + timedelta(days=3),
    )
    await CandleBatchWriter().write(connection, [authoritative])
    await imports.register(registration)
    third = ArchiveDownloader(_kline_zip(tmp_path / "third.zip", ("13",)), checksum="c" * 64)
    assert (
        await CandleArchiveWorker(pool, imports, third).run_once(first_now + timedelta(days=2)) == 1
    )
    stored = await connection.fetchrow(
        "SELECT close,source,received_time FROM market_candles WHERE instrument_id=$1",
        instrument_id,
    )
    assert tuple(stored.values()) == (
        authoritative.close,
        "exchange_rest",
        authoritative.received_time,
    )
    assert await connection.fetchval("SELECT actual_sha256 FROM archive_imports") == "c" * 64
    assert (
        await connection.fetchval(
            "SELECT count(*) FROM market_statistics WHERE instrument_id=$1", instrument_id
        )
        == 0
    )
    dirty = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key=$1",
            f"archive:{instrument_id}:candle",
        )
    )
    assert dirty["statistics_dirty_v1"] == [
        {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:01:00Z"}
    ]


class FailingWriter:
    async def write(self, connection, records) -> int:
        await CandleBatchWriter().write(connection, records)
        raise OSError("fixture failure")


class BlockingWriter:
    def __init__(self) -> None:
        self.started = asyncio.Event()

    async def write(self, connection, records) -> int:
        self.started.set()
        await asyncio.Event().wait()
        return 0


class FailSecondBatchWriter:
    def __init__(self) -> None:
        self.calls = 0

    async def write(self, connection, records) -> int:
        self.calls += 1
        if self.calls == 2:
            raise OSError("fixture mid-file failure")
        return await CandleBatchWriter().write(connection, records)


class FailThirdBatchWriter:
    def __init__(self) -> None:
        self.calls = 0

    async def write(self, connection, records) -> int:
        self.calls += 1
        if self.calls == 3:
            raise OSError("fixture third-batch failure")
        return await CandleBatchWriter().write(connection, records)


@pytest.mark.database
@pytest.mark.asyncio
async def test_archive_keeps_zip_and_rolls_back_candles_when_progress_commit_fails(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = ArchiveImportRepository(pool)
    await imports.register(_registration(instrument_id))
    downloader = ArchiveDownloader(_kline_zip(tmp_path / "candles.zip", ("11",)))
    worker = CandleArchiveWorker(pool, imports, downloader, candle_writer=FailingWriter())

    assert await worker.run_once(datetime(2026, 2, 1, tzinfo=UTC)) == 0
    assert await connection.fetchval("SELECT count(*) FROM market_candles") == 0
    assert await connection.fetchval("SELECT status FROM archive_imports") == "failed"
    assert downloader.discarded == []


@pytest.mark.database
@pytest.mark.asyncio
async def test_archive_keeps_zip_when_final_completion_fails_after_progress(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = FinalFailImports(pool)
    await imports.register(_registration(instrument_id))
    downloader = ArchiveDownloader(_kline_zip(tmp_path / "candles.zip", ("11",)))
    worker = CandleArchiveWorker(pool, imports, downloader)

    assert await worker.run_once(datetime(2026, 2, 1, tzinfo=UTC)) == 0
    assert await connection.fetchval("SELECT count(*) FROM market_candles") == 1
    ledger = await connection.fetchrow(
        "SELECT status,row_count,processed_through FROM archive_imports"
    )
    assert tuple(ledger.values()) == (
        "failed",
        1,
        datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
    )
    assert downloader.discarded == []


@pytest.mark.database
@pytest.mark.asyncio
async def test_archive_cancellation_marks_retry_and_keeps_verified_zip(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = ArchiveImportRepository(pool)
    await imports.register(_registration(instrument_id))
    downloader = ArchiveDownloader(_kline_zip(tmp_path / "candles.zip", ("11",)))
    writer = BlockingWriter()
    worker = CandleArchiveWorker(pool, imports, downloader, candle_writer=writer)
    task = asyncio.create_task(worker.run_once(datetime(2026, 2, 1, tzinfo=UTC)))
    await writer.started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert await connection.fetchval("SELECT status FROM archive_imports") == "failed"
    assert downloader.discarded == []


@pytest.mark.database
@pytest.mark.asyncio
async def test_partial_same_checksum_progress_replays_instead_of_shortcutting(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = ArchiveImportRepository(pool)
    await imports.register(_registration(instrument_id))
    downloader = ArchiveDownloader(_kline_zip(tmp_path / "candles.zip", ("11", "12", "13")))
    now = datetime(2026, 2, 1, tzinfo=UTC)
    failed = CandleArchiveWorker(
        pool,
        imports,
        downloader,
        batch_size=2,
        candle_writer=FailSecondBatchWriter(),
    )
    assert await failed.run_once(now) == 0
    partial = await connection.fetchrow("SELECT status,row_count,completed_at FROM archive_imports")
    assert tuple(partial.values()) == ("failed", 2, None)
    assert await connection.fetchval("SELECT count(*) FROM market_candles") == 2

    replay = CandleArchiveWorker(pool, imports, downloader, batch_size=2)
    assert await replay.run_once(now + timedelta(minutes=1)) == 1
    assert downloader.fetches == 2
    assert await connection.fetchval("SELECT count(*) FROM market_candles") == 3
    complete = await connection.fetchrow(
        "SELECT status,row_count,completed_at FROM archive_imports"
    )
    assert complete["status"] == "completed"
    assert complete["row_count"] == 3
    assert complete["completed_at"] is not None


@pytest.mark.database
@pytest.mark.asyncio
async def test_multi_batch_partial_retry_resets_progress_before_full_replay(
    candle_db, tmp_path: Path
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    imports = ArchiveImportRepository(pool)
    await imports.register(_registration(instrument_id))
    downloader = ArchiveDownloader(
        _kline_zip(tmp_path / "candles.zip", ("11", "12", "13", "14", "15"))
    )
    now = datetime(2026, 2, 1, tzinfo=UTC)
    failed = CandleArchiveWorker(
        pool,
        imports,
        downloader,
        batch_size=2,
        candle_writer=FailThirdBatchWriter(),
    )
    assert await failed.run_once(now) == 0
    partial = await connection.fetchrow(
        "SELECT status,row_count,processed_through,completed_at FROM archive_imports"
    )
    assert tuple(partial.values()) == (
        "failed",
        4,
        datetime(2026, 1, 1, 0, 4, tzinfo=UTC),
        None,
    )

    replay = CandleArchiveWorker(pool, imports, downloader, batch_size=1)
    assert await replay.run_once(now + timedelta(minutes=1)) == 1
    assert downloader.fetches == 2
    assert await connection.fetchval("SELECT count(*) FROM market_candles") == 5
    complete = await connection.fetchrow(
        "SELECT status,row_count,min_event_time,max_event_time,processed_through "
        "FROM archive_imports"
    )
    assert tuple(complete.values()) == (
        "completed",
        5,
        datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 0, 4, tzinfo=UTC),
        datetime(2026, 1, 2, tzinfo=UTC),
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_catchup_replays_checkpoint_boundary_to_close_authoritative_candle(
    candle_db,
) -> None:
    connection, instrument_id = candle_db
    pool = Pool(connection)
    frontier = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    ws_open = replace(
        make_candle(instrument_id, 0, priority=10),
        is_closed=False,
        close=Decimal("10"),
    )
    stream_key = "p:spot:BTC/USDT:candle"
    await IngestionUnitOfWork(pool).commit(
        CanonicalBatch(
            stream_key,
            instrument_id,
            FeedType.CANDLE,
            (ws_open,),
            CheckpointToken(frontier, None, {}),
        ),
        CandleBatchWriter(),
    )
    pipeline = CandlePipeline(
        ingestion_uow=IngestionUnitOfWork(pool),
        candle_writer=CandleBatchWriter(),
        candle_repository=CandleRepository(pool),
        gaps=GapRepository(pool),
    )
    binding = StreamBinding(
        StreamRequirement(stream_key, "p", True, 120, 30),
        instrument_id,
        MarketType.SPOT,
        "BTC/USDT",
        FeedType.CANDLE,
    )

    class Source:
        start = None

        async def fetch(self, **kwargs):
            self.start = kwargs["start"]
            yield make_candle(instrument_id, 0, priority=20)

    source = Source()
    await pipeline.catch_up(binding, frontier, source, _append_noop)

    stored = await connection.fetchrow(
        "SELECT is_closed,source,source_priority,close FROM market_candles"
    )
    assert tuple(stored.values()) == (True, "exchange_rest", 20, Decimal("20"))
    assert source.start == frontier
    assert pipeline._gate(stream_key).is_set()


async def _append_noop(*args) -> None:
    return None
