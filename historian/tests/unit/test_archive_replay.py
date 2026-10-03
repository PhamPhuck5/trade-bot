import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4
from zipfile import ZipFile

import pytest

from historian.domain.market import MarketType
from historian.domain.statistics import DurationCode, bucket_for
from historian.exchanges.binance.archive.catalog import ArchivePeriodKind
from historian.exchanges.binance.archive.download import VerifiedArchive
from historian.ingestion.tasks.archive import ArchiveWorker
from historian.repositories.archive_imports import ArchiveClaim
from historian.repositories.statistics import StatisticsRepository
from historian.statistics.retention import StatisticsRetentionPolicy


@pytest.mark.asyncio
@pytest.mark.parametrize("complete", [True, False])
async def test_unchanged_replay_requires_all_retained_trade_minutes(complete):
    start = datetime(2020, 1, 1, tzinfo=UTC)
    checksum = "a" * 64
    claim = ArchiveClaim(
        uuid4(),
        1,
        MarketType.USD_M_PERPETUAL,
        "BTCUSDT",
        "aggTrades",
        "",
        ArchivePeriodKind.DAILY,
        start,
        start + timedelta(days=1),
        "https://data.binance.vision/BTCUSDT-aggTrades-2020-01-01.zip",
        100,
        2,
        checksum,
        checksum,
        5000,
        None,
        start + timedelta(days=2),
    )

    class Connection:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchval(self, query, instrument_id, period_start, period_end, version, digest):
            assert (instrument_id, period_start, period_end, version, digest) == (
                1,
                start,
                start + timedelta(days=1),
                1,
                checksum,
            )
            return 1440 if complete else 1439

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield Connection()

    class Imports:
        restored = False
        retried = False

        async def restore_completed_if_unchanged(self, connection, claim_id, digest):
            assert claim_id == claim.id and digest == checksum
            self.restored = True
            return True

        async def mark_retry(self, *args):
            self.retried = True

    class Downloader:
        async def fetch_checksum(self, archive):
            return checksum

        async def fetch(self, *args):
            raise OSError("fixture download unavailable")

    imports = Imports()
    worker = ArchiveWorker(
        Pool(),
        imports,
        StatisticsRepository(),
        Downloader(),
        retention=StatisticsRetentionPolicy(),
        feature_schema_version=1,
        required_namespaces=frozenset({"trades"}),
    )
    reconciled = []

    async def reconcile(*args, **kwargs):
        reconciled.append(args)
        return 0

    worker._reconciler.recompute_range = reconcile
    assert await worker._run_claim(claim, datetime(2026, 10, 1, tzinfo=UTC)) is complete
    assert imports.restored is complete
    assert imports.retried is not complete
    assert bool(reconciled) is complete
    assert not await worker._complete_unchanged_if_present(
        replace(claim, completed_at=None),
        checksum,
    )
    assert not await worker._complete_unchanged_if_present(claim, "b" * 64)


@pytest.mark.asyncio
async def test_archive_parent_scan_allows_other_workers_to_run(tmp_path):
    start = datetime(2020, 1, 1, tzinfo=UTC)
    claim = ArchiveClaim(
        uuid4(),
        1,
        MarketType.USD_M_PERPETUAL,
        "BTCUSDT",
        "aggTrades",
        "",
        ArchivePeriodKind.DAILY,
        start,
        start + timedelta(days=1),
        "https://data.binance.vision/BTCUSDT-aggTrades-2020-01-01.zip",
        100,
        1,
        "a" * 64,
        "a" * 64,
        3000,
        None,
        start + timedelta(days=2),
    )
    path = tmp_path / "source.zip"
    timestamp = int(start.timestamp() * 1000)
    with ZipFile(path, "w") as archive:
        archive.writestr(
            "BTCUSDT-aggTrades-2020-01-01.csv",
            "".join(f"{i},100,1,{i},{i},{timestamp + i},false\n" for i in range(3000)),
        )
    worker = ArchiveWorker(
        None,
        None,
        StatisticsRepository(),
        None,
        retention=StatisticsRetentionPolicy(),
        feature_schema_version=1,
        required_namespaces=frozenset({"trades"}),
    )
    heartbeat = asyncio.create_task(asyncio.sleep(0))
    try:
        write = await worker._reduce_parent(
            bucket_for(DurationCode.P1D, start),
            (claim,),
            claim,
            VerifiedArchive(path, "a" * 64, path.stat().st_size),
            start + timedelta(days=2),
            [],
        )
        assert write.features.aggregate_event_count == 3000
        assert write.features.underlying_trade_count == 3000
        assert heartbeat.done(), "archive scan starved the event loop"
    finally:
        await heartbeat
