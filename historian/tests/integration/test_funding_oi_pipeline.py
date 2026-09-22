import asyncio
import json
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import asyncpg
import httpx
import pytest

from historian.db.migrations import MigrationRunner
from historian.domain.market import (
    FeedType,
    FundingSettlement,
    MarketType,
    OpenInterestSample,
)
from historian.exchanges.binance.models import BinanceFundingPayload
from historian.exchanges.binance.polling import BinancePollingSource
from historian.exchanges.binance.rest import BinanceRestClient
from historian.exchanges.errors import SourceContractError
from historian.ingestion.base import StreamBinding
from historian.ingestion.tasks.funding import FundingPipeline
from historian.ingestion.tasks.open_interest import OpenInterestPipeline
from historian.repositories.checkpoints import IngestionUnitOfWork
from historian.repositories.funding import FundingBatchWriter, FundingRepository
from historian.repositories.gaps import GapRepository
from historian.repositories.open_interest import OpenInterestBatchWriter, OpenInterestRepository
from historian.runtime.models import StreamPhase, StreamRequirement


class Pool:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        yield self.connection


@pytest.fixture
async def sparse_db():
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    connection = await asyncpg.connect(dsn)
    await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
    instrument_id = await connection.fetchval(
        "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,base_asset,"
        "quote_asset,status) VALUES('binance','usd_m_perpetual','BTC/USDT','BTCUSDT',"
        "'BTC','USDT','TRADING') RETURNING id"
    )
    try:
        yield connection, int(instrument_id)
    finally:
        await connection.close()


def funding(instrument_id: int, *, received: datetime, rate: str = "0.0001", mark=None):
    return FundingSettlement(
        instrument_id,
        datetime(2026, 1, 1, tzinfo=UTC),
        Decimal(rate),
        None if mark is None else Decimal(mark),
        None,
        480,
        "funding_rate_rest",
        received,
    )


def oi(
    instrument_id: int,
    *,
    received: datetime,
    value: str = "100",
    source: str = "current_poll",
    resolution: int = 60,
):
    return OpenInterestSample(
        instrument_id,
        resolution,
        datetime(2026, 1, 1, 0, 2, tzinfo=UTC),
        Decimal(value),
        None,
        source,
        10 if source == "current_poll" else 20,
        received,
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_funding_replay_enriches_nulls_and_rejects_identity_conflict(sparse_db):
    connection, instrument_id = sparse_db
    writer = FundingBatchWriter()
    now = datetime(2026, 1, 2, tzinfo=UTC)
    assert await writer.write(connection, [funding(instrument_id, received=now)]) == 1
    assert (
        await writer.write(
            connection, [funding(instrument_id, received=now + timedelta(seconds=1), mark="95000")]
        )
        == 1
    )
    assert (
        await writer.write(
            connection, [funding(instrument_id, received=now + timedelta(seconds=2), mark="95000")]
        )
        == 0
    )
    assert await connection.fetchval("SELECT mark_price FROM funding_rates") == Decimal("95000")
    with pytest.raises(SourceContractError, match="^funding_identity_conflict$"):
        await writer.write(
            connection, [funding(instrument_id, received=now + timedelta(seconds=3), rate="0.2")]
        )


@pytest.mark.database
@pytest.mark.asyncio
async def test_oi_equal_priority_uses_received_time_and_exact_tie_conflicts(sparse_db):
    connection, instrument_id = sparse_db
    writer = OpenInterestBatchWriter()
    now = datetime(2026, 1, 2, tzinfo=UTC)
    assert await writer.write(connection, [oi(instrument_id, received=now)]) == 1
    assert (
        await writer.write(
            connection, [oi(instrument_id, received=now - timedelta(seconds=1), value="90")]
        )
        == 0
    )
    assert (
        await writer.write(
            connection, [oi(instrument_id, received=now + timedelta(seconds=1), value="110")]
        )
        == 1
    )
    with pytest.raises(SourceContractError, match="^open_interest_identity_conflict$"):
        await writer.write(
            connection, [oi(instrument_id, received=now + timedelta(seconds=1), value="120")]
        )
    assert await connection.fetchval("SELECT open_interest FROM open_interest") == Decimal("110")


@pytest.mark.database
@pytest.mark.asyncio
async def test_oi_historical_priority_wins_only_at_same_identity(sparse_db):
    connection, instrument_id = sparse_db
    writer = OpenInterestBatchWriter()
    now = datetime(2026, 1, 2, tzinfo=UTC)
    current = oi(instrument_id, received=now, resolution=300)
    historical = oi(
        instrument_id,
        received=now - timedelta(seconds=1),
        value="120",
        source="historical_rest",
        resolution=300,
    )
    assert await writer.write(connection, [current]) == 1
    assert await writer.write(connection, [historical]) == 1
    assert await connection.fetchval("SELECT open_interest FROM open_interest") == Decimal("120")


@pytest.mark.database
@pytest.mark.asyncio
async def test_oi_equal_value_still_promotes_authoritative_source(sparse_db):
    connection, instrument_id = sparse_db
    writer = OpenInterestBatchWriter()
    now = datetime(2026, 1, 2, tzinfo=UTC)
    current = oi(instrument_id, received=now, resolution=300)
    historical = oi(
        instrument_id,
        received=now - timedelta(seconds=1),
        source="historical_rest",
        resolution=300,
    )
    assert await writer.write(connection, [current]) == 1
    assert await writer.write(connection, [historical]) == 1
    assert (
        await writer.write(
            connection,
            [oi(instrument_id, received=now + timedelta(days=1), value="110", resolution=300)],
        )
        == 0
    )
    row = await connection.fetchrow(
        "SELECT open_interest,source,source_priority FROM open_interest"
    )
    assert tuple(row.values()) == (Decimal("100"), "historical_rest", 20)


@pytest.mark.database
@pytest.mark.asyncio
async def test_sparse_pipelines_commit_raw_dirty_and_checkpoint_atomically(sparse_db):
    connection, instrument_id = sparse_db
    pool = Pool(connection)
    now = datetime(2026, 1, 2, tzinfo=UTC)
    funding_key = "binance:usd_m_perpetual:BTC/USDT:funding"
    oi_key = "binance:usd_m_perpetual:BTC/USDT:open_interest"
    funding_pipeline = FundingPipeline(
        ingestion_uow=IngestionUnitOfWork(pool),
        writer=FundingBatchWriter(),
        repository=FundingRepository(pool),
        gaps=GapRepository(pool),
    )
    oi_pipeline = OpenInterestPipeline(
        ingestion_uow=IngestionUnitOfWork(pool),
        writer=OpenInterestBatchWriter(),
        repository=OpenInterestRepository(pool),
        gaps=GapRepository(pool),
    )
    funding_binding = StreamBinding(
        StreamRequirement(funding_key, "binance", True, 600, 30, 300),
        instrument_id,
        MarketType.USD_M_PERPETUAL,
        "BTC/USDT",
        FeedType.FUNDING,
    )
    oi_binding = StreamBinding(
        StreamRequirement(oi_key, "binance", True, 120, 30, 60),
        instrument_id,
        MarketType.USD_M_PERPETUAL,
        "BTC/USDT",
        FeedType.OPEN_INTEREST,
    )

    async def funding_events():
        yield funding(instrument_id, received=now)

    async def oi_events():
        yield oi(instrument_id, received=now)

    await funding_pipeline.consume_live(funding_binding, funding_events(), _ignore_progress)
    await oi_pipeline.consume_live(oi_binding, oi_events(), _ignore_progress)

    funding_checkpoint = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key=$1", funding_key
        )
    )
    oi_checkpoint = json.loads(
        await connection.fetchval(
            "SELECT checkpoint::text FROM collector_checkpoints WHERE stream_key=$1", oi_key
        )
    )
    assert funding_checkpoint["statistics_dirty_v1"] == [
        {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:01:00Z"}
    ]
    assert funding_checkpoint["source_query_frontier_v1"] == "2026-01-02T00:00:00Z"
    assert oi_checkpoint["statistics_dirty_v1"] == [
        {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:05:00Z"}
    ]
    assert oi_checkpoint["source_query_frontier_v1"] == "2026-01-01T00:02:00Z"


@pytest.mark.asyncio
async def test_polling_source_uses_response_time_and_cancellation_interrupts_sleep():
    calls = 0
    sleeping = asyncio.Event()

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert request.url.path == "/fapi/v1/openInterest"
        return httpx.Response(
            200,
            json={"symbol": "BTCUSDT", "openInterest": str(100 + calls), "time": 1767225660123},
        )

    async def sleeper(_seconds: float) -> None:
        sleeping.set()
        await asyncio.Event().wait()

    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://unit.test"
    )
    rest = BinanceRestClient(
        MarketType.USD_M_PERPETUAL,
        http_client,
        clock=lambda: datetime(2026, 1, 2, tzinfo=UTC),
        sleeper=sleeper,
    )
    source = BinancePollingSource(
        {MarketType.USD_M_PERPETUAL: rest},
        clock=lambda: datetime(2026, 1, 2, tzinfo=UTC),
        sleeper=sleeper,
    )
    binding = StreamBinding(
        StreamRequirement("oi", "binance", True, 120, 30, 60),
        7,
        MarketType.USD_M_PERPETUAL,
        "BTC/USDT",
        FeedType.OPEN_INTEREST,
    )
    async with http_client:
        iterator = source.events(binding, 60)
        row = await anext(iterator)
        assert isinstance(row, OpenInterestSample)
        assert row.sample_time == datetime(2026, 1, 1, 0, 1, 0, 123000, tzinfo=UTC)
        pending = asyncio.create_task(anext(iterator))
        await sleeping.wait()
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        await iterator.aclose()


@pytest.mark.asyncio
async def test_funding_poll_emits_each_settlement_only_once():
    class FundingClient:
        market_type = MarketType.USD_M_PERPETUAL
        calls = 0

        async def iter_funding_payloads(self, **_kwargs):
            self.calls += 1
            yield BinanceFundingPayload(
                funding_time=1_767_225_600_000,
                funding_rate="0.0001",
                mark_price=None,
                index_price=None,
                funding_interval_minutes=480,
            )

    clock_value = datetime(2026, 1, 2, tzinfo=UTC)
    sleep_calls = 0

    async def sleeper(_seconds: float) -> None:
        nonlocal sleep_calls
        sleep_calls += 1
        if sleep_calls > 1:
            await asyncio.Event().wait()

    source = BinancePollingSource(
        {MarketType.USD_M_PERPETUAL: FundingClient()},
        clock=lambda: clock_value,
        sleeper=sleeper,
    )
    binding = StreamBinding(
        StreamRequirement("funding", "binance", True, 600, 30, 300),
        7,
        MarketType.USD_M_PERPETUAL,
        "BTC/USDT",
        FeedType.FUNDING,
    )
    iterator = source.events(binding, 300)
    first = await anext(iterator)
    assert isinstance(first, FundingSettlement)
    pending = asyncio.create_task(anext(iterator))
    await asyncio.sleep(0)
    assert not pending.done()
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    await iterator.aclose()


@pytest.mark.database
@pytest.mark.asyncio
async def test_funding_conflict_rolls_back_checkpoint_and_records_gap(sparse_db):
    connection, instrument_id = sparse_db
    pool = Pool(connection)
    pipeline = FundingPipeline(
        ingestion_uow=IngestionUnitOfWork(pool),
        writer=FundingBatchWriter(),
        repository=FundingRepository(pool),
        gaps=GapRepository(pool),
    )
    key = "binance:usd_m_perpetual:BTC/USDT:funding"
    binding = StreamBinding(
        StreamRequirement(key, "binance", True, 600, 30, 300),
        instrument_id,
        MarketType.USD_M_PERPETUAL,
        "BTC/USDT",
        FeedType.FUNDING,
    )
    received = datetime(2026, 1, 2, tzinfo=UTC)

    async def accepted():
        yield funding(instrument_id, received=received)

    await pipeline.consume_live(binding, accepted(), _ignore_progress)
    before = await connection.fetchrow(
        "SELECT last_event_time,checkpoint::text FROM collector_checkpoints WHERE stream_key=$1",
        key,
    )

    async def conflicting():
        yield funding(instrument_id, received=received, rate="0.2")

    with pytest.raises(SourceContractError, match="^funding_identity_conflict$"):
        await pipeline.consume_live(binding, conflicting(), _ignore_progress)
    after = await connection.fetchrow(
        "SELECT last_event_time,checkpoint::text FROM collector_checkpoints WHERE stream_key=$1",
        key,
    )
    assert tuple(after.values()) == tuple(before.values())
    assert await connection.fetchval("SELECT funding_rate FROM funding_rates") == Decimal("0.0001")
    assert (
        await connection.fetchval(
            "SELECT reason FROM ingestion_gaps WHERE stream_key=$1 ORDER BY id DESC LIMIT 1",
            key,
        )
        == "funding_identity_conflict"
    )


@pytest.mark.database
@pytest.mark.asyncio
async def test_oi_hot_sample_completes_catchup_with_old_history_unavailable(sparse_db):
    connection, instrument_id = sparse_db
    pool = Pool(connection)
    pipeline = OpenInterestPipeline(
        ingestion_uow=IngestionUnitOfWork(pool),
        writer=OpenInterestBatchWriter(),
        repository=OpenInterestRepository(pool),
        gaps=GapRepository(pool),
        historical_window=timedelta(days=30),
    )
    key = "binance:usd_m_perpetual:BTC/USDT:open_interest"
    binding = StreamBinding(
        StreamRequirement(key, "binance", True, 120, 30, 60),
        instrument_id,
        MarketType.USD_M_PERPETUAL,
        "BTC/USDT",
        FeedType.OPEN_INTEREST,
    )

    async def live_at(sample_time: datetime):
        yield OpenInterestSample(
            instrument_id,
            60,
            sample_time,
            Decimal("100"),
            None,
            "current_poll",
            10,
            sample_time,
        )

    old = datetime(2025, 12, 1, tzinfo=UTC)
    frontier = datetime(2026, 2, 1, tzinfo=UTC)
    await pipeline.consume_live(binding, live_at(old), _ignore_progress)

    class Source:
        started = asyncio.Event()
        release = asyncio.Event()
        start = None

        async def fetch(self, **kwargs):
            self.start = kwargs["start"]
            self.started.set()
            await self.release.wait()
            if False:
                yield None

    source = Source()
    progress = []

    async def collect(_key, item):
        progress.append(item)

    catchup = asyncio.create_task(pipeline.catch_up(binding, frontier, source, collect))
    await source.started.wait()
    await pipeline.consume_live(binding, live_at(frontier), _ignore_progress)
    source.release.set()
    await catchup

    assert source.start == frontier - timedelta(days=30)
    assert progress[-1].phase is StreamPhase.CURRENT
    assert progress[-1].catchup_complete
    assert progress[-1].reason_code == "provider_history_unavailable"
    assert (
        await connection.fetchval(
            "SELECT reason FROM ingestion_gaps WHERE stream_key=$1 ORDER BY id DESC LIMIT 1",
            key,
        )
        == "provider_history_unavailable"
    )


async def _ignore_progress(*_args) -> None:
    return None
