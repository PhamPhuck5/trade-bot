import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from historian.domain.market import (
    AggTrade,
    Candle,
    FeedType,
    FundingSettlement,
    MarketType,
)
from historian.exchanges.errors import SourceContractError
from historian.ingestion.base import StreamBinding
from historian.ingestion.tasks.candles import CandlePipeline
from historian.repositories.candles import CandleBatchWriter
from historian.repositories.checkpoints import CheckpointToken
from historian.repositories.funding import funding_values_compatible
from historian.runtime.models import StreamRequirement

NOW = datetime(2026, 1, 2, tzinfo=UTC)


def test_funding_compatibility_allows_null_enrichment_but_not_disagreement() -> None:
    original = FundingSettlement(
        7,
        datetime(2026, 1, 1, tzinfo=UTC),
        Decimal("0.0001"),
        None,
        None,
        None,
        "funding_rate_rest",
        NOW,
    )
    enriched = replace(
        original,
        mark_price=Decimal("95000"),
        funding_interval_minutes=480,
        received_time=NOW + timedelta(seconds=1),
    )
    assert funding_values_compatible(original, enriched)
    assert not funding_values_compatible(enriched, replace(enriched, mark_price=Decimal("95001")))
    assert not funding_values_compatible(
        original, replace(original, funding_rate=Decimal("0.0002"))
    )


def candle(
    *,
    closed: bool = True,
    priority: int = 10,
    received: datetime = NOW,
    close: str = "11",
) -> Candle:
    return Candle(
        instrument_id=7,
        interval_seconds=60,
        open_time=datetime(2026, 1, 1, tzinfo=UTC),
        close_time=datetime(2026, 1, 1, 0, 0, 59, 999000, tzinfo=UTC),
        open=Decimal("10"),
        high=Decimal("12"),
        low=Decimal("9"),
        close=Decimal(close),
        base_volume=Decimal("3"),
        quote_volume=Decimal("33"),
        trade_count=4,
        taker_buy_base_volume=Decimal("1"),
        taker_buy_quote_volume=Decimal("11"),
        is_closed=closed,
        source="exchange_ws" if priority == 10 else "exchange_rest",
        source_priority=priority,
        received_time=received,
    )


class FakeConnection:
    def __init__(self, stored: Candle | None = None) -> None:
        self.stored = stored

    async def fetch(self, query: str, *args: object):
        if "FROM market_candles" not in query or self.stored is None:
            return []
        return [
            tuple(self.stored.__getattribute__(name) for name in self.stored.__dataclass_fields__)
        ]

    async def execute(self, query: str, *args: object) -> str:
        if "pg_advisory_xact_lock" in query:
            return "SELECT 1"
        if "INSERT INTO market_candles" in query:
            incoming = Candle(*(column[0] for column in args))
            if self.stored is None:
                self.stored = incoming
                return "INSERT 0 1"
            self.stored = incoming
            return "INSERT 0 1"
        raise AssertionError(query)


@pytest.mark.asyncio
async def test_candle_insert_and_identical_replay_is_noop() -> None:
    connection = FakeConnection()
    writer = CandleBatchWriter()
    original = candle()
    assert await writer.write(connection, [original]) == 1
    assert await writer.write(connection, [candle(received=NOW + timedelta(seconds=1))]) == 0
    assert connection.stored == original


@pytest.mark.asyncio
async def test_open_candle_can_close_but_closed_candle_never_regresses() -> None:
    writer = CandleBatchWriter()
    connection = FakeConnection(candle(closed=False))
    assert (
        await writer.write(connection, [candle(closed=True, received=NOW + timedelta(seconds=1))])
        == 1
    )
    assert connection.stored is not None and connection.stored.is_closed
    assert (
        await writer.write(
            connection, [candle(closed=False, priority=20, received=NOW + timedelta(minutes=1))]
        )
        == 0
    )
    assert connection.stored.is_closed


@pytest.mark.asyncio
async def test_priority_and_received_time_choose_authoritative_candle() -> None:
    writer = CandleBatchWriter()
    connection = FakeConnection(candle(priority=20, close="20"))
    assert (
        await writer.write(
            connection, [candle(priority=10, received=NOW + timedelta(days=1), close="10")]
        )
        == 0
    )
    assert connection.stored is not None and connection.stored.close == Decimal("20")
    assert (
        await writer.write(
            connection, [candle(priority=20, received=NOW - timedelta(seconds=1), close="19")]
        )
        == 0
    )
    assert (
        await writer.write(
            connection, [candle(priority=20, received=NOW + timedelta(seconds=1), close="21")]
        )
        == 1
    )
    assert connection.stored.close == Decimal("21")


@pytest.mark.asyncio
async def test_same_priority_same_time_conflict_is_rejected() -> None:
    with pytest.raises(SourceContractError, match="candle_identity_conflict"):
        await CandleBatchWriter().write(FakeConnection(candle()), [candle(close="99")])


@pytest.mark.asyncio
async def test_writer_rejects_wrong_record_type_before_database_access() -> None:
    trade = AggTrade(7, NOW, 1, 1, 1, Decimal("1"), Decimal("1"), Decimal("1"), False, "x", NOW)
    with pytest.raises(SourceContractError, match="writer_record_type_mismatch"):
        await CandleBatchWriter().write(FakeConnection(), [trade])


@pytest.mark.parametrize(
    ("source", "priority"),
    [
        ("derived_trade", 10),
        ("exchange_ws", 20),
        ("exchange_rest", 10),
        ("exchange_archive", 10),
        ("unknown", 20),
    ],
)
@pytest.mark.asyncio
async def test_writer_rejects_source_priority_mismatch_before_database_access(
    source: str, priority: int
) -> None:
    invalid = replace(candle(), source=source, source_priority=priority)
    with pytest.raises(SourceContractError, match="candle_record_invalid"):
        await CandleBatchWriter().write(FakeConnection(), [invalid])


class PipelineRepository:
    def __init__(self) -> None:
        self.checkpoint: CheckpointToken | None = None

    async def get_checkpoint(self, stream_key: str) -> CheckpointToken | None:
        return self.checkpoint


class PipelineUow:
    def __init__(self, repository: PipelineRepository) -> None:
        self.repository = repository
        self.batches = []
        self.committed = asyncio.Event()

    async def commit(self, batch, writer) -> int:
        self.batches.append(batch)
        self.repository.checkpoint = batch.checkpoint
        self.committed.set()
        return len(batch.records)


class PipelineGaps:
    def __init__(self) -> None:
        self.items = []

    async def record(self, gap, reason: str):
        self.items.append((gap, reason))
        return "gap"


def pipeline_fixture(*, flush: float = 0.01):
    repository = PipelineRepository()
    uow = PipelineUow(repository)
    gaps = PipelineGaps()
    pipeline = CandlePipeline(
        ingestion_uow=uow,
        candle_writer=CandleBatchWriter(),
        candle_repository=repository,
        gaps=gaps,
        batch_size=100,
        recent_window=timedelta(minutes=2),
        live_flush_interval=flush,
    )
    binding = StreamBinding(
        StreamRequirement("p:spot:BTC/USDT:candle", "p", True, 120, 30),
        7,
        MarketType.SPOT,
        "BTC/USDT",
        FeedType.CANDLE,
    )
    return pipeline, binding, repository, uow, gaps


def minute_candle(minute: int) -> Candle:
    return replace(
        candle(),
        open_time=datetime(2026, 1, 1, 0, minute, tzinfo=UTC),
        close_time=datetime(2026, 1, 1, 0, minute, 59, 999000, tzinfo=UTC),
        close=Decimal(str(11 + minute)),
        received_time=NOW + timedelta(minutes=minute),
    )


@pytest.mark.asyncio
async def test_live_partial_batch_flushes_without_waiting_for_next_record() -> None:
    pipeline, binding, repository, uow, _ = pipeline_fixture()
    repository.checkpoint = CheckpointToken(datetime(2026, 1, 1, 0, 0, tzinfo=UTC), None, {})
    pipeline._gate(binding.requirement.stream_key).set()
    blocked = asyncio.Event()

    async def live():
        yield minute_candle(1)
        await blocked.wait()

    task = asyncio.create_task(pipeline.consume_live(binding, live(), _ignore_progress))
    for _ in range(100):
        if uow.batches:
            break
        await asyncio.sleep(0.002)
    assert [len(batch.records) for batch in uow.batches] == [1]
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_live_flush_interval_bounds_age_during_continuous_events() -> None:
    pipeline, binding, repository, uow, _ = pipeline_fixture(flush=0.03)
    repository.checkpoint = CheckpointToken(datetime(2026, 1, 1, 0, 0, tzinfo=UTC), None, {})
    pipeline._gate(binding.requirement.stream_key).set()
    producer_finished = False

    async def live():
        nonlocal producer_finished
        try:
            minute = 1
            while True:
                yield minute_candle(minute)
                minute += 1
                await asyncio.sleep(0.005)
        finally:
            producer_finished = True

    task = asyncio.create_task(pipeline.consume_live(binding, live(), _ignore_progress))
    try:
        await asyncio.wait_for(uow.committed.wait(), timeout=0.15)
        assert 1 <= len(uow.batches[0].records) < 100
        assert producer_finished is False
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_live_cancellation_flushes_an_accepted_partial_batch() -> None:
    pipeline, binding, repository, uow, _ = pipeline_fixture(flush=60)
    repository.checkpoint = CheckpointToken(datetime(2026, 1, 1, 0, 0, tzinfo=UTC), None, {})
    pipeline._gate(binding.requirement.stream_key).set()
    accepted = asyncio.Event()

    async def live():
        yield minute_candle(1)
        accepted.set()
        await asyncio.Event().wait()

    task = asyncio.create_task(pipeline.consume_live(binding, live(), _ignore_progress))
    await accepted.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert [len(batch.records) for batch in uow.batches] == [1]


@pytest.mark.asyncio
async def test_live_missing_minute_and_catchup_non_progress_record_specific_gaps() -> None:
    pipeline, binding, repository, _, gaps = pipeline_fixture()
    repository.checkpoint = CheckpointToken(datetime(2026, 1, 1, 0, 0, tzinfo=UTC), None, {})
    pipeline._gate(binding.requirement.stream_key).set()

    async def live():
        yield minute_candle(2)

    await pipeline.consume_live(binding, live(), _ignore_progress)
    assert gaps.items[-1][1] == "candle_minute_missing"
    assert (gaps.items[-1][0].gap_start, gaps.items[-1][0].gap_end) == (
        datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
        datetime(2026, 1, 1, 0, 2, tzinfo=UTC),
    )

    repository.checkpoint = None

    class RepeatingSource:
        async def fetch(self, **kwargs):
            yield minute_candle(0)
            yield minute_candle(0)

    await pipeline.catch_up(
        binding,
        datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
        RepeatingSource(),
        _ignore_progress,
    )
    assert gaps.items[-1][1] == "recent_source_non_progress"


@pytest.mark.asyncio
async def test_catchup_empty_boundary_replay_opens_live_gate_without_gap() -> None:
    pipeline, binding, repository, _, gaps = pipeline_fixture()
    frontier = datetime(2026, 1, 1, 0, 2, tzinfo=UTC)
    repository.checkpoint = CheckpointToken(frontier, None, {})
    updates = []

    class Source:
        called = False
        start = None

        async def fetch(self, **kwargs):
            self.called = True
            self.start = kwargs["start"]
            if False:
                yield minute_candle(0)

    source = Source()
    await pipeline.catch_up(
        binding,
        frontier,
        source,
        lambda key, progress: _record_progress(updates, progress),
    )

    assert source.called is True
    assert source.start == frontier
    assert gaps.items == []
    assert pipeline._gate(binding.requirement.stream_key).is_set()
    assert updates[-1].catchup_complete is True


@pytest.mark.asyncio
async def test_catchup_starts_after_committed_candle_without_false_boundary_gap() -> None:
    pipeline, binding, repository, _, gaps = pipeline_fixture()
    repository.checkpoint = CheckpointToken(datetime(2026, 1, 1, 0, 0, tzinfo=UTC), None, {})

    class Source:
        start = None

        async def fetch(self, **kwargs):
            self.start = kwargs["start"]
            yield minute_candle(0)
            yield minute_candle(1)
            yield minute_candle(2)

    source = Source()
    await pipeline.catch_up(
        binding,
        datetime(2026, 1, 1, 0, 2, tzinfo=UTC),
        source,
        _ignore_progress,
    )

    assert source.start == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    assert gaps.items == []
    assert pipeline._gate(binding.requirement.stream_key).is_set()


@pytest.mark.asyncio
async def test_catchup_late_boundary_after_newer_row_is_pagination_non_progress() -> None:
    pipeline, binding, repository, _, gaps = pipeline_fixture()
    repository.checkpoint = CheckpointToken(datetime(2026, 1, 1, 0, 0, tzinfo=UTC), None, {})

    class Source:
        async def fetch(self, **kwargs):
            yield minute_candle(1)
            yield minute_candle(0)
            yield minute_candle(2)

    await pipeline.catch_up(
        binding,
        datetime(2026, 1, 1, 0, 2, tzinfo=UTC),
        Source(),
        _ignore_progress,
    )

    assert gaps.items[-1][1] == "recent_source_non_progress"
    assert pipeline._gate(binding.requirement.stream_key).is_set() is False


async def _ignore_progress(*args) -> None:
    return None


async def _record_progress(target: list[object], progress: object) -> None:
    target.append(progress)
