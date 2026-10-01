from datetime import UTC, datetime, timedelta

import pytest

from historian.domain.errors import RangeNotFinalizedError
from historian.domain.exports import (
    CandleExportSelection,
    ExportDataType,
    FundingExportSelection,
    OpenInterestExportSelection,
    StatisticsExportSelection,
)
from historian.domain.lifecycle import DataLifecycleState, StaticPolicy
from historian.domain.market import MarketType
from historian.domain.query import MarketKey
from historian.domain.statistics import DurationCode
from historian.services.static_cutoffs import StaticCutoffService, selection_key

BTC = MarketKey("binance", MarketType.USD_M_PERPETUAL, "BTCUSDT")
CANDLE = CandleExportSelection(ExportDataType.CANDLES, BTC, 60)
STATISTICS = StatisticsExportSelection(
    ExportDataType.MARKET_STATISTICS,
    BTC,
    DurationCode.PT1M,
    1,
)
FUNDING = FundingExportSelection(ExportDataType.FUNDING, BTC)
OI_60 = OpenInterestExportSelection(ExportDataType.OPEN_INTEREST, BTC, 60)
OI_300 = OpenInterestExportSelection(ExportDataType.OPEN_INTEREST, BTC, 300)


def policy(**overrides: timedelta) -> StaticPolicy:
    values = {
        "candle_delay": timedelta(0),
        "funding_delay": timedelta(0),
        "open_interest_delay": timedelta(0),
        "statistics_delay": timedelta(0),
        "daily_archive_grace": timedelta(hours=72),
        "monthly_archive_grace": timedelta(days=10),
    }
    values.update(overrides)
    return StaticPolicy(**values)


class FakeStaticCutoffRepository:
    def __init__(
        self,
        *,
        candle_end: datetime | None,
        statistics_end: datetime | None,
    ) -> None:
        self.candle_end = candle_end
        self.statistics_end = statistics_end
        self.candle_cutoffs: list[datetime] = []
        self.statistics_cutoffs: list[datetime] = []

    async def latest_closed_candle_end(
        self,
        selection: CandleExportSelection,
        cutoff: datetime,
    ) -> datetime | None:
        assert selection is CANDLE
        self.candle_cutoffs.append(cutoff)
        return self.candle_end

    async def latest_final_statistics_end(
        self,
        selection: StatisticsExportSelection,
        cutoff: datetime,
    ) -> datetime | None:
        assert selection is STATISTICS
        self.statistics_cutoffs.append(cutoff)
        return self.statistics_end


@pytest.mark.asyncio
async def test_resolve_freezes_clock_and_keeps_sparse_feeds_non_constraining() -> None:
    frozen_now = datetime(2026, 9, 30, 12, 34, 56, 789_000, tzinfo=UTC)
    repository = FakeStaticCutoffRepository(
        candle_end=datetime(2026, 9, 30, 12, 34, tzinfo=UTC),
        statistics_end=datetime(2026, 9, 30, 12, 30, tzinfo=UTC),
    )
    calls = 0

    def clock() -> datetime:
        nonlocal calls
        calls += 1
        return frozen_now

    snapshot = await StaticCutoffService(repository, policy(), clock=clock).resolve(
        (CANDLE, STATISTICS, FUNDING, OI_60, OI_300),
    )

    assert calls == 1
    assert snapshot.evaluation_time == frozen_now
    assert snapshot.common_static_end == datetime(2026, 9, 30, 12, 30, tzinfo=UTC)
    entries = {item.selection_key: item for item in snapshot.by_selection}
    assert entries[selection_key(FUNDING)].static_end == datetime(2026, 9, 30, 12, 34, tzinfo=UTC)
    assert entries[selection_key(OI_60)].static_end == datetime(2026, 9, 30, 12, 34, tzinfo=UTC)
    assert not entries[selection_key(FUNDING)].constrains_common_end
    assert not entries[selection_key(OI_60)].constrains_common_end
    assert entries[selection_key(CANDLE)].constrains_common_end
    assert entries[selection_key(STATISTICS)].constrains_common_end
    assert all(item.state is DataLifecycleState.STATIC for item in snapshot.by_selection)
    assert snapshot.by_selection == tuple(
        sorted(snapshot.by_selection, key=lambda item: item.selection_key)
    )
    assert selection_key(OI_60) != selection_key(OI_300)


@pytest.mark.asyncio
async def test_resolve_applies_delays_before_query_and_utc_minute_alignment() -> None:
    evaluation = datetime(2026, 9, 30, 12, 34, 56, tzinfo=UTC)
    repository = FakeStaticCutoffRepository(
        candle_end=datetime(2026, 9, 30, 12, 33, tzinfo=UTC),
        statistics_end=datetime(2026, 9, 30, 12, 32, tzinfo=UTC),
    )
    configured = policy(
        candle_delay=timedelta(seconds=30),
        funding_delay=timedelta(seconds=90),
        open_interest_delay=timedelta(seconds=61),
        statistics_delay=timedelta(minutes=2),
    )

    snapshot = await StaticCutoffService(repository, configured, clock=lambda: evaluation).resolve(
        (CANDLE, STATISTICS, FUNDING, OI_60),
        evaluation_time=evaluation,
    )

    assert repository.candle_cutoffs == [datetime(2026, 9, 30, 12, 34, tzinfo=UTC)]
    assert repository.statistics_cutoffs == [datetime(2026, 9, 30, 12, 32, tzinfo=UTC)]
    entries = {item.selection_key: item for item in snapshot.by_selection}
    assert entries[selection_key(FUNDING)].static_end == datetime(2026, 9, 30, 12, 33, tzinfo=UTC)
    assert entries[selection_key(OI_60)].static_end == datetime(2026, 9, 30, 12, 33, tzinfo=UTC)


@pytest.mark.asyncio
async def test_resolve_rejects_missing_final_statistics() -> None:
    evaluation = datetime(2026, 9, 30, 12, 35, tzinfo=UTC)
    repository = FakeStaticCutoffRepository(
        candle_end=evaluation,
        statistics_end=None,
    )

    with pytest.raises(RangeNotFinalizedError) as captured:
        await StaticCutoffService(repository, policy(), clock=lambda: evaluation).resolve(
            (CANDLE, STATISTICS),
        )

    assert captured.value.details == {
        "reason": "static_cutoff_unavailable",
        "selection_key": selection_key(STATISTICS),
    }


@pytest.mark.asyncio
async def test_resolve_rejects_requested_end_above_common_static_cutoff() -> None:
    evaluation = datetime(2026, 9, 30, 12, 35, tzinfo=UTC)
    common_end = datetime(2026, 9, 30, 12, 30, tzinfo=UTC)
    repository = FakeStaticCutoffRepository(
        candle_end=evaluation,
        statistics_end=common_end,
    )

    with pytest.raises(RangeNotFinalizedError) as captured:
        await StaticCutoffService(repository, policy(), clock=lambda: evaluation).resolve(
            (CANDLE, STATISTICS),
            requested_end=common_end + timedelta(minutes=1),
        )

    assert captured.value.details == {
        "reason": "requested_end_after_common_static_cutoff",
        "requested_end": "2026-09-30T12:31:00Z",
        "common_static_end": "2026-09-30T12:30:00Z",
    }
