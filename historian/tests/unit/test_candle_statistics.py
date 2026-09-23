from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from historian.domain.market import Candle
from historian.domain.statistics import Bucket, CoverageState, DurationCode
from historian.exchanges.errors import SourceContractError
from historian.statistics.candles import (
    CandleAccumulator,
    NamespaceBuildContext,
    build_candle_namespace,
    expected_candle_count,
    fold_candle_children,
    reduce_candles,
)

START = datetime(2026, 1, 1, tzinfo=UTC)


def _candle(
    minute: int,
    *,
    open_: str = "100",
    high: str = "105",
    low: str = "95",
    close: str = "101",
    base_volume: str = "2",
    quote_volume: str | None = "202",
    trade_count: int | None = 3,
    taker_base: str | None = "1",
    taker_quote: str | None = "101",
) -> Candle:
    open_time = START + timedelta(minutes=minute)
    return Candle(
        instrument_id=7,
        interval_seconds=60,
        open_time=open_time,
        close_time=open_time + timedelta(minutes=1, milliseconds=-1),
        open=Decimal(open_),
        high=Decimal(high),
        low=Decimal(low),
        close=Decimal(close),
        base_volume=Decimal(base_volume),
        quote_volume=None if quote_volume is None else Decimal(quote_volume),
        trade_count=trade_count,
        taker_buy_base_volume=None if taker_base is None else Decimal(taker_base),
        taker_buy_quote_volume=None if taker_quote is None else Decimal(taker_quote),
        is_closed=True,
        source="exchange_archive",
        source_priority=20,
        received_time=open_time + timedelta(hours=2),
    )


def _context(
    bucket: Bucket,
    *,
    source_cutoff: datetime | None = None,
    active_start: datetime = START,
    active_end: datetime | None = None,
    gap_ids: tuple[str, ...] = (),
    source_exhausted: bool = False,
    applicable: bool = True,
) -> NamespaceBuildContext:
    return NamespaceBuildContext(
        instrument_id=7,
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=bucket.end if source_cutoff is None else source_cutoff,
        active_start=active_start,
        active_end=active_end,
        gap_ids=gap_ids,
        source_exhausted=source_exhausted,
        applicable=applicable,
    )


def test_reduce_candles_uses_open_time_order_and_hand_calculated_sums() -> None:
    first = _candle(
        0,
        open_="10",
        high="15",
        low="8",
        close="12",
        base_volume="2",
        quote_volume="24",
        trade_count=4,
        taker_base="0.5",
        taker_quote="6",
    )
    second = _candle(
        1,
        open_="12",
        high="14",
        low="9",
        close="11",
        base_volume="3",
        quote_volume="33",
        trade_count=5,
        taker_base="1.5",
        taker_quote="16.5",
    )

    result = reduce_candles([second, first], expected_candles=60)

    assert result.open == Decimal("10")
    assert result.high == Decimal("15")
    assert result.low == Decimal("8")
    assert result.close == Decimal("11")
    assert result.base_volume == Decimal("5")
    assert result.quote_volume == Decimal("57")
    assert result.trade_count == 9
    assert result.taker_buy_base_volume == Decimal("2")
    assert result.taker_buy_quote_volume == Decimal("22.5")
    assert result.observed_candles == 2
    assert result.expected_candles == 60


def test_reduce_candles_empty_bucket_uses_zero_identity() -> None:
    result = reduce_candles([], expected_candles=60)

    assert (result.open, result.high, result.low, result.close) == (None, None, None, None)
    assert result.base_volume == 0
    assert result.quote_volume is None
    assert result.trade_count is None
    assert result.taker_buy_base_volume is None
    assert result.taker_buy_quote_volume is None
    assert result.observed_candles == 0
    assert result.expected_candles == 60


def test_candle_reduction_preserves_nullable_field_completeness() -> None:
    candles = [_candle(0), _candle(1)]
    candles[1] = replace(candles[1], quote_volume=None)

    result = reduce_candles(candles, expected_candles=60)

    assert result.base_volume == Decimal("4")
    assert result.quote_volume is None
    assert result.trade_count == 6
    assert result.observed_candles == 2
    assert result.expected_candles == 60


def test_candle_accumulator_merge_is_associative_and_rejects_cross_child_duplicates() -> None:
    first = CandleAccumulator()
    second = CandleAccumulator()
    empty = CandleAccumulator()
    first.add(_candle(0))
    second.add(replace(_candle(1), quote_volume=None))

    first.merge(empty)
    first.merge(second)
    merged = first.finish(expected_candles=60)

    assert merged == reduce_candles(
        [_candle(0), replace(_candle(1), quote_volume=None)], expected_candles=60
    )
    duplicate = CandleAccumulator()
    duplicate.add(_candle(1))
    with pytest.raises(SourceContractError, match="^duplicate_candle_open_time$"):
        first.merge(duplicate)
    assert first.finish(expected_candles=60) == merged


def test_direct_hour_reduction_equals_fold_of_sixty_minute_children() -> None:
    candles = [
        _candle(
            minute,
            open_=str(100 + minute),
            high=str(102 + minute),
            low=str(99 + minute),
            close=str(101 + minute),
            base_volume="1",
            quote_volume="10",
            trade_count=2,
            taker_base="0.25",
            taker_quote="2.5",
        )
        for minute in range(60)
        if minute not in {13, 41}
    ]

    direct = reduce_candles(candles, expected_candles=60)
    by_minute = {item.open_time: item for item in candles}
    children = [
        reduce_candles(
            [item] if (item := by_minute.get(START + timedelta(minutes=minute))) else [],
            expected_candles=1,
        )
        for minute in range(60)
    ]

    assert fold_candle_children(children) == direct
    assert direct.quote_volume == Decimal("580")
    assert direct.observed_candles == 58


def test_direct_and_folded_nullable_incompleteness_match() -> None:
    candles = [_candle(minute) for minute in range(60)]
    candles[27] = replace(candles[27], taker_buy_quote_volume=None)

    direct = reduce_candles(candles, expected_candles=60)
    folded = fold_candle_children(reduce_candles([item], expected_candles=1) for item in candles)

    assert folded == direct
    assert folded.taker_buy_quote_volume is None


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"is_closed": False}, "closed_one_minute_candle_required"),
        ({"interval_seconds": 300}, "closed_one_minute_candle_required"),
        (
            {"open_time": START + timedelta(seconds=1)},
            "candle_open_time_must_be_minute_aligned",
        ),
    ],
)
def test_reduce_candles_rejects_invalid_base_candles(
    change: dict[str, object], message: str
) -> None:
    with pytest.raises(SourceContractError, match=f"^{message}$"):
        reduce_candles([replace(_candle(0), **change)], expected_candles=1)


def test_reduce_candles_rejects_duplicate_open_time() -> None:
    with pytest.raises(SourceContractError, match="^duplicate_candle_open_time$"):
        reduce_candles([_candle(0), _candle(0, close="102")], expected_candles=1)


def test_expected_candle_count_intersects_and_aligns_active_bounds() -> None:
    bucket = Bucket(DurationCode.PT1H, START, START + timedelta(hours=1))

    assert (
        expected_candle_count(
            bucket,
            START + timedelta(seconds=30),
            START + timedelta(minutes=3, seconds=20),
            START - timedelta(days=1),
        )
        == 2
    )
    assert (
        expected_candle_count(
            bucket,
            None,
            None,
            START + timedelta(minutes=58, seconds=1),
        )
        == 1
    )
    assert (
        expected_candle_count(
            bucket,
            START + timedelta(hours=2),
            None,
            START - timedelta(days=1),
        )
        == 0
    )


def test_build_candle_namespace_uses_active_bounds_and_observation_cutoff() -> None:
    bucket = Bucket(DurationCode.PT1H, START, START + timedelta(hours=1))
    before_onboard = _candle(0)
    first = _candle(1)
    second = _candle(2)
    after_delivery = _candle(3)

    write = build_candle_namespace(
        _context(
            bucket,
            active_start=START + timedelta(seconds=30),
            active_end=START + timedelta(minutes=3, seconds=20),
        ),
        [after_delivery, second, before_onboard, first],
    )

    assert write.features.observed_candles == 2
    assert write.features.expected_candles == 2
    assert write.coverage.raw_input_count == 4
    assert write.coverage.state is CoverageState.COMPLETE
    assert write.source_cutoff == second.close_time


@pytest.mark.parametrize(
    ("context_changes", "candles", "state", "terminal", "reasons"),
    [
        (
            {"active_end": START + timedelta(minutes=1)},
            [_candle(0)],
            CoverageState.COMPLETE,
            True,
            (),
        ),
        (
            {"source_cutoff": START + timedelta(minutes=30)},
            [_candle(0)],
            CoverageState.PROVISIONAL,
            False,
            ("source_range_open",),
        ),
        (
            {"gap_ids": ("gap-1",)},
            [_candle(0)],
            CoverageState.PARTIAL,
            False,
            ("missing_expected_candles", "repairable_gap"),
        ),
        (
            {"gap_ids": ("gap-1",), "source_exhausted": True},
            [_candle(0)],
            CoverageState.SPARSE,
            True,
            ("authoritative_source_exhausted", "missing_expected_candles"),
        ),
        (
            {"active_start": START + timedelta(hours=2)},
            [],
            CoverageState.UNAVAILABLE,
            True,
            ("instrument_not_active",),
        ),
        (
            {"applicable": False},
            [],
            CoverageState.UNAVAILABLE,
            True,
            ("not_applicable_to_market",),
        ),
    ],
)
def test_build_candle_namespace_coverage_states(
    context_changes: dict[str, object],
    candles: list[Candle],
    state: CoverageState,
    terminal: bool,
    reasons: tuple[str, ...],
) -> None:
    bucket = Bucket(DurationCode.PT1H, START, START + timedelta(hours=1))
    context = _context(bucket, **context_changes)

    write = build_candle_namespace(context, candles)

    assert write.coverage.state is state
    assert write.coverage.terminal is terminal
    assert write.coverage.reason_codes == reasons


def test_build_candle_namespace_reports_nullable_availability_and_gap_ids() -> None:
    bucket = Bucket(DurationCode.PT1H, START, START + timedelta(hours=1))
    write = build_candle_namespace(
        _context(bucket, gap_ids=("gap-z", "gap-a", "gap-z")),
        [replace(_candle(0), quote_volume=None)],
    )

    assert write.coverage.gap_ids == ("gap-a", "gap-z")
    assert write.coverage.sources == ("exchange_archive",)
    assert write.coverage.native_resolutions_seconds == (60,)
    assert write.coverage.field_availability == {
        "base_volume": True,
        "close": True,
        "high": True,
        "low": True,
        "open": True,
        "quote_volume": False,
        "taker_buy_base_volume": True,
        "taker_buy_quote_volume": True,
        "trade_count": True,
    }


def test_closed_incomplete_namespace_requires_explicit_gap_ids() -> None:
    bucket = Bucket(DurationCode.PT1H, START, START + timedelta(hours=1))

    with pytest.raises(SourceContractError, match="^missing_candle_gap_ids_required$"):
        build_candle_namespace(_context(bucket), [_candle(0)])


def test_empty_namespace_keeps_the_explicit_source_frontier() -> None:
    bucket = Bucket(DurationCode.PT1H, START, START + timedelta(hours=1))
    frontier = START + timedelta(minutes=30)

    write = build_candle_namespace(
        _context(bucket, source_cutoff=frontier),
        [],
    )

    assert write.source_cutoff == frontier
    assert write.coverage.state is CoverageState.PROVISIONAL


def test_last_closed_candle_proves_complete_slot_at_exchange_close_timestamp() -> None:
    bucket = Bucket(DurationCode.PT1M, START, START + timedelta(minutes=1))
    observed = _candle(0)

    write = build_candle_namespace(
        _context(bucket, source_cutoff=observed.close_time),
        [observed],
    )

    assert write.source_cutoff == observed.close_time
    assert write.coverage.state is CoverageState.COMPLETE
    assert write.coverage.terminal is True


def test_exhausted_authoritative_source_is_sparse_at_last_observation_cutoff() -> None:
    bucket = Bucket(DurationCode.PT1H, START, START + timedelta(hours=1))
    observed = _candle(0)

    write = build_candle_namespace(
        _context(
            bucket,
            source_cutoff=observed.close_time,
            gap_ids=("archive-gap-1",),
            source_exhausted=True,
        ),
        [observed],
    )

    assert write.source_cutoff == observed.close_time
    assert write.coverage.state is CoverageState.SPARSE
    assert write.coverage.terminal is True
    assert write.coverage.gap_ids == ("archive-gap-1",)
