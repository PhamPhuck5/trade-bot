from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import ROUND_DOWN, ROUND_UP, Decimal, localcontext
from itertools import permutations
from types import SimpleNamespace

import pytest

from historian.domain.market import FundingSettlement, OpenInterestSample
from historian.domain.statistics import (
    AsOfAvailability,
    Bucket,
    CoverageState,
    DurationCode,
    OpenInterestFeatures,
)
from historian.exchanges.errors import SourceContractError
from historian.statistics.candles import NamespaceBuildContext
from historian.statistics.coverage import decode_feature_value, encode_feature_value
from historian.statistics.sparse import (
    FundingAccumulator,
    FundingSchedule,
    FundingScheduleResolver,
    OpenInterestAccumulator,
    build_funding_namespace,
    build_open_interest_namespace,
    select_oi_slots,
)

START = datetime(2026, 1, 1, tzinfo=UTC)


class _FundingHistory:
    def __init__(self, rows: tuple[FundingSettlement, ...] = ()) -> None:
        self.rows = rows

    async def latest_before(self, instrument_id: int, before: datetime) -> FundingSettlement | None:
        matches = tuple(
            row
            for row in self.rows
            if row.instrument_id == instrument_id and row.funding_time < before
        )
        return max(matches, key=lambda row: row.funding_time, default=None)

    async def read_range(
        self, instrument_id: int, start: datetime, end: datetime
    ) -> tuple[FundingSettlement, ...]:
        return tuple(
            row
            for row in sorted(self.rows, key=lambda item: item.funding_time)
            if row.instrument_id == instrument_id and start <= row.funding_time < end
        )


class _MetadataHistory:
    def __init__(self, observations: tuple[tuple[datetime, int | None], ...] = ()) -> None:
        self.observations = observations

    async def as_known_at(self, instrument_id: int, at: datetime) -> object | None:
        del instrument_id
        matches = tuple(item for item in self.observations if item[0] <= at)
        if not matches:
            return None
        return SimpleNamespace(funding_interval_minutes=max(matches, key=lambda item: item[0])[1])


def _settlement(
    minutes: int,
    rate: str = "0.001",
    *,
    interval_minutes: int | None = 60,
    instrument_id: int = 7,
) -> FundingSettlement:
    funding_time = START + timedelta(minutes=minutes)
    return FundingSettlement(
        instrument_id=instrument_id,
        funding_time=funding_time,
        funding_rate=Decimal(rate),
        mark_price=None,
        index_price=None,
        funding_interval_minutes=interval_minutes,
        source="funding_rate_rest",
        received_time=funding_time + timedelta(minutes=1),
    )


def _context(
    *,
    source_cutoff: datetime | None = None,
    active_start: datetime = START,
    active_end: datetime | None = None,
    gap_ids: tuple[str, ...] = (),
    source_exhausted: bool = False,
    applicable: bool = True,
) -> NamespaceBuildContext:
    bucket = Bucket(DurationCode.PT1H, START, START + timedelta(hours=1))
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


def _oi(
    offset: timedelta,
    value: str = "100",
    *,
    resolution_seconds: int = 60,
    source: str | None = None,
    source_priority: int | None = None,
    received_offset: timedelta = timedelta(seconds=1),
    instrument_id: int = 7,
) -> OpenInterestSample:
    sample_time = START + offset
    if source is None:
        source = "historical_rest" if resolution_seconds == 300 else "current_poll"
    if source_priority is None:
        source_priority = 20 if source == "historical_rest" else 10
    return OpenInterestSample(
        instrument_id=instrument_id,
        resolution_seconds=resolution_seconds,
        sample_time=sample_time,
        open_interest=Decimal(value),
        open_interest_value=None,
        source=source,
        source_priority=source_priority,
        received_time=sample_time + received_offset,
    )


def _oi_context(
    *,
    duration: DurationCode = DurationCode.PT1H,
    start: datetime = START,
    end: datetime | None = None,
    source_cutoff: datetime | None = None,
    active_start: datetime = START,
    active_end: datetime | None = None,
    gap_ids: tuple[str, ...] = (),
    source_exhausted: bool = False,
    applicable: bool = True,
) -> NamespaceBuildContext:
    if end is None:
        end = start + (
            timedelta(minutes=1) if duration is DurationCode.PT1M else timedelta(hours=1)
        )
    bucket = Bucket(duration, start, end)
    return NamespaceBuildContext(
        instrument_id=7,
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=end if source_cutoff is None else source_cutoff,
        active_start=active_start,
        active_end=active_end,
        gap_ids=gap_ids,
        source_exhausted=source_exhausted,
        applicable=applicable,
    )


@pytest.mark.asyncio
async def test_funding_schedule_is_unknown_without_a_real_settlement_anchor() -> None:
    resolver = FundingScheduleResolver(
        _FundingHistory(),
        _MetadataHistory(((START, 60),)),
    )

    result = await resolver.resolve(7, START, START + timedelta(hours=3))

    assert result == FundingSchedule((), False, "schedule_unknown")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "metadata",
    [
        _MetadataHistory(((START, None),)),
        _MetadataHistory(((START + timedelta(minutes=1), 60),)),
    ],
)
async def test_funding_schedule_is_unknown_without_interval_at_anchor(
    metadata: _MetadataHistory,
) -> None:
    resolver = FundingScheduleResolver(
        _FundingHistory((_settlement(0),)),
        metadata,
    )

    result = await resolver.resolve(7, START, START + timedelta(hours=3))

    assert result == FundingSchedule((), False, "schedule_unknown")


@pytest.mark.asyncio
async def test_funding_schedule_uses_observed_interval_change_for_future_points() -> None:
    resolver = FundingScheduleResolver(
        _FundingHistory((_settlement(0, interval_minutes=480),)),
        _MetadataHistory(
            (
                (START, 480),
                (START + timedelta(hours=9), 240),
            )
        ),
    )

    result = await resolver.resolve(7, START, START + timedelta(days=1))

    assert result.known is True
    assert result.reason_code is None
    assert result.expected_times[:2] == (
        START + timedelta(hours=8),
        START + timedelta(hours=16),
    )
    assert START + timedelta(hours=20) in result.expected_times


@pytest.mark.asyncio
async def test_funding_schedule_never_assumes_eight_hours() -> None:
    resolver = FundingScheduleResolver(
        _FundingHistory((_settlement(0, interval_minutes=None),)),
        _MetadataHistory(((START, 90),)),
    )

    result = await resolver.resolve(7, START, START + timedelta(hours=4))

    assert result.expected_times == (
        START + timedelta(minutes=90),
        START + timedelta(minutes=180),
    )


def test_funding_accumulator_computes_exact_order_independent_statistics() -> None:
    first = _settlement(10, "0.0000000000000000001")
    second = _settlement(40, "0.0000000000000000003")
    accumulator = FundingAccumulator()
    accumulator.add(second)
    accumulator.add(first)

    result = accumulator.finish(START + timedelta(hours=1))

    assert result.count == 2
    assert result.sum_rate == Decimal("0.0000000000000000004")
    assert result.mean_rate == Decimal("0.0000000000000000002")
    assert result.min_rate == first.funding_rate
    assert result.max_rate == second.funding_rate
    assert (result.first_rate, result.first_time) == (first.funding_rate, first.funding_time)
    assert (result.last_rate, result.last_time) == (second.funding_rate, second.funding_time)
    assert result.last_rate_asof_end == second.funding_rate
    assert result.last_time_asof_end == second.funding_time
    assert result.age_seconds == 20 * 60
    assert result.availability is AsOfAvailability.OBSERVED


def test_funding_sum_preserves_full_numeric_30_18_precision() -> None:
    rate = Decimal("123456789012.123456789012345678")
    accumulator = FundingAccumulator()
    accumulator.add(_settlement(10, str(rate)))

    result = accumulator.finish(START + timedelta(hours=1))

    assert result.sum_rate == rate
    assert result.mean_rate == rate


def test_funding_sum_and_mean_are_associative_and_context_independent() -> None:
    rows = (
        _settlement(5, "0.1"),
        _settlement(10, "-0.1"),
        _settlement(15, "1E-29"),
    )
    end = START + timedelta(hours=1)
    expected_sum = Decimal("1E-29")
    expected_mean = Decimal("3.33333333333333333333333333333E-30")
    results = []

    contexts = ((7, ROUND_DOWN), (50, ROUND_UP))
    for index, order in enumerate(permutations(rows)):
        precision, rounding = contexts[index % len(contexts)]
        with localcontext() as context:
            context.prec = precision
            context.rounding = rounding
            direct = FundingAccumulator()
            for row in order:
                direct.add(row)
            results.append(direct.finish(end))

    children = []
    for row in rows:
        child = FundingAccumulator()
        child.add(row)
        children.append(child.finish(row.funding_time + timedelta(minutes=1)))
    for index, order in enumerate(permutations(children)):
        precision, rounding = contexts[index % len(contexts)]
        with localcontext() as context:
            context.prec = precision
            context.rounding = rounding
            folded = FundingAccumulator()
            for child in order:
                folded.merge(child)
            results.append(folded.finish(end))

    assert all(result == results[0] for result in results)
    assert results[0].sum_rate == expected_sum
    assert results[0].mean_rate == expected_mean


def test_funding_asof_carry_is_strictly_pre_end_and_never_increments_count() -> None:
    prior = _settlement(-30, "0.002")
    accumulator = FundingAccumulator()
    accumulator.seed_asof(prior)

    result = accumulator.finish(START + timedelta(hours=1))

    assert result.count == 0
    assert result.sum_rate == 0
    assert result.mean_rate is None
    assert result.last_rate_asof_end == prior.funding_rate
    assert result.last_time_asof_end == prior.funding_time
    assert result.availability is AsOfAvailability.CARRIED
    assert result.age_seconds == 90 * 60

    at_end = FundingAccumulator()
    at_end.seed_asof(_settlement(60))
    with pytest.raises(SourceContractError, match="^funding_asof_not_strictly_before_end$"):
        at_end.finish(START + timedelta(hours=1))


def test_funding_direct_reduction_equals_arbitrary_child_folds() -> None:
    prior = _settlement(-20, "0.0005")
    rows = (
        _settlement(5, "0.001"),
        _settlement(22, "-0.0002"),
    )
    end = START + timedelta(hours=1)
    direct = FundingAccumulator()
    direct.seed_asof(prior)
    for row in reversed(rows):
        direct.add(row)
    expected = direct.finish(end)

    child_features = []
    carried = prior
    for row, child_end in zip(
        rows,
        (START + timedelta(minutes=20), START + timedelta(minutes=40)),
        strict=True,
    ):
        child = FundingAccumulator()
        child.seed_asof(carried)
        child.add(row)
        child_features.append(child.finish(child_end))
        carried = row

    for order in permutations(child_features):
        folded = FundingAccumulator()
        for child in order:
            folded.merge(child)
        assert folded.finish(end) == expected
        assert folded.finish(end).age_seconds == 38 * 60


@pytest.mark.parametrize(
    ("context", "schedule", "rows", "state", "terminal", "expected_count", "reasons"),
    [
        (
            _context(applicable=False),
            FundingSchedule((), False, "schedule_unknown"),
            (),
            CoverageState.UNAVAILABLE,
            True,
            0,
            ("not_applicable_to_market",),
        ),
        (
            _context(),
            FundingSchedule((), False, "feed_disabled"),
            (),
            CoverageState.UNAVAILABLE,
            True,
            0,
            ("feed_disabled",),
        ),
        (
            _context(source_cutoff=START + timedelta(minutes=30)),
            FundingSchedule((START + timedelta(minutes=10),), True, None),
            (_settlement(10),),
            CoverageState.PROVISIONAL,
            False,
            1,
            ("source_range_open",),
        ),
        (
            _context(),
            FundingSchedule(
                (START + timedelta(minutes=10), START + timedelta(minutes=20)), True, None
            ),
            (_settlement(20), _settlement(10)),
            CoverageState.COMPLETE,
            True,
            2,
            (),
        ),
        (
            _context(gap_ids=("funding-gap",)),
            FundingSchedule(
                (START + timedelta(minutes=10), START + timedelta(minutes=20)), True, None
            ),
            (_settlement(10),),
            CoverageState.PARTIAL,
            False,
            2,
            ("missing_expected_settlements", "repairable_gap"),
        ),
        (
            _context(source_exhausted=True),
            FundingSchedule(
                (START + timedelta(minutes=10), START + timedelta(minutes=20)), True, None
            ),
            (_settlement(10),),
            CoverageState.MISSING,
            True,
            2,
            ("authoritative_source_exhausted", "missing_expected_settlements"),
        ),
        (
            _context(),
            FundingSchedule((), False, "schedule_unknown"),
            (_settlement(10),),
            CoverageState.SPARSE,
            True,
            None,
            ("schedule_unknown",),
        ),
    ],
)
def test_build_funding_namespace_coverage_states(
    context: NamespaceBuildContext,
    schedule: FundingSchedule,
    rows: tuple[FundingSettlement, ...],
    state: CoverageState,
    terminal: bool,
    expected_count: int | None,
    reasons: tuple[str, ...],
) -> None:
    write = build_funding_namespace(context, rows, None, schedule)

    assert write.coverage.state is state
    assert write.coverage.terminal is terminal
    assert write.coverage.expected_count == expected_count
    assert write.coverage.reason_codes == reasons
    assert write.source_cutoff == context.source_cutoff


@pytest.mark.parametrize(
    "schedule",
    [
        FundingSchedule((), False, "schedule_unknown"),
        FundingSchedule((START + timedelta(minutes=40),), True, None),
    ],
)
def test_open_funding_bucket_stays_provisional_when_history_is_exhausted(
    schedule: FundingSchedule,
) -> None:
    write = build_funding_namespace(
        _context(
            source_cutoff=START + timedelta(minutes=30),
            source_exhausted=True,
        ),
        (),
        None,
        schedule,
    )

    assert write.coverage.state is CoverageState.PROVISIONAL
    assert write.coverage.terminal is False
    assert write.coverage.reason_codes == ("source_range_open",)


def test_build_funding_namespace_counts_real_anchor_as_expected_observation() -> None:
    schedule = FundingSchedule((START + timedelta(minutes=30),), True, None)

    write = build_funding_namespace(
        _context(),
        (_settlement(0, "0.01"), _settlement(30, "0.02")),
        None,
        schedule,
    )

    assert write.coverage.expected_count == 2
    assert write.coverage.observed_count == 2
    assert write.coverage.state is CoverageState.COMPLETE


def test_unknown_funding_schedule_without_reason_uses_canonical_reason() -> None:
    write = build_funding_namespace(
        _context(),
        (),
        None,
        FundingSchedule((), False, None),
    )

    assert write.coverage.state is CoverageState.SPARSE
    assert write.coverage.reason_codes == ("schedule_unknown",)


def test_build_funding_namespace_preserves_carry_and_field_availability() -> None:
    prior = _settlement(-60, "0.000123", interval_minutes=240)

    write = build_funding_namespace(
        _context(),
        (),
        prior,
        FundingSchedule((), False, "schedule_unknown"),
    )

    assert write.features.count == 0
    assert write.features.last_rate_asof_end == Decimal("0.000123")
    assert write.features.availability is AsOfAvailability.CARRIED
    assert write.coverage.observed_count == 0
    assert write.coverage.raw_input_count == 0
    assert write.coverage.native_resolutions_seconds == (14_400,)
    assert write.coverage.field_availability == {
        "age_seconds": True,
        "first_rate": False,
        "first_time": False,
        "last_rate": False,
        "last_rate_asof_end": True,
        "last_time": False,
        "last_time_asof_end": True,
        "max_rate": False,
        "mean_rate": False,
        "min_rate": False,
        "sum_rate": False,
    }


def test_build_funding_namespace_rejects_wrong_instrument_and_out_of_bucket_rows() -> None:
    schedule = FundingSchedule((), False, "schedule_unknown")
    with pytest.raises(SourceContractError, match="^funding_instrument_mismatch$"):
        build_funding_namespace(
            _context(),
            (replace(_settlement(10), instrument_id=8),),
            None,
            schedule,
        )
    with pytest.raises(SourceContractError, match="^funding_out_of_bucket$"):
        build_funding_namespace(_context(), (_settlement(60),), None, schedule)


def test_historical_open_interest_wins_global_slot_without_synthetic_value() -> None:
    polls = tuple(
        _oi(timedelta(minutes=minute, seconds=5), str(100 + minute)) for minute in range(5)
    )
    historical = _oi(
        timedelta(minutes=2, seconds=30, milliseconds=125),
        "999.5",
        resolution_seconds=300,
    )

    selected = select_oi_slots((*polls, historical), START, START + timedelta(minutes=5))

    assert selected == (historical,)
    assert selected[0].sample_time == historical.sample_time
    assert selected[0].open_interest == Decimal("999.5")


def test_open_interest_selector_uses_full_ordering_key_and_is_input_order_independent() -> None:
    earlier_receipt = _oi(
        timedelta(minutes=4, seconds=10, milliseconds=100),
        "104",
        received_offset=timedelta(seconds=1),
    )
    later_receipt = replace(
        earlier_receipt,
        open_interest=Decimal("105"),
        received_time=earlier_receipt.received_time + timedelta(milliseconds=1),
    )
    next_slot = _oi(timedelta(minutes=9, seconds=59, milliseconds=999), "110")
    at_end = _oi(timedelta(minutes=10), "120")
    rows = (at_end, next_slot, later_receipt, earlier_receipt)

    assert select_oi_slots(rows, START, START + timedelta(minutes=10)) == (
        later_receipt,
        next_slot,
    )
    assert select_oi_slots(reversed(rows), START, START + timedelta(minutes=10)) == (
        later_receipt,
        next_slot,
    )


def test_open_interest_selector_rejects_equal_full_key_with_different_value() -> None:
    original = _oi(timedelta(minutes=1, milliseconds=125), "100")
    conflict = replace(original, open_interest=Decimal("101"))

    with pytest.raises(SourceContractError, match="^open_interest_slot_conflict$"):
        select_oi_slots((conflict, original), START, START + timedelta(minutes=5))


def test_open_interest_selector_detects_shadowed_equal_key_conflict() -> None:
    lower = _oi(timedelta(minutes=1, milliseconds=125), "100")
    conflict = replace(lower, open_interest=Decimal("101"))
    higher = _oi(
        timedelta(minutes=2, milliseconds=250),
        "999",
        resolution_seconds=300,
    )

    for rows in ((higher, lower, conflict), (higher, conflict, lower)):
        with pytest.raises(SourceContractError, match="^open_interest_slot_conflict$"):
            select_oi_slots(rows, START, START + timedelta(minutes=5))


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (START + timedelta(minutes=1), START + timedelta(minutes=5)),
        (START, START + timedelta(minutes=6)),
        (START.replace(tzinfo=None), START + timedelta(minutes=5)),
    ],
)
def test_open_interest_selector_requires_utc_aligned_positive_ranges(
    start: datetime, end: datetime
) -> None:
    with pytest.raises(ValueError):
        select_oi_slots((), start, end)


@pytest.mark.parametrize(
    "row",
    [
        _oi(timedelta(seconds=1), resolution_seconds=120),
        _oi(timedelta(seconds=1), source="historical_rest", source_priority=20),
        replace(_oi(timedelta(seconds=1)), open_interest=Decimal("NaN")),
    ],
)
def test_open_interest_selector_rejects_non_native_or_invalid_rows(
    row: OpenInterestSample,
) -> None:
    with pytest.raises(SourceContractError, match="^open_interest_sample_invalid$"):
        select_oi_slots((row,), START, START + timedelta(minutes=5))


def test_open_interest_accumulator_is_order_independent_and_folds_selected_minutes() -> None:
    rows = (
        _oi(timedelta(minutes=1, milliseconds=125), "100.000000000000000001"),
        _oi(timedelta(minutes=6, milliseconds=250), "100.000000000000000003"),
        _oi(timedelta(minutes=11, milliseconds=375), "100.000000000000000002"),
    )
    end = START + timedelta(hours=1)
    direct_results = []
    for order in permutations(rows):
        accumulator = OpenInterestAccumulator()
        for row in order:
            accumulator.add(row)
        direct_results.append(accumulator.finish(end))

    children = []
    for row in rows:
        child = OpenInterestAccumulator()
        child.add(row)
        children.append(child.finish(row.sample_time + timedelta(seconds=1)))
    folded_results = []
    for order in permutations(children):
        accumulator = OpenInterestAccumulator()
        for child in order:
            accumulator.merge(child)
        folded_results.append(accumulator.finish(end))

    assert all(result == direct_results[0] for result in (*direct_results, *folded_results))
    result = direct_results[0]
    assert result.count == 3
    assert result.mean_value == Decimal("100.000000000000000002")
    assert result.absolute_change == Decimal("0.000000000000000001")
    assert result.relative_change == Decimal("9.99999999999999999990000000000E-21")


def test_open_interest_multi_observation_children_fold_exact_sum() -> None:
    rows = (
        _oi(timedelta(minutes=1), "0"),
        _oi(timedelta(minutes=2), "1"),
        _oi(timedelta(minutes=3), "99999999999999999999.999999999999999999"),
    )
    end = START + timedelta(hours=1)
    direct = OpenInterestAccumulator()
    for row in rows:
        direct.add(row)
    expected = direct.finish(end)

    first_child = OpenInterestAccumulator()
    first_child.add(rows[0])
    second_child = OpenInterestAccumulator()
    for row in rows[1:]:
        second_child.add(row)
    persisted_child = decode_feature_value(
        "open_interest",
        encode_feature_value(second_child.finish(START + timedelta(minutes=4))),
    )
    assert isinstance(persisted_child, OpenInterestFeatures)
    folded = OpenInterestAccumulator()
    folded.merge(first_child.finish(START + timedelta(minutes=2)))
    folded.merge(persisted_child)
    actual = folded.finish(end)

    assert actual == expected
    assert actual.sum_value == Decimal("100000000000000000000.999999999999999999")


def test_open_interest_accumulator_zero_first_value_has_no_relative_change() -> None:
    accumulator = OpenInterestAccumulator()
    accumulator.add(_oi(timedelta(minutes=1), "0"))
    accumulator.add(_oi(timedelta(minutes=6), "5"))

    result = accumulator.finish(START + timedelta(hours=1))

    assert result.absolute_change == Decimal("5")
    assert result.relative_change is None


def test_open_interest_feature_encoding_rejects_relative_when_first_value_is_zero() -> None:
    accumulator = OpenInterestAccumulator()
    accumulator.add(_oi(timedelta(minutes=1), "0"))
    accumulator.add(_oi(timedelta(minutes=6), "5"))
    features = accumulator.finish(START + timedelta(hours=1))

    with pytest.raises(ValueError, match="^invalid_open_interest_features$"):
        encode_feature_value(replace(features, relative_change=Decimal("0")))


def test_open_interest_asof_preserves_real_milliseconds_and_floors_age_seconds() -> None:
    prior = _oi(timedelta(milliseconds=-250), "90")
    observed = _oi(timedelta(seconds=10, milliseconds=250), "100")
    accumulator = OpenInterestAccumulator()
    accumulator.seed_asof(prior)
    accumulator.add(observed)

    result = accumulator.finish(START + timedelta(minutes=1))

    assert result.last_time_asof_end == observed.sample_time
    assert result.last_value_asof_end == observed.open_interest
    assert result.age_seconds == 49
    assert result.availability is AsOfAvailability.OBSERVED


def test_dense_current_polls_do_not_reweight_open_interest_mean() -> None:
    historical_rows = tuple(
        _oi(
            timedelta(minutes=minute, milliseconds=125),
            "100",
            resolution_seconds=300,
        )
        for minute in range(0, 60, 5)
    )
    current_rows = tuple(
        _oi(timedelta(minutes=minute, milliseconds=125), "100") for minute in range(60)
    )
    historical_selected = select_oi_slots(historical_rows, START, START + timedelta(hours=1))
    current_selected = select_oi_slots(current_rows, START, START + timedelta(hours=1))

    historical = build_open_interest_namespace(
        _oi_context(),
        historical_selected,
        None,
        raw_input_count=len(historical_rows),
    )
    current = build_open_interest_namespace(
        _oi_context(),
        current_selected,
        None,
        raw_input_count=len(current_rows),
    )

    assert historical.features.mean_value == current.features.mean_value == Decimal("100")
    assert historical.features.count == current.features.count == 12
    assert historical.coverage.expected_count == 12
    assert current.coverage.raw_input_count == 60
    assert current.coverage.observed_count == 12


def test_closed_open_interest_slot_assigns_winner_only_to_actual_minute() -> None:
    rows = tuple(
        _oi(timedelta(minutes=minute, seconds=30), str(100 + minute)) for minute in range(5)
    )
    selected = select_oi_slots(rows, START, START + timedelta(minutes=5))
    winner = selected[0]
    writes = []
    for minute in range(5):
        minute_start = START + timedelta(minutes=minute)
        in_minute = tuple(
            item
            for item in selected
            if minute_start <= item.sample_time < minute_start + timedelta(minutes=1)
        )
        writes.append(
            build_open_interest_namespace(
                _oi_context(
                    duration=DurationCode.PT1M,
                    start=minute_start,
                    source_cutoff=START + timedelta(minutes=5),
                ),
                in_minute,
                None,
                raw_input_count=sum(
                    minute_start <= item.sample_time < minute_start + timedelta(minutes=1)
                    for item in rows
                ),
            )
        )

    assert [write.features.count for write in writes] == [0, 0, 0, 0, 1]
    assert all(write.coverage.expected_count is None for write in writes)
    assert all(write.coverage.terminal for write in writes)
    assert writes[4].features.last_time == winner.sample_time
    assert writes[4].coverage.state is CoverageState.COMPLETE
    assert all(write.coverage.state is CoverageState.SPARSE for write in writes[:4])
    assert writes[0].features.last_value_asof_end is None


def test_every_minute_in_current_open_interest_slot_is_provisional() -> None:
    row = _oi(timedelta(minutes=2, seconds=30), "102")
    writes = []
    for minute in range(5):
        minute_start = START + timedelta(minutes=minute)
        selected = (row,) if minute == 2 else ()
        writes.append(
            build_open_interest_namespace(
                _oi_context(
                    duration=DurationCode.PT1M,
                    start=minute_start,
                    source_cutoff=START + timedelta(minutes=3),
                ),
                selected,
                None,
                raw_input_count=int(minute == 2),
            )
        )

    assert all(write.coverage.state is CoverageState.PROVISIONAL for write in writes)
    assert all(write.coverage.terminal is False for write in writes)


def test_open_interest_expected_slots_use_complete_active_provider_bounds() -> None:
    context = _oi_context(
        source_cutoff=START + timedelta(minutes=43),
        active_start=START + timedelta(minutes=2),
        active_end=START + timedelta(minutes=58),
    )
    selected = tuple(
        _oi(timedelta(minutes=minute, seconds=30), "100") for minute in range(5, 40, 5)
    )

    write = build_open_interest_namespace(
        context,
        selected,
        None,
        raw_input_count=len(selected),
    )

    assert write.coverage.expected_count == 7
    assert write.coverage.observed_count == 7
    assert write.coverage.state is CoverageState.PROVISIONAL
    assert write.coverage.terminal is False


def test_open_interest_excludes_partial_active_edge_slots() -> None:
    complete_slots = tuple(
        _oi(timedelta(minutes=minute, seconds=30), "100") for minute in range(5, 55, 5)
    )
    edge = _oi(
        timedelta(minutes=55, seconds=30),
        "125",
        resolution_seconds=300,
    )
    selected = (_oi(timedelta(minutes=2, seconds=30), "90"), *complete_slots, edge)

    write = build_open_interest_namespace(
        _oi_context(
            source_cutoff=START + timedelta(minutes=58),
            active_start=START + timedelta(minutes=2),
            active_end=START + timedelta(minutes=58),
        ),
        selected,
        None,
        raw_input_count=len(selected),
    )

    assert write.features.count == 10
    assert write.coverage.expected_count == 10
    assert write.coverage.observed_count == 10
    assert write.coverage.state is CoverageState.COMPLETE
    assert write.coverage.terminal is True
    assert write.features.last_time_asof_end == edge.sample_time
    assert write.features.last_value_asof_end == Decimal("125")
    assert write.features.availability is AsOfAvailability.OBSERVED
    assert write.coverage.sources == ("current_poll", "historical_rest")
    assert write.coverage.native_resolutions_seconds == (60, 300)


def test_open_interest_partial_edge_range_waits_for_full_asof_frontier() -> None:
    complete_slots = tuple(
        _oi(timedelta(minutes=minute, seconds=30), "100") for minute in range(5, 55, 5)
    )

    write = build_open_interest_namespace(
        _oi_context(
            source_cutoff=START + timedelta(minutes=55),
            active_start=START + timedelta(minutes=2),
            active_end=START + timedelta(minutes=58),
        ),
        complete_slots,
        None,
        raw_input_count=len(complete_slots),
    )

    assert write.features.count == 10
    assert write.coverage.expected_count == 10
    assert write.coverage.observed_count == 10
    assert write.coverage.state is CoverageState.PROVISIONAL
    assert write.coverage.terminal is False
    assert write.coverage.reason_codes == ("source_range_open",)


def test_unsupported_old_open_interest_is_terminal_unavailable_without_zero() -> None:
    old_start = datetime(2020, 1, 1, tzinfo=UTC)
    write = build_open_interest_namespace(
        _oi_context(
            start=old_start,
            end=old_start + timedelta(hours=1),
            source_cutoff=START,
            active_start=START - timedelta(days=30),
            source_exhausted=True,
        ),
        (),
        None,
        raw_input_count=0,
    )

    assert write.coverage.state is CoverageState.UNAVAILABLE
    assert write.coverage.terminal is True
    assert write.coverage.reason_codes == ("provider_history_unavailable",)
    assert write.features.count == 0
    assert write.features.first_value is None
    assert write.features.mean_value is None
    assert write.features.last_value_asof_end is None
