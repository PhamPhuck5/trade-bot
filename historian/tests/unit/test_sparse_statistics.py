from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import ROUND_DOWN, ROUND_UP, Decimal, localcontext
from itertools import permutations
from types import SimpleNamespace

import pytest

from historian.domain.market import FundingSettlement
from historian.domain.statistics import (
    AsOfAvailability,
    Bucket,
    CoverageState,
    DurationCode,
)
from historian.exchanges.errors import SourceContractError
from historian.statistics.candles import NamespaceBuildContext
from historian.statistics.sparse import (
    FundingAccumulator,
    FundingSchedule,
    FundingScheduleResolver,
    build_funding_namespace,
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
