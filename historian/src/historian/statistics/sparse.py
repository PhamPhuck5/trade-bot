"""Sparse funding statistics with explicit schedule uncertainty."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from typing import Protocol, TypeGuard

from historian.domain.market import FundingSettlement, InstrumentSnapshot, OpenInterestSample
from historian.domain.statistics import (
    AsOfAvailability,
    CoverageState,
    DurationCode,
    FundingFeatures,
    NamespaceCoverage,
    NamespaceWrite,
    OpenInterestFeatures,
)
from historian.exchanges.errors import SourceContractError
from historian.statistics.candles import NamespaceBuildContext

_FUNDING_MEAN_CONTEXT = Context(prec=30, rounding=ROUND_HALF_EVEN)
_OPEN_INTEREST_CONTEXT = Context(prec=38, rounding=ROUND_HALF_EVEN)
_OPEN_INTEREST_SLOT_SECONDS = 300
_OPEN_INTEREST_RESOLUTIONS = frozenset({60, 300})
_OPEN_INTEREST_SOURCES = {
    ("current_poll", 60): 10,
    ("historical_rest", 300): 20,
}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class FundingSchedule:
    expected_times: tuple[datetime, ...]
    known: bool
    reason_code: str | None


class _FundingHistory(Protocol):
    async def read_range(
        self, instrument_id: int, start: datetime, end: datetime
    ) -> Sequence[FundingSettlement]: ...

    async def latest_before(
        self, instrument_id: int, before: datetime
    ) -> FundingSettlement | None: ...


class _MetadataHistory(Protocol):
    async def as_known_at(self, instrument_id: int, at: datetime) -> InstrumentSnapshot | None: ...


class FundingScheduleResolver:
    """Project funding times from a real settlement and point-in-time metadata."""

    def __init__(self, funding: _FundingHistory, metadata: _MetadataHistory) -> None:
        self._funding = funding
        self._metadata = metadata

    async def resolve(self, instrument_id: int, start: datetime, end: datetime) -> FundingSchedule:
        _require_positive_int(instrument_id, "invalid_instrument_id")
        _require_utc(start)
        _require_utc(end)
        if start >= end:
            raise ValueError("invalid_funding_schedule_range")

        anchor = await self._funding.latest_before(instrument_id, start)
        if anchor is None:
            rows = await self._funding.read_range(instrument_id, start, end)
            anchor = min(rows, key=lambda item: item.funding_time, default=None)
        if anchor is None:
            return _unknown_schedule()
        _validate_settlement(anchor)
        if anchor.instrument_id != instrument_id or not anchor.funding_time < end:
            raise SourceContractError("funding_schedule_anchor_invalid")

        point = anchor.funding_time
        expected: list[datetime] = []
        while True:
            snapshot = await self._metadata.as_known_at(instrument_id, point)
            if snapshot is None or not _valid_interval(snapshot.funding_interval_minutes):
                return _unknown_schedule()
            interval_minutes = snapshot.funding_interval_minutes
            assert _valid_interval(interval_minutes)
            point += timedelta(minutes=interval_minutes)
            if point >= end:
                break
            if point >= start:
                expected.append(point)
        return FundingSchedule(tuple(expected), True, None)


class FundingAccumulator:
    """Order-independent exact funding reducer with separately tracked as-of state."""

    def __init__(self) -> None:
        self._count = 0
        self._sum = _ExactDecimalTotal()
        self._first: tuple[datetime, Decimal] | None = None
        self._last: tuple[datetime, Decimal] | None = None
        self._minimum: Decimal | None = None
        self._maximum: Decimal | None = None
        self._asof: tuple[datetime, Decimal, bool] | None = None
        self._observed_times: set[datetime] = set()

    def seed_asof(self, prior: FundingSettlement | None) -> None:
        if prior is None:
            return
        _validate_settlement(prior)
        self._update_asof(prior.funding_time, prior.funding_rate, observed=False)

    def add(self, item: FundingSettlement) -> None:
        _validate_settlement(item)
        if item.funding_time in self._observed_times:
            raise SourceContractError("duplicate_funding_time")
        self._observed_times.add(item.funding_time)
        pair = (item.funding_time, item.funding_rate)
        self._first = _earlier(self._first, pair)
        self._last = _later(self._last, pair)
        self._minimum = _minimum(self._minimum, item.funding_rate)
        self._maximum = _maximum(self._maximum, item.funding_rate)
        self._count += 1
        self._sum.add(item.funding_rate)
        self._update_asof(item.funding_time, item.funding_rate, observed=True)

    def merge(self, child: FundingFeatures) -> None:
        _validate_child(child)
        if child.count:
            assert child.first_time is not None
            assert child.first_rate is not None
            assert child.last_time is not None
            assert child.last_rate is not None
            first = (child.first_time, child.first_rate)
            last = (child.last_time, child.last_rate)
            self._first = _earlier(self._first, first)
            self._last = _later(self._last, last)
            self._minimum = _minimum(self._minimum, child.min_rate)
            self._maximum = _maximum(self._maximum, child.max_rate)
            self._count += child.count
            self._sum.add(child.sum_rate)
        if child.last_time_asof_end is not None:
            assert child.last_rate_asof_end is not None
            self._update_asof(
                child.last_time_asof_end,
                child.last_rate_asof_end,
                observed=child.availability is AsOfAvailability.OBSERVED,
            )

    def finish(self, bucket_end: datetime) -> FundingFeatures:
        _require_utc(bucket_end)
        if self._last is not None and not self._last[0] < bucket_end:
            raise SourceContractError("funding_observation_not_strictly_before_end")
        if self._asof is not None and not self._asof[0] < bucket_end:
            raise SourceContractError("funding_asof_not_strictly_before_end")
        asof_time = None if self._asof is None else self._asof[0]
        asof_rate = None if self._asof is None else self._asof[1]
        sum_rate = self._sum.value()
        return FundingFeatures(
            count=self._count,
            first_rate=None if self._first is None else self._first[1],
            first_time=None if self._first is None else self._first[0],
            last_rate=None if self._last is None else self._last[1],
            last_time=None if self._last is None else self._last[0],
            min_rate=self._minimum,
            max_rate=self._maximum,
            mean_rate=None if self._count == 0 else _funding_mean(sum_rate, self._count),
            sum_rate=sum_rate,
            last_rate_asof_end=asof_rate,
            last_time_asof_end=asof_time,
            age_seconds=(
                None if asof_time is None else int((bucket_end - asof_time).total_seconds())
            ),
            availability=(
                AsOfAvailability.MISSING
                if self._asof is None
                else AsOfAvailability.OBSERVED
                if self._asof[2]
                else AsOfAvailability.CARRIED
            ),
        )

    def _update_asof(self, at: datetime, rate: Decimal, *, observed: bool) -> None:
        candidate = (at, rate, observed)
        if self._asof is None or at > self._asof[0]:
            self._asof = candidate
            return
        if at == self._asof[0]:
            if rate != self._asof[1]:
                raise SourceContractError("funding_time_conflict")
            self._asof = (at, rate, observed or self._asof[2])


def select_oi_slots(
    rows: Iterable[OpenInterestSample],
    aligned_start: datetime,
    aligned_end: datetime,
    *,
    slot_seconds: int = _OPEN_INTEREST_SLOT_SECONDS,
) -> tuple[OpenInterestSample, ...]:
    """Select one authoritative real observation per epoch-aligned OI slot."""

    _require_utc(aligned_start)
    _require_utc(aligned_end)
    if slot_seconds != _OPEN_INTEREST_SLOT_SECONDS:
        raise ValueError("invalid_open_interest_slot_seconds")
    if (
        aligned_start >= aligned_end
        or _floor_oi_slot(aligned_start) != aligned_start
        or _floor_oi_slot(aligned_end) != aligned_end
    ):
        raise ValueError("open_interest_range_must_be_slot_aligned")

    selected: dict[datetime, OpenInterestSample] = {}
    values_by_full_key: dict[
        tuple[datetime, int, datetime, datetime], tuple[Decimal, Decimal | None]
    ] = {}
    instrument_id: int | None = None
    for item in rows:
        _validate_open_interest_sample(item)
        if instrument_id is None:
            instrument_id = item.instrument_id
        elif item.instrument_id != instrument_id:
            raise SourceContractError("open_interest_instrument_mismatch")
        if not aligned_start <= item.sample_time < aligned_end:
            continue
        slot = _floor_oi_slot(item.sample_time)
        full_key = (slot, *_open_interest_order_key(item))
        economic_value = _open_interest_economic_value(item)
        if full_key in values_by_full_key:
            if values_by_full_key[full_key] != economic_value:
                raise SourceContractError("open_interest_slot_conflict")
        else:
            values_by_full_key[full_key] = economic_value
        current = selected.get(slot)
        if current is None:
            selected[slot] = item
            continue
        current_key = _open_interest_order_key(current)
        candidate_key = _open_interest_order_key(item)
        if candidate_key == current_key:
            continue
        if candidate_key > current_key:
            selected[slot] = item
    return tuple(sorted(selected.values(), key=lambda item: item.sample_time))


class OpenInterestAccumulator:
    """Order-independent selected-OI reducer with separately tracked as-of state."""

    def __init__(self) -> None:
        self._count = 0
        self._sum = _ExactDecimalTotal()
        self._first: tuple[datetime, Decimal] | None = None
        self._last: tuple[datetime, Decimal] | None = None
        self._minimum: Decimal | None = None
        self._maximum: Decimal | None = None
        self._asof: tuple[datetime, Decimal, bool] | None = None
        self._observed: dict[datetime, Decimal] = {}

    def seed_asof(self, prior: OpenInterestSample | None) -> None:
        if prior is None:
            return
        _validate_open_interest_sample(prior)
        self._update_asof(prior.sample_time, prior.open_interest, observed=False)

    def add(self, item: OpenInterestSample) -> None:
        _validate_open_interest_sample(item)
        existing = self._observed.get(item.sample_time)
        if existing is not None:
            if existing != item.open_interest:
                raise SourceContractError("open_interest_time_conflict")
            raise SourceContractError("duplicate_open_interest_time")
        self._observed[item.sample_time] = item.open_interest
        pair = (item.sample_time, item.open_interest)
        self._first = _oi_earlier(self._first, pair)
        self._last = _oi_later(self._last, pair)
        self._minimum = _minimum(self._minimum, item.open_interest)
        self._maximum = _maximum(self._maximum, item.open_interest)
        self._count += 1
        self._sum.add(item.open_interest)
        self._update_asof(item.sample_time, item.open_interest, observed=True)

    def merge(self, child: OpenInterestFeatures) -> None:
        _validate_open_interest_child(child)
        if child.count:
            assert child.first_time is not None
            assert child.first_value is not None
            assert child.last_time is not None
            assert child.last_value is not None
            assert child.mean_value is not None
            self._first = _oi_earlier(
                self._first,
                (child.first_time, child.first_value),
            )
            self._last = _oi_later(
                self._last,
                (child.last_time, child.last_value),
            )
            self._minimum = _minimum(self._minimum, child.min_value)
            self._maximum = _maximum(self._maximum, child.max_value)
            self._count += child.count
            self._sum.add(child.sum_value)
        if child.last_time_asof_end is not None:
            assert child.last_value_asof_end is not None
            self._update_asof(
                child.last_time_asof_end,
                child.last_value_asof_end,
                observed=child.availability is AsOfAvailability.OBSERVED,
            )

    def finish(self, bucket_end: datetime) -> OpenInterestFeatures:
        _require_utc(bucket_end)
        if self._last is not None and not self._last[0] < bucket_end:
            raise SourceContractError("open_interest_observation_not_strictly_before_end")
        if self._asof is not None and not self._asof[0] < bucket_end:
            raise SourceContractError("open_interest_asof_not_strictly_before_end")
        total = self._sum.value()
        first_value = None if self._first is None else self._first[1]
        last_value = None if self._last is None else self._last[1]
        absolute_change = (
            None
            if first_value is None or last_value is None
            else _oi_subtract(last_value, first_value)
        )
        relative_change = (
            None
            if absolute_change is None or first_value is None or first_value == 0
            else _oi_divide(absolute_change, first_value)
        )
        asof_time = None if self._asof is None else self._asof[0]
        return OpenInterestFeatures(
            count=self._count,
            first_value=first_value,
            first_time=None if self._first is None else self._first[0],
            last_value=last_value,
            last_time=None if self._last is None else self._last[0],
            min_value=self._minimum,
            max_value=self._maximum,
            mean_value=None if self._count == 0 else _oi_divide(total, Decimal(self._count)),
            absolute_change=absolute_change,
            relative_change=relative_change,
            last_value_asof_end=None if self._asof is None else self._asof[1],
            last_time_asof_end=asof_time,
            age_seconds=(
                None if asof_time is None else int((bucket_end - asof_time).total_seconds())
            ),
            availability=(
                AsOfAvailability.MISSING
                if self._asof is None
                else AsOfAvailability.OBSERVED
                if self._asof[2]
                else AsOfAvailability.CARRIED
            ),
            sum_value=total,
        )

    def _update_asof(self, at: datetime, value: Decimal, *, observed: bool) -> None:
        if self._asof is None or at > self._asof[0]:
            self._asof = (at, value, observed)
            return
        if at == self._asof[0]:
            if value != self._asof[1]:
                raise SourceContractError("open_interest_time_conflict")
            self._asof = (at, value, observed or self._asof[2])


class _ExactDecimalTotal:
    """Accumulate finite decimals as an integer coefficient without context rounding."""

    def __init__(self) -> None:
        self._coefficient = 0
        self._exponent = 0

    def add(self, value: Decimal) -> None:
        decimal_tuple = value.as_tuple()
        exponent = decimal_tuple.exponent
        if not isinstance(exponent, int):
            raise ValueError("statistics_total_must_be_finite")
        coefficient = 0
        for digit in decimal_tuple.digits:
            coefficient = coefficient * 10 + digit
        if decimal_tuple.sign:
            coefficient = -coefficient
        self._add_coefficient(coefficient, exponent)

    def _add_coefficient(self, coefficient: int, exponent: int) -> None:
        if coefficient == 0:
            return
        if self._coefficient == 0:
            self._coefficient = coefficient
            self._exponent = exponent
            self._compact()
            return
        common_exponent = min(self._exponent, exponent)
        self._coefficient = self._coefficient * 10 ** (
            self._exponent - common_exponent
        ) + coefficient * 10 ** (exponent - common_exponent)
        self._exponent = common_exponent
        self._compact()

    def value(self) -> Decimal:
        if self._coefficient == 0:
            return Decimal(0)
        digits = tuple(int(digit) for digit in str(abs(self._coefficient)))
        return Decimal((int(self._coefficient < 0), digits, self._exponent))

    def _compact(self) -> None:
        if self._coefficient == 0:
            self._exponent = 0
            return
        while self._coefficient % 10 == 0:
            self._coefficient //= 10
            self._exponent += 1


def build_funding_namespace(
    context: NamespaceBuildContext,
    settlements: Iterable[FundingSettlement],
    prior: FundingSettlement | None,
    schedule: FundingSchedule,
) -> NamespaceWrite:
    """Build one funding namespace from settled observations and explicit coverage facts."""

    _validate_context(context)
    _validate_schedule(schedule)
    raw = tuple(settlements)
    for item in raw:
        _validate_settlement(item)
        if item.instrument_id != context.instrument_id:
            raise SourceContractError("funding_instrument_mismatch")
        if not context.bucket.start <= item.funding_time < context.bucket.end:
            raise SourceContractError("funding_out_of_bucket")
    if prior is not None:
        _validate_settlement(prior)
        if prior.instrument_id != context.instrument_id:
            raise SourceContractError("funding_instrument_mismatch")
        if not prior.funding_time < context.bucket.start:
            raise SourceContractError("funding_prior_must_precede_bucket")

    active_start = max(context.bucket.start, context.active_start)
    active_end = min(context.bucket.end, context.active_end or context.bucket.end)
    active = active_start < active_end
    selected = tuple(item for item in raw if active_start <= item.funding_time < active_end)
    unavailable_reason = _unavailable_reason(context, schedule, active)
    expected_count: int | None
    reasons: tuple[str, ...]
    if unavailable_reason is not None:
        features = _unavailable_features()
        state = CoverageState.UNAVAILABLE
        terminal = True
        expected_count = 0
        reasons = (unavailable_reason,)
    else:
        accumulator = FundingAccumulator()
        accumulator.seed_asof(prior)
        for item in selected:
            accumulator.add(item)
        features = accumulator.finish(context.bucket.end)
        expected_times = frozenset(
            item for item in schedule.expected_times if active_start <= item < active_end
        )
        observed_times = frozenset(item.funding_time for item in selected)
        expected_count = len(expected_times.union(observed_times)) if schedule.known else None
        missing = expected_times.difference(observed_times)
        state, terminal, reasons = _funding_coverage_state(
            schedule=schedule,
            missing=bool(missing),
            range_closed=context.source_cutoff >= active_end,
            source_exhausted=context.source_exhausted,
        )

    included = () if unavailable_reason is not None else (*selected, *((prior,) if prior else ()))
    intervals = tuple(
        sorted(
            {
                item.funding_interval_minutes * 60
                for item in included
                if _valid_interval(item.funding_interval_minutes)
            }
        )
    )
    gap_ids = tuple(sorted(set(context.gap_ids)))
    return NamespaceWrite(
        instrument_id=context.instrument_id,
        namespace="funding",
        bucket=context.bucket,
        feature_schema_version=context.feature_schema_version,
        source_cutoff=context.source_cutoff,
        features=features,
        coverage=NamespaceCoverage(
            state=state,
            terminal=terminal,
            expected_count=expected_count,
            observed_count=features.count,
            raw_input_count=len(raw),
            gap_ids=gap_ids,
            sources=tuple(sorted({item.source for item in included})),
            native_resolutions_seconds=intervals,
            field_availability=_funding_field_availability(features),
            reason_codes=reasons,
        ),
    )


def build_open_interest_namespace(
    context: NamespaceBuildContext,
    selected_rows: Iterable[OpenInterestSample],
    prior: OpenInterestSample | None,
    *,
    raw_input_count: int,
) -> NamespaceWrite:
    """Build OI statistics from already selected canonical-slot observations."""

    _validate_open_interest_context(context)
    if (
        isinstance(raw_input_count, bool)
        or not isinstance(raw_input_count, int)
        or raw_input_count < 0
    ):
        raise ValueError("invalid_open_interest_raw_input_count")
    raw = tuple(selected_rows)
    seen_slots: set[datetime] = set()
    for item in raw:
        _validate_open_interest_sample(item)
        if item.instrument_id != context.instrument_id:
            raise SourceContractError("open_interest_instrument_mismatch")
        if not context.bucket.start <= item.sample_time < context.bucket.end:
            raise SourceContractError("open_interest_out_of_bucket")
        slot = _floor_oi_slot(item.sample_time)
        if slot in seen_slots:
            raise SourceContractError("duplicate_open_interest_slot")
        seen_slots.add(slot)
    if raw_input_count < len(raw):
        raise ValueError("open_interest_selected_exceeds_input")
    if prior is not None:
        _validate_open_interest_sample(prior)
        if prior.instrument_id != context.instrument_id:
            raise SourceContractError("open_interest_instrument_mismatch")
        if not prior.sample_time < context.bucket.start:
            raise SourceContractError("open_interest_prior_must_precede_bucket")

    active_start = max(context.bucket.start, context.active_start)
    active_end = min(context.bucket.end, context.active_end or context.bucket.end)
    active = active_start < active_end
    unavailable_reason = _open_interest_unavailable_reason(context, active)
    provenance_rows: tuple[OpenInterestSample, ...] = ()
    expected_count: int | None
    reasons: tuple[str, ...]
    if unavailable_reason is not None:
        features = _unavailable_open_interest_features()
        selected: tuple[OpenInterestSample, ...] = ()
        state = CoverageState.UNAVAILABLE
        terminal = True
        expected_count = 0
        reasons = (unavailable_reason,)
    else:
        active_rows = tuple(item for item in raw if active_start <= item.sample_time < active_end)
        provenance_rows = active_rows
        if context.bucket.duration is DurationCode.PT1M:
            selected = active_rows
        else:
            complete_start = _ceil_oi_slot(active_start)
            complete_end = _floor_oi_slot(min(active_end, context.source_cutoff))
            selected = tuple(
                item
                for item in raw
                if complete_start <= _floor_oi_slot(item.sample_time) < complete_end
            )
        accumulator = OpenInterestAccumulator()
        accumulator.seed_asof(prior)
        for item in selected:
            accumulator.add(item)
        for item in active_rows:
            accumulator._update_asof(item.sample_time, item.open_interest, observed=True)
        features = accumulator.finish(context.bucket.end)
        expected_count = _expected_open_interest_slots(
            context,
            active_start=active_start,
            active_end=active_end,
        )
        state, terminal, reasons = _open_interest_coverage_state(
            context,
            active_start=active_start,
            active_end=active_end,
            expected_count=expected_count,
            observed_count=features.count,
        )

    included = (
        () if unavailable_reason is not None else (*provenance_rows, *((prior,) if prior else ()))
    )
    return NamespaceWrite(
        instrument_id=context.instrument_id,
        namespace="open_interest",
        bucket=context.bucket,
        feature_schema_version=context.feature_schema_version,
        source_cutoff=context.source_cutoff,
        features=features,
        coverage=NamespaceCoverage(
            state=state,
            terminal=terminal,
            expected_count=expected_count,
            observed_count=features.count,
            raw_input_count=raw_input_count,
            gap_ids=tuple(sorted(set(context.gap_ids))),
            sources=tuple(sorted({item.source for item in included})),
            native_resolutions_seconds=tuple(
                sorted({item.resolution_seconds for item in included})
            ),
            field_availability=_open_interest_field_availability(features),
            reason_codes=reasons,
        ),
    )


def _unknown_schedule() -> FundingSchedule:
    return FundingSchedule((), False, "schedule_unknown")


def _funding_coverage_state(
    *,
    schedule: FundingSchedule,
    missing: bool,
    range_closed: bool,
    source_exhausted: bool,
) -> tuple[CoverageState, bool, tuple[str, ...]]:
    if not range_closed:
        return CoverageState.PROVISIONAL, False, ("source_range_open",)
    if not schedule.known:
        return CoverageState.SPARSE, True, (schedule.reason_code or "schedule_unknown",)
    if missing:
        if source_exhausted:
            return (
                CoverageState.MISSING,
                True,
                ("authoritative_source_exhausted", "missing_expected_settlements"),
            )
        return (
            CoverageState.PARTIAL,
            False,
            ("missing_expected_settlements", "repairable_gap"),
        )
    return CoverageState.COMPLETE, True, ()


def _unavailable_reason(
    context: NamespaceBuildContext, schedule: FundingSchedule, active: bool
) -> str | None:
    if not context.applicable:
        return "not_applicable_to_market"
    if schedule.reason_code == "feed_disabled":
        return "feed_disabled"
    if not active:
        return "instrument_not_active"
    return None


def _unavailable_features() -> FundingFeatures:
    return FundingFeatures(
        count=0,
        first_rate=None,
        first_time=None,
        last_rate=None,
        last_time=None,
        min_rate=None,
        max_rate=None,
        mean_rate=None,
        sum_rate=Decimal(0),
        last_rate_asof_end=None,
        last_time_asof_end=None,
        age_seconds=None,
        availability=AsOfAvailability.UNAVAILABLE,
    )


def _funding_field_availability(features: FundingFeatures) -> dict[str, bool]:
    observed = features.count > 0
    asof = features.last_time_asof_end is not None
    return {
        "age_seconds": features.age_seconds is not None,
        "first_rate": features.first_rate is not None,
        "first_time": features.first_time is not None,
        "last_rate": features.last_rate is not None,
        "last_rate_asof_end": features.last_rate_asof_end is not None,
        "last_time": features.last_time is not None,
        "last_time_asof_end": asof,
        "max_rate": features.max_rate is not None,
        "mean_rate": features.mean_rate is not None,
        "min_rate": features.min_rate is not None,
        "sum_rate": observed,
    }


def _validate_context(context: NamespaceBuildContext) -> None:
    if not isinstance(context, NamespaceBuildContext):
        raise TypeError("funding_namespace_context_required")
    _require_positive_int(context.instrument_id, "invalid_instrument_id")
    _require_positive_int(context.feature_schema_version, "invalid_feature_schema_version")
    _require_utc(context.bucket.start)
    _require_utc(context.bucket.end)
    _require_utc(context.source_cutoff)
    _require_utc(context.active_start)
    if context.bucket.start >= context.bucket.end:
        raise ValueError("invalid_statistics_bucket")
    if context.active_end is not None:
        _require_utc(context.active_end)
    if any(not isinstance(item, str) or not item for item in context.gap_ids):
        raise ValueError("invalid_funding_gap_ids")
    if not isinstance(context.source_exhausted, bool) or not isinstance(context.applicable, bool):
        raise ValueError("invalid_funding_namespace_context")


def _validate_schedule(schedule: FundingSchedule) -> None:
    if not isinstance(schedule, FundingSchedule) or not isinstance(schedule.known, bool):
        raise TypeError("funding_schedule_required")
    if schedule.known and schedule.reason_code is not None:
        raise ValueError("invalid_funding_schedule")
    if schedule.reason_code is not None and (
        not isinstance(schedule.reason_code, str) or not schedule.reason_code
    ):
        raise ValueError("invalid_funding_schedule")
    previous: datetime | None = None
    for item in schedule.expected_times:
        _require_utc(item)
        if previous is not None and item <= previous:
            raise ValueError("funding_schedule_times_not_strictly_ordered")
        previous = item


def _validate_settlement(item: FundingSettlement) -> None:
    if not isinstance(item, FundingSettlement):
        raise TypeError("funding_settlement_required")
    _require_positive_int(item.instrument_id, "invalid_instrument_id")
    _require_utc(item.funding_time)
    _require_utc(item.received_time)
    if not isinstance(item.funding_rate, Decimal) or not item.funding_rate.is_finite():
        raise SourceContractError("funding_rate_invalid")


def _validate_child(child: FundingFeatures) -> None:
    if not isinstance(child, FundingFeatures):
        raise TypeError("funding_features_required")
    if isinstance(child.count, bool) or not isinstance(child.count, int) or child.count < 0:
        raise ValueError("invalid_funding_child")
    observed_fields = (
        child.first_rate,
        child.first_time,
        child.last_rate,
        child.last_time,
        child.min_rate,
        child.max_rate,
        child.mean_rate,
    )
    if child.count == 0:
        if any(item is not None for item in observed_fields) or child.sum_rate != 0:
            raise ValueError("invalid_funding_child")
    elif any(item is None for item in observed_fields):
        raise ValueError("invalid_funding_child")
    elif child.mean_rate != _funding_mean(child.sum_rate, child.count):
        raise ValueError("invalid_funding_child")
    if (child.last_rate_asof_end is None) != (child.last_time_asof_end is None):
        raise ValueError("invalid_funding_child")
    if child.last_time_asof_end is not None:
        _require_utc(child.last_time_asof_end)


def _earlier(
    current: tuple[datetime, Decimal] | None,
    candidate: tuple[datetime, Decimal],
) -> tuple[datetime, Decimal]:
    if current is None or candidate[0] < current[0]:
        return candidate
    if candidate[0] == current[0] and candidate[1] != current[1]:
        raise SourceContractError("funding_time_conflict")
    return current


def _later(
    current: tuple[datetime, Decimal] | None,
    candidate: tuple[datetime, Decimal],
) -> tuple[datetime, Decimal]:
    if current is None or candidate[0] > current[0]:
        return candidate
    if candidate[0] == current[0] and candidate[1] != current[1]:
        raise SourceContractError("funding_time_conflict")
    return current


def _minimum(current: Decimal | None, candidate: Decimal | None) -> Decimal | None:
    if candidate is None:
        return current
    return candidate if current is None else min(current, candidate)


def _maximum(current: Decimal | None, candidate: Decimal | None) -> Decimal | None:
    if candidate is None:
        return current
    return candidate if current is None else max(current, candidate)


def _funding_mean(total: Decimal, count: int) -> Decimal:
    """Round a possibly repeating mean to the source NUMERIC(30,18) precision."""

    with localcontext(_FUNDING_MEAN_CONTEXT) as context:
        return context.divide(total, Decimal(count))


def _open_interest_order_key(item: OpenInterestSample) -> tuple[int, datetime, datetime]:
    return item.source_priority, item.sample_time, item.received_time


def _open_interest_economic_value(item: OpenInterestSample) -> tuple[Decimal, Decimal | None]:
    return item.open_interest, item.open_interest_value


def _floor_oi_slot(value: datetime) -> datetime:
    _require_utc(value)
    slot = timedelta(seconds=_OPEN_INTEREST_SLOT_SECONDS)
    return _EPOCH + ((value - _EPOCH) // slot) * slot


def _ceil_oi_slot(value: datetime) -> datetime:
    floor = _floor_oi_slot(value)
    return floor if value == floor else floor + timedelta(seconds=_OPEN_INTEREST_SLOT_SECONDS)


def _validate_open_interest_sample(item: OpenInterestSample) -> None:
    if not isinstance(item, OpenInterestSample):
        raise TypeError("open_interest_sample_required")
    valid_source = _OPEN_INTEREST_SOURCES.get((item.source, item.resolution_seconds))
    if (
        isinstance(item.instrument_id, bool)
        or not isinstance(item.instrument_id, int)
        or item.instrument_id <= 0
        or item.resolution_seconds not in _OPEN_INTEREST_RESOLUTIONS
        or valid_source != item.source_priority
    ):
        raise SourceContractError("open_interest_sample_invalid")
    _require_utc(item.sample_time)
    _require_utc(item.received_time)
    values = (item.open_interest, item.open_interest_value)
    if any(
        value is not None and (not isinstance(value, Decimal) or not value.is_finite() or value < 0)
        for value in values
    ):
        raise SourceContractError("open_interest_sample_invalid")


def _validate_open_interest_child(child: OpenInterestFeatures) -> None:
    if not isinstance(child, OpenInterestFeatures):
        raise TypeError("open_interest_features_required")
    if isinstance(child.count, bool) or not isinstance(child.count, int) or child.count < 0:
        raise ValueError("invalid_open_interest_child")
    observed_fields = (
        child.first_value,
        child.first_time,
        child.last_value,
        child.last_time,
        child.min_value,
        child.max_value,
        child.mean_value,
        child.absolute_change,
    )
    if child.count == 0:
        if (
            any(item is not None for item in (*observed_fields, child.relative_change))
            or child.sum_value != 0
        ):
            raise ValueError("invalid_open_interest_child")
    elif any(item is None for item in observed_fields):
        raise ValueError("invalid_open_interest_child")
    elif (
        not isinstance(child.sum_value, Decimal)
        or not child.sum_value.is_finite()
        or child.sum_value < 0
        or child.mean_value != _oi_divide(child.sum_value, Decimal(child.count))
    ):
        raise ValueError("invalid_open_interest_child")
    elif child.first_value == 0 and child.relative_change is not None:
        raise ValueError("invalid_open_interest_child")
    elif child.first_value != 0 and child.relative_change is None:
        raise ValueError("invalid_open_interest_child")
    if (child.last_value_asof_end is None) != (child.last_time_asof_end is None):
        raise ValueError("invalid_open_interest_child")
    for item in (child.first_time, child.last_time, child.last_time_asof_end):
        if item is not None:
            _require_utc(item)


def _validate_open_interest_context(context: NamespaceBuildContext) -> None:
    if not isinstance(context, NamespaceBuildContext):
        raise TypeError("open_interest_namespace_context_required")
    _require_positive_int(context.instrument_id, "invalid_instrument_id")
    _require_positive_int(context.feature_schema_version, "invalid_feature_schema_version")
    _require_utc(context.bucket.start)
    _require_utc(context.bucket.end)
    _require_utc(context.source_cutoff)
    _require_utc(context.active_start)
    if context.bucket.start >= context.bucket.end:
        raise ValueError("invalid_statistics_bucket")
    if context.active_end is not None:
        _require_utc(context.active_end)
    if any(not isinstance(item, str) or not item for item in context.gap_ids):
        raise ValueError("invalid_open_interest_gap_ids")
    if not isinstance(context.source_exhausted, bool) or not isinstance(context.applicable, bool):
        raise ValueError("invalid_open_interest_namespace_context")


def _open_interest_unavailable_reason(context: NamespaceBuildContext, active: bool) -> str | None:
    if not context.applicable:
        return "not_applicable_to_market"
    if active:
        return None
    if context.source_exhausted and context.bucket.end <= context.active_start:
        return "provider_history_unavailable"
    return "instrument_not_active"


def _expected_open_interest_slots(
    context: NamespaceBuildContext,
    *,
    active_start: datetime,
    active_end: datetime,
) -> int | None:
    if context.bucket.duration is DurationCode.PT1M:
        return None
    first = _ceil_oi_slot(active_start)
    provider_end = min(active_end, context.source_cutoff)
    last = _floor_oi_slot(provider_end)
    if last <= first:
        return 0
    return (last - first) // timedelta(seconds=_OPEN_INTEREST_SLOT_SECONDS)


def _open_interest_coverage_state(
    context: NamespaceBuildContext,
    *,
    active_start: datetime,
    active_end: datetime,
    expected_count: int | None,
    observed_count: int,
) -> tuple[CoverageState, bool, tuple[str, ...]]:
    if context.bucket.duration is DurationCode.PT1M:
        containing_slot_end = _floor_oi_slot(context.bucket.start) + timedelta(
            seconds=_OPEN_INTEREST_SLOT_SECONDS
        )
        if context.source_cutoff < min(
            containing_slot_end, context.active_end or containing_slot_end
        ):
            return CoverageState.PROVISIONAL, False, ("source_range_open",)
        if context.gap_ids and not context.source_exhausted and observed_count == 0:
            return (
                CoverageState.PARTIAL,
                False,
                ("missing_open_interest_observation", "repairable_gap"),
            )
        if observed_count:
            return CoverageState.COMPLETE, True, ()
        return CoverageState.SPARSE, True, ("canonical_slot_winner_in_other_minute",)

    assert expected_count is not None
    range_closed = context.source_cutoff >= active_end
    if not range_closed:
        return CoverageState.PROVISIONAL, False, ("source_range_open",)
    if context.gap_ids and observed_count < expected_count and not context.source_exhausted:
        return (
            CoverageState.PARTIAL,
            False,
            ("missing_open_interest_slots", "repairable_gap"),
        )
    if observed_count == expected_count:
        return CoverageState.COMPLETE, True, ()
    return CoverageState.SPARSE, True, ("missing_open_interest_slots",)


def _unavailable_open_interest_features() -> OpenInterestFeatures:
    return OpenInterestFeatures(
        count=0,
        first_value=None,
        first_time=None,
        last_value=None,
        last_time=None,
        min_value=None,
        max_value=None,
        mean_value=None,
        absolute_change=None,
        relative_change=None,
        last_value_asof_end=None,
        last_time_asof_end=None,
        age_seconds=None,
        availability=AsOfAvailability.UNAVAILABLE,
        sum_value=Decimal(0),
    )


def _open_interest_field_availability(features: OpenInterestFeatures) -> dict[str, bool]:
    return {
        "absolute_change": features.absolute_change is not None,
        "age_seconds": features.age_seconds is not None,
        "first_time": features.first_time is not None,
        "first_value": features.first_value is not None,
        "last_time": features.last_time is not None,
        "last_time_asof_end": features.last_time_asof_end is not None,
        "last_value": features.last_value is not None,
        "last_value_asof_end": features.last_value_asof_end is not None,
        "max_value": features.max_value is not None,
        "mean_value": features.mean_value is not None,
        "min_value": features.min_value is not None,
        "relative_change": features.relative_change is not None,
        "sum_value": features.count > 0,
    }


def _oi_earlier(
    current: tuple[datetime, Decimal] | None,
    candidate: tuple[datetime, Decimal],
) -> tuple[datetime, Decimal]:
    if current is None or candidate[0] < current[0]:
        return candidate
    if candidate[0] == current[0] and candidate[1] != current[1]:
        raise SourceContractError("open_interest_time_conflict")
    return current


def _oi_later(
    current: tuple[datetime, Decimal] | None,
    candidate: tuple[datetime, Decimal],
) -> tuple[datetime, Decimal]:
    if current is None or candidate[0] > current[0]:
        return candidate
    if candidate[0] == current[0] and candidate[1] != current[1]:
        raise SourceContractError("open_interest_time_conflict")
    return current


def _oi_subtract(left: Decimal, right: Decimal) -> Decimal:
    with localcontext(_OPEN_INTEREST_CONTEXT) as context:
        return context.subtract(left, right)


def _oi_divide(numerator: Decimal, denominator: Decimal) -> Decimal:
    with localcontext(_OPEN_INTEREST_CONTEXT) as context:
        return context.divide(numerator, denominator)


def _valid_interval(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _require_positive_int(value: object, code: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(code)


def _require_utc(value: object) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise ValueError("timestamp_must_be_utc")
