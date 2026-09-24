"""Sparse funding statistics with explicit schedule uncertainty."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from typing import Protocol, TypeGuard

from historian.domain.market import FundingSettlement, InstrumentSnapshot
from historian.domain.statistics import (
    AsOfAvailability,
    CoverageState,
    FundingFeatures,
    NamespaceCoverage,
    NamespaceWrite,
)
from historian.exchanges.errors import SourceContractError
from historian.statistics.candles import NamespaceBuildContext

_FUNDING_MEAN_CONTEXT = Context(prec=30, rounding=ROUND_HALF_EVEN)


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


class _ExactDecimalTotal:
    """Accumulate finite decimals as an integer coefficient without context rounding."""

    def __init__(self) -> None:
        self._coefficient = 0
        self._exponent = 0

    def add(self, value: Decimal) -> None:
        decimal_tuple = value.as_tuple()
        exponent = decimal_tuple.exponent
        if not isinstance(exponent, int):
            raise ValueError("funding_total_must_be_finite")
        coefficient = 0
        for digit in decimal_tuple.digits:
            coefficient = coefficient * 10 + digit
        if decimal_tuple.sign:
            coefficient = -coefficient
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
