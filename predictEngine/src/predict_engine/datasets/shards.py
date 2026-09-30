from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig


@dataclass(frozen=True, slots=True)
class DecisionShard:
    decision_start: datetime
    decision_end: datetime
    load_start: datetime
    load_end: datetime


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("dataset_source_bounds_must_be_timezone_aware")
    return value.astimezone(UTC)


def _ceil_minute(value: datetime) -> datetime:
    minute = value.replace(second=0, microsecond=0)
    return minute if value == minute else minute + timedelta(minutes=1)


def _floor_minute(value: datetime) -> datetime:
    return value.replace(second=0, microsecond=0)


def _is_minute_aligned(value: datetime) -> bool:
    return value.second == 0 and value.microsecond == 0


def _next_month(value: datetime) -> datetime:
    if value.month == 12:
        return datetime(value.year + 1, 1, 1, tzinfo=UTC)
    return datetime(value.year, value.month + 1, 1, tzinfo=UTC)


def plan_decision_shards(
    config: DatasetPreparationConfig,
    source_start: datetime,
    source_end: datetime,
) -> tuple[DecisionShard, ...]:
    source_start = _as_utc(source_start)
    source_end = _as_utc(source_end)
    lookback = timedelta(minutes=config.maximum_feature_lookback_minutes)
    lookahead = timedelta(minutes=config.effective_lookahead_minutes)
    feasible_start = _ceil_minute(source_start + lookback)
    feasible_end = _floor_minute(source_end - lookahead)
    if feasible_start >= feasible_end:
        raise ValueError("dataset_source_range_too_short")

    decision_start = config.decision_start or feasible_start
    decision_end = config.decision_end or feasible_end
    if not _is_minute_aligned(decision_start) or not _is_minute_aligned(decision_end):
        raise ValueError("dataset_decision_bounds_not_minute_aligned")
    if decision_start < feasible_start or decision_end > feasible_end:
        raise ValueError("dataset_decision_bounds_outside_source")
    if decision_start >= decision_end:
        raise ValueError("dataset_source_range_too_short")

    shards: list[DecisionShard] = []
    cursor = decision_start
    while cursor < decision_end:
        boundary = min(_next_month(cursor), decision_end)
        shards.append(
            DecisionShard(
                decision_start=cursor,
                decision_end=boundary,
                load_start=cursor - lookback,
                load_end=boundary + lookahead,
            )
        )
        cursor = boundary
    return tuple(shards)
