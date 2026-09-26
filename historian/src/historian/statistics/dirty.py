"""Bounded dirty-range codec stored inside collector checkpoint JSON."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

DIRTY_KEY = "statistics_dirty_v1"
APPENDS_KEY = "statistics_dirty_appends_v1"
GENERATION_KEY = "statistics_dirty_generation"
DEFAULT_MAX_RANGES = 32
_INVALID = "checkpoint_statistics_dirty_invalid"


@dataclass(frozen=True, slots=True)
class StatisticsDirtyRange:
    start: datetime
    end: datetime


def add_dirty_range(
    checkpoint: Mapping[str, object],
    start: datetime,
    end: datetime,
    *,
    max_ranges: int = DEFAULT_MAX_RANGES,
) -> dict[str, object]:
    """Add one UTC half-open range without disturbing other checkpoint fields."""

    _validate_limit(max_ranges)
    new_range = _range(start, end)
    ranges = _coalesce((*read_dirty_ranges(checkpoint), new_range), max_ranges=max_ranges)
    return _with_ranges(checkpoint, ranges)


def read_dirty_ranges(
    checkpoint: Mapping[str, object],
) -> tuple[StatisticsDirtyRange, ...]:
    """Decode, normalize and bound the version-one dirty payload."""

    try:
        if not isinstance(checkpoint, Mapping):
            raise ValueError(_INVALID)
        if DIRTY_KEY not in checkpoint:
            return ()
        payload = checkpoint[DIRTY_KEY]
        if not isinstance(payload, list):
            raise ValueError(_INVALID)
        decoded: list[StatisticsDirtyRange] = []
        for item in payload:
            if not isinstance(item, Mapping) or set(item) != {"start", "end"}:
                raise ValueError(_INVALID)
            decoded.append(_range(_parse_utc(item["start"]), _parse_utc(item["end"])))
        return _coalesce(decoded, max_ranges=DEFAULT_MAX_RANGES)
    except (KeyError, TypeError, ValueError) as error:
        if isinstance(error, ValueError) and str(error) == _INVALID:
            raise
        raise ValueError(_INVALID) from error


def clear_dirty_through(checkpoint: Mapping[str, object], through: datetime) -> dict[str, object]:
    """Clear only the committed prefix, retaining every uncommitted suffix."""

    _require_utc(through)
    remaining = []
    for item in read_dirty_ranges(checkpoint):
        if item.end <= through:
            continue
        remaining.append(
            StatisticsDirtyRange(max(item.start, through), item.end)
            if item.start < through
            else item
        )
    return _with_ranges(checkpoint, tuple(remaining))


def append_dirty_range(
    checkpoint: Mapping[str, object], start: datetime, end: datetime
) -> dict[str, object]:
    """Record an append separately so a concurrent overlap survives prefix clearing."""
    result = add_dirty_range(checkpoint, start, end)
    generation = result.get(GENERATION_KEY, 0)
    if type(generation) is not int or generation < 0:
        raise ValueError(_INVALID)
    appends = result.get(APPENDS_KEY, [])
    if not isinstance(appends, list):
        raise ValueError(_INVALID)
    result[GENERATION_KEY] = generation + 1
    result[APPENDS_KEY] = [
        *appends,
        {"generation": generation + 1, "start": _encode_utc(start), "end": _encode_utc(end)},
    ]
    return result


def clear_processed_snapshot(
    checkpoint: Mapping[str, object], snapshot_generation: int, through: datetime
) -> dict[str, object]:
    """Clear the processed prefix, then restore appends made after its snapshot."""
    result = clear_dirty_through(checkpoint, through)
    appends = checkpoint.get(APPENDS_KEY, [])
    if not isinstance(appends, list):
        raise ValueError(_INVALID)
    remaining = []
    for entry in appends:
        if not isinstance(entry, Mapping) or type(entry.get("generation")) is not int:
            raise ValueError(_INVALID)
        generation = entry["generation"]
        if generation > snapshot_generation:
            start = _parse_utc(entry.get("start"))
            end = _parse_utc(entry.get("end"))
            result = add_dirty_range(result, start, end)
            remaining.append(dict(entry))
    if remaining:
        result[APPENDS_KEY] = remaining
    else:
        result.pop(APPENDS_KEY, None)
    return result


def _coalesce(
    ranges: Sequence[StatisticsDirtyRange], *, max_ranges: int
) -> tuple[StatisticsDirtyRange, ...]:
    ordered = sorted(ranges, key=lambda item: (item.start, item.end))
    merged: list[StatisticsDirtyRange] = []
    for item in ordered:
        if not merged or item.start > merged[-1].end:
            merged.append(item)
        else:
            previous = merged[-1]
            merged[-1] = StatisticsDirtyRange(previous.start, max(previous.end, item.end))
    if len(merged) > max_ranges:
        return (StatisticsDirtyRange(merged[0].start, merged[-1].end),)
    return tuple(merged)


def _with_ranges(
    checkpoint: Mapping[str, object], ranges: Sequence[StatisticsDirtyRange]
) -> dict[str, object]:
    result = dict(checkpoint)
    if not ranges:
        result.pop(DIRTY_KEY, None)
        return result
    result[DIRTY_KEY] = [
        {"start": _encode_utc(item.start), "end": _encode_utc(item.end)} for item in ranges
    ]
    return result


def _range(start: datetime, end: datetime) -> StatisticsDirtyRange:
    try:
        _require_utc(start)
        _require_utc(end)
    except ValueError as error:
        raise ValueError(_INVALID) from error
    if start >= end:
        raise ValueError(_INVALID)
    return StatisticsDirtyRange(start.astimezone(UTC), end.astimezone(UTC))


def _parse_utc(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError(_INVALID)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(_INVALID) from error
    return parsed


def _encode_utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _require_utc(value: datetime) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise ValueError(_INVALID)


def _validate_limit(value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(_INVALID)
