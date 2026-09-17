"""Shared adaptive selection of daily and monthly archive periods."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from historian.exchanges.binance.archive.catalog import ArchiveObject
from historian.exchanges.errors import SourceContractError


class PeriodArchiveCatalog(Protocol):
    async def daily(self, day: datetime) -> ArchiveObject | None: ...

    async def monthly(self, month: datetime) -> ArchiveObject | None: ...


@dataclass(frozen=True, slots=True)
class ArchiveSelectionRequest:
    start: datetime
    end: datetime
    now: datetime
    rolling: bool


class AdaptiveArchiveSelector:
    def __init__(
        self,
        *,
        monthly_archive_max_bytes: int = 536_870_912,
    ) -> None:
        self._monthly_archive_max_bytes = monthly_archive_max_bytes

    async def select(
        self,
        catalog: PeriodArchiveCatalog,
        request: ArchiveSelectionRequest,
    ) -> tuple[ArchiveObject, ...]:
        start = _aligned_day(request.start)
        end = _aligned_day(request.end)
        now = _require_utc(request.now)
        if end < start:
            raise SourceContractError("archive_plan_invalid_range")

        closed_end = min(end, now.replace(hour=0, minute=0, second=0, microsecond=0))
        selected: list[ArchiveObject] = []
        cursor = start
        while cursor < closed_end:
            month_end = _next_month(cursor.replace(day=1))
            complete_month = not request.rolling and cursor.day == 1 and month_end <= closed_end
            if complete_month:
                monthly = await catalog.monthly(cursor)
                if (
                    monthly is not None
                    and monthly.content_length is not None
                    and monthly.content_length <= self._monthly_archive_max_bytes
                ):
                    selected.append(monthly)
                    cursor = month_end
                    continue
                daily_end = month_end
            else:
                daily_end = min(month_end, closed_end)

            while cursor < daily_end:
                daily = await catalog.daily(cursor)
                if daily is not None:
                    selected.append(daily)
                cursor += timedelta(days=1)

        selected.sort(key=lambda archive: (archive.period_start, archive.period_kind))
        return tuple(selected)


def _require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise SourceContractError("archive_period_must_be_utc_aligned")
    return value.astimezone(UTC)


def _aligned_day(value: datetime) -> datetime:
    value = _require_utc(value)
    if value != value.replace(hour=0, minute=0, second=0, microsecond=0):
        raise SourceContractError("archive_period_must_be_utc_aligned")
    return value


def _next_month(value: datetime) -> datetime:
    return value.replace(
        year=value.year + (value.month == 12),
        month=1 if value.month == 12 else value.month + 1,
    )
