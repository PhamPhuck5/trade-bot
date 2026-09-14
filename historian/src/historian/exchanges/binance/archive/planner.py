"""Adaptive selection of Binance daily and monthly trade archives."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol

from historian.domain.market import MarketType
from historian.domain.statistics import DurationCode, bucket_for
from historian.exchanges.binance.archive.catalog import ArchiveObject
from historian.exchanges.errors import SourceContractError
from historian.statistics.retention import StatisticsRetentionPolicy


class ArchivePurpose(StrEnum):
    ROLLING_FINALIZATION = "rolling_finalization"
    COLD_BOOTSTRAP = "cold_bootstrap"
    CHECKSUM_REPAIR = "checksum_repair"


@dataclass(frozen=True, slots=True)
class ArchivePlanItem:
    archive: ArchiveObject
    purpose: ArchivePurpose
    desired_durations: tuple[DurationCode, ...]


@dataclass(frozen=True, slots=True)
class ArchivePlanRequest:
    instrument_id: int
    market_type: MarketType
    exchange_symbol: str
    start: datetime
    end: datetime
    now: datetime
    purpose: ArchivePurpose
    feature_schema_version: int
    retention: StatisticsRetentionPolicy


class ArchiveCatalog(Protocol):
    async def daily(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        day: datetime,
    ) -> ArchiveObject | None: ...

    async def monthly(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        month: datetime,
    ) -> ArchiveObject | None: ...


class ArchivePlanner:
    def __init__(
        self,
        catalog: ArchiveCatalog,
        *,
        monthly_archive_max_bytes: int = 536_870_912,
    ) -> None:
        self._catalog = catalog
        self._monthly_archive_max_bytes = monthly_archive_max_bytes

    async def plan(self, request: ArchivePlanRequest) -> tuple[ArchivePlanItem, ...]:
        start = _aligned_day(request.start)
        end = _aligned_day(request.end)
        now = _require_utc(request.now)
        if end < start:
            raise SourceContractError("archive_plan_invalid_range")
        request.retention.validate()

        closed_end = min(end, now.replace(hour=0, minute=0, second=0, microsecond=0))
        items: list[ArchivePlanItem] = []
        cursor = start
        while cursor < closed_end:
            month_end = _next_month(cursor.replace(day=1))
            is_complete_month = (
                request.purpose is ArchivePurpose.COLD_BOOTSTRAP
                and cursor.day == 1
                and month_end <= closed_end
            )
            if is_complete_month:
                monthly = await self._catalog.monthly(
                    instrument_id=request.instrument_id,
                    market_type=request.market_type,
                    exchange_symbol=request.exchange_symbol,
                    month=cursor,
                )
                if (
                    monthly is not None
                    and monthly.content_length is not None
                    and monthly.content_length <= self._monthly_archive_max_bytes
                ):
                    items.append(_item(monthly, request))
                    cursor = month_end
                    continue
                daily_end = month_end
            else:
                daily_end = min(month_end, closed_end)

            while cursor < daily_end:
                daily = await self._catalog.daily(
                    instrument_id=request.instrument_id,
                    market_type=request.market_type,
                    exchange_symbol=request.exchange_symbol,
                    day=cursor,
                )
                if daily is not None:
                    items.append(_item(daily, request))
                cursor += timedelta(days=1)

        items.sort(key=lambda item: (item.archive.period_start, item.archive.period_kind))
        return tuple(items)


def _item(archive: ArchiveObject, request: ArchivePlanRequest) -> ArchivePlanItem:
    return ArchivePlanItem(
        archive=archive,
        purpose=request.purpose,
        desired_durations=_desired_durations(
            archive.period_start,
            archive.period_end,
            request.now,
            request.retention,
        ),
    )


def _desired_durations(
    period_start: datetime,
    period_end: datetime,
    now: datetime,
    policy: StatisticsRetentionPolicy,
) -> tuple[DurationCode, ...]:
    last_instant = period_end - timedelta(microseconds=1)
    desired: list[DurationCode] = []
    for duration in DurationCode:
        retained_days = policy.days[duration]
        if retained_days is None or (
            bucket_for(duration, last_instant).end
            > _require_utc(now) - timedelta(days=retained_days)
        ):
            desired.append(duration)
    return tuple(desired)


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
