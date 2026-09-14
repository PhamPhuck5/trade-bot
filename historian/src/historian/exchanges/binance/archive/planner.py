"""Adaptive selection of Binance daily and monthly trade archives."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol

from historian.domain.market import MarketType
from historian.domain.statistics import DurationCode, bucket_for
from historian.exchanges.binance.archive.catalog import ArchiveObject, ArchivePeriodKind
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


@dataclass(frozen=True, slots=True)
class ArchivePlanningSnapshot:
    """Ledger and checksum facts needed to decide whether an archive needs work."""

    current_checksum: str
    completed_checksum: str | None
    completed_durations: frozenset[DurationCode] = frozenset()
    daily_coverage_durations: frozenset[DurationCode] = frozenset()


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


class ArchivePlanningState(Protocol):
    """Adapter implemented where checksum retrieval and persisted outputs are available."""

    async def inspect(
        self,
        archive: ArchiveObject,
        *,
        feature_schema_version: int,
    ) -> ArchivePlanningSnapshot: ...


class ArchivePlanner:
    def __init__(
        self,
        catalog: ArchiveCatalog,
        *,
        monthly_archive_max_bytes: int = 536_870_912,
        planning_state: ArchivePlanningState | None = None,
    ) -> None:
        self._catalog = catalog
        self._monthly_archive_max_bytes = monthly_archive_max_bytes
        self._planning_state = planning_state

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
                    item = await self._item(monthly, request)
                    if item is not None:
                        items.append(item)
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
                    item = await self._item(daily, request)
                    if item is not None:
                        items.append(item)
                cursor += timedelta(days=1)

        items.sort(key=lambda item: (item.archive.period_start, item.archive.period_kind))
        return tuple(items)

    async def _item(
        self,
        archive: ArchiveObject,
        request: ArchivePlanRequest,
    ) -> ArchivePlanItem | None:
        desired = _desired_durations(
            archive.period_start,
            archive.period_end,
            request.now,
            request.retention,
        )
        purpose = request.purpose
        if self._planning_state is not None:
            snapshot = await self._planning_state.inspect(
                archive,
                feature_schema_version=request.feature_schema_version,
            )
            if (
                snapshot.completed_checksum is not None
                and snapshot.completed_checksum != snapshot.current_checksum
            ):
                purpose = ArchivePurpose.CHECKSUM_REPAIR
            else:
                completed: frozenset[DurationCode] = frozenset()
                if snapshot.completed_checksum == snapshot.current_checksum:
                    completed = snapshot.completed_durations
                if archive.period_kind is ArchivePeriodKind.MONTHLY:
                    completed |= snapshot.daily_coverage_durations
                desired = tuple(duration for duration in desired if duration not in completed)
                if not desired:
                    return None
        return ArchivePlanItem(archive=archive, purpose=purpose, desired_durations=desired)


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
