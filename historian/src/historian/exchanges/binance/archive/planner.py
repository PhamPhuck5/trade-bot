"""Adaptive selection of Binance daily and monthly trade archives."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol

from historian.domain.market import MarketType
from historian.domain.statistics import DurationCode, bucket_for
from historian.exchanges.binance.archive.catalog import ArchiveObject, ArchivePeriodKind
from historian.exchanges.binance.archive.selection import (
    AdaptiveArchiveSelector,
    ArchiveSelectionRequest,
)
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
    data_type: str = "aggTrades"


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
        minute_only: bool = False,
    ) -> None:
        self._catalog = catalog
        self._selector = AdaptiveArchiveSelector(
            monthly_archive_max_bytes=monthly_archive_max_bytes
        )
        self._planning_state = planning_state
        self._minute_only = minute_only

    async def plan(self, request: ArchivePlanRequest) -> tuple[ArchivePlanItem, ...]:
        start = _aligned_day(request.start)
        end = _aligned_day(request.end)
        _require_utc(request.now)
        if end < start:
            raise SourceContractError("archive_plan_invalid_range")
        request.retention.validate()
        items: list[ArchivePlanItem] = []
        archives = await self._selector.select(
            _BoundTradeArchiveCatalog(self._catalog, request),
            ArchiveSelectionRequest(
                start=request.start,
                end=request.end,
                now=request.now,
                rolling=request.purpose is not ArchivePurpose.COLD_BOOTSTRAP,
            ),
        )
        for archive in archives:
            item = await self._item(archive, request)
            if item is not None:
                items.append(item)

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
        if archive.data_type == "klines" or self._minute_only:
            desired = tuple(duration for duration in desired if duration is DurationCode.PT1M)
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


class _BoundTradeArchiveCatalog:
    def __init__(self, catalog: ArchiveCatalog, request: ArchivePlanRequest) -> None:
        self._catalog = catalog
        self._request = request

    async def daily(self, day: datetime) -> ArchiveObject | None:
        return await self._catalog.daily(
            instrument_id=self._request.instrument_id,
            market_type=self._request.market_type,
            exchange_symbol=self._request.exchange_symbol,
            day=day,
        )

    async def monthly(self, month: datetime) -> ArchiveObject | None:
        return await self._catalog.monthly(
            instrument_id=self._request.instrument_id,
            market_type=self._request.market_type,
            exchange_symbol=self._request.exchange_symbol,
            month=month,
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
