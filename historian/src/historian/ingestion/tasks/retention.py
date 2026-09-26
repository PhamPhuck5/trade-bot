"""Hierarchy repair and conservative raw/statistics retention workers."""

from __future__ import annotations

import hashlib
import logging
from datetime import UTC, datetime, timedelta
from typing import Protocol

from historian.domain.market import MarketType
from historian.domain.statistics import (
    DIRECT_PARENTS,
    Bucket,
    DurationCode,
    TradeCoverage,
    TradeNamespaceWrite,
    bucket_for,
    child_buckets,
)
from historian.exchanges.binance.archive.planner import (
    ArchivePlanner,
    ArchivePlanRequest,
    ArchivePurpose,
)
from historian.repositories.archive_imports import ArchiveImportRepository, ArchiveRegistration
from historian.repositories.statistics import ConnectionPool, StatisticsRepository, _require_utc
from historian.repositories.trades import TradeRepository
from historian.statistics.retention import StatisticsRetentionPolicy
from historian.statistics.trades import fold_trade_children

logger = logging.getLogger(__name__)


class DataHealth(Protocol):
    async def degrade(self, code: str, reasons: tuple[str, ...]) -> None: ...


class ArchiveRecomputer(Protocol):
    async def recompute_bucket(
        self,
        instrument_id: int,
        bucket: Bucket,
        feature_schema_version: int,
        now: datetime,
    ) -> bool: ...


class StatisticsReconciler:
    def __init__(
        self,
        pool: ConnectionPool,
        statistics: StatisticsRepository,
        *,
        retention: StatisticsRetentionPolicy | None = None,
        required_namespaces: frozenset[str] = frozenset({"trades"}),
        archive: ArchiveRecomputer | None = None,
    ) -> None:
        self._pool = pool
        self._statistics = statistics
        self._retention = retention or StatisticsRetentionPolicy()
        self._retention.validate()
        self._required_namespaces = required_namespaces
        self._archive = archive

    async def recompute_range(
        self,
        instrument_id: int,
        changed_start: datetime,
        changed_end: datetime,
        feature_schema_version: int,
        *,
        now: datetime | None = None,
        routine: bool = False,
    ) -> int:
        now = now or datetime.now(UTC)
        for instant in (changed_start, changed_end, now):
            _require_utc(instant)
        if changed_start >= changed_end:
            raise ValueError("invalid_statistics_recompute_range")
        if routine:
            changed_start = max(changed_start, now - timedelta(days=7))
            if changed_start >= changed_end:
                return 0
        changed = 0
        for child_duration, parent_durations in DIRECT_PARENTS.items():
            for duration in parent_durations:
                parent = bucket_for(duration, changed_start)
                while parent.start < changed_end:
                    days = self._retention.days[duration]
                    if parent.end <= now and (
                        days is None or parent.end > now - timedelta(days=days)
                    ):
                        missing_eol = False
                        async with (
                            self._pool.acquire() as connection,
                            connection.transaction(
                                isolation="repeatable_read",
                            ),
                        ):
                            children = await self._statistics.load_children(
                                connection,
                                instrument_id=instrument_id,
                                child_duration=child_duration,
                                start=parent.start,
                                end=parent.end,
                                feature_schema_version=feature_schema_version,
                            )
                            expected = tuple(child_buckets(parent))
                            if tuple(item.bucket for item in children) != expected:
                                eol = await connection.fetchval(
                                    "SELECT eol_through FROM statistics_retention_state "
                                    "WHERE instrument_id=$1 AND duration_code=$2 "
                                    "AND feature_schema_version=$3",
                                    instrument_id,
                                    child_duration.value,
                                    feature_schema_version,
                                )
                                missing_eol = eol is not None and parent.start < eol
                            elif all(
                                item.coverage.terminal
                                and item.coverage.complete
                                and item.coverage.state == "verified"
                                and (
                                    item.coverage.source != "binance_archive"
                                    or item.coverage.source_checksum
                                )
                                for item in children
                            ):
                                existing = await self._statistics.load_children(
                                    connection,
                                    instrument_id=instrument_id,
                                    child_duration=duration,
                                    start=parent.start,
                                    end=parent.end,
                                    feature_schema_version=feature_schema_version,
                                )
                                all_archive = all(
                                    item.coverage.source == "binance_archive" for item in children
                                )
                                folded = fold_trade_children(item.features for item in children)
                                if (
                                    existing
                                    and existing[0].features == folded
                                    and (
                                        existing[0].coverage.terminal
                                        and existing[0].coverage.complete
                                        and existing[0].coverage.state == "verified"
                                        and (
                                            not all_archive or existing[0].coverage.source_checksum
                                        )
                                    )
                                ):
                                    parent = bucket_for(duration, parent.end)
                                    continue
                                if not (
                                    existing
                                    and existing[0].coverage.source == "binance_archive"
                                    and existing[0].coverage.terminal
                                    and existing[0].coverage.complete
                                    and existing[0].coverage.source_checksum
                                    and not all_archive
                                ):
                                    checksums = "".join(
                                        item.coverage.source_checksum or "" for item in children
                                    )
                                    first_events = [
                                        item.coverage.first_event_time
                                        for item in children
                                        if item.coverage.first_event_time
                                    ]
                                    last_events = [
                                        item.coverage.last_event_time
                                        for item in children
                                        if item.coverage.last_event_time
                                    ]
                                    write = TradeNamespaceWrite(
                                        instrument_id,
                                        parent,
                                        feature_schema_version,
                                        parent.end,
                                        folded,
                                        TradeCoverage(
                                            "verified",
                                            True,
                                            True,
                                            "binance_archive" if all_archive else "live_recent",
                                            hashlib.sha256(checksums.encode("ascii")).hexdigest()
                                            if all_archive
                                            else None,
                                            tuple(
                                                sorted(
                                                    {
                                                        source
                                                        for item in children
                                                        for source in (
                                                            item.coverage.archive_import_ids
                                                        )
                                                    }
                                                )
                                            ),
                                            min(first_events, default=None),
                                            max(last_events, default=None),
                                            (),
                                        ),
                                    )
                                    await self._statistics.replace_trades_namespace(
                                        connection,
                                        write,
                                        required_namespaces=self._required_namespaces,
                                    )
                                    changed += 1
                        if missing_eol and self._archive is not None:
                            changed += int(
                                await self._archive.recompute_bucket(
                                    instrument_id,
                                    parent,
                                    feature_schema_version,
                                    now,
                                )
                            )
                    parent = bucket_for(duration, parent.end)
        return changed


class RawTradeRetentionWorker:
    def __init__(
        self,
        pool: ConnectionPool,
        trades: TradeRepository,
        *,
        raw_trade_retention_days: int,
        health: DataHealth | None = None,
    ) -> None:
        if type(raw_trade_retention_days) is not int or not 1 <= raw_trade_retention_days <= 7:
            raise ValueError("raw_trade_retention_days_out_of_range")
        self._pool = pool
        self._trades = trades
        self._days = raw_trade_retention_days
        self._health = health
        self.reason_codes: tuple[str, ...] = ()

    async def run_once(self, now: datetime) -> int:
        _require_utc(now)
        self.reason_codes = ()
        candidate = await self._trades.oldest_complete_day_before(now - timedelta(days=self._days))
        if candidate is None:
            return 0
        async with self._pool.acquire() as connection, connection.transaction():
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended('historian:trade-retention',0))"
            )
            blockers = await connection.fetch(
                "SELECT * FROM historian_trade_retention_blockers($1,$2)",
                *candidate,
            )
            if blockers:
                self.reason_codes = tuple(sorted({row["blocker_code"] for row in blockers}))
                for code in self.reason_codes:
                    logger.info(
                        "raw retention blocked",
                        extra={"event": "raw_retention_blocked", "reason_code": code},
                    )
                if self._health is not None:
                    await self._health.degrade("raw_retention_blocked", self.reason_codes)
                return 0
            await connection.execute("CALL historian_drop_trade_range($1,$2)", *candidate)
        return 1


class StatisticsEolWorker:
    def __init__(
        self,
        pool: ConnectionPool,
        statistics: StatisticsRepository,
        *,
        retention: StatisticsRetentionPolicy,
        batch_size: int = 5000,
    ) -> None:
        retention.validate()
        if type(batch_size) is not int or not 1 <= batch_size <= 5000:
            raise ValueError("invalid_statistics_delete_limit")
        self._pool = pool
        self._statistics = statistics
        self._retention = retention
        self._batch_size = batch_size

    async def run_once(self, now: datetime) -> int:
        _require_utc(now)
        if all(days is None for days in self._retention.days.values()):
            return 0
        async with self._pool.acquire() as connection:
            streams = await connection.fetch(
                "SELECT DISTINCT instrument_id,duration_code,feature_schema_version "
                "FROM market_statistics "
                "ORDER BY instrument_id,duration_code,feature_schema_version",
            )
        count = 0
        for stream in streams:
            duration = DurationCode(stream["duration_code"])
            days = self._retention.days[duration]
            if days is None:
                continue
            count += await self._statistics.delete_eol_batch(
                instrument_id=stream["instrument_id"],
                duration=duration,
                feature_schema_version=stream["feature_schema_version"],
                cutoff=now - timedelta(days=days),
                limit=self._batch_size,
            )
        return count


class RetentionExpansionRebuilder:
    def __init__(
        self,
        pool: ConnectionPool,
        statistics: StatisticsRepository,
        *,
        retention: StatisticsRetentionPolicy,
        bootstrap_start: datetime,
        planner: ArchivePlanner | None = None,
        imports: ArchiveImportRepository | None = None,
        health: DataHealth | None = None,
        market_statistics: object | None = None,
    ) -> None:
        retention.validate()
        _require_utc(bootstrap_start)
        self._pool = pool
        self._statistics = statistics
        self._retention = retention
        self._bootstrap_start = bootstrap_start
        self._planner = planner
        self._imports = imports
        self._health = health
        self._market_statistics = market_statistics
        self.reason_codes: tuple[str, ...] = ()

    async def run_once(self, now: datetime) -> int:
        _require_utc(now)
        self.reason_codes = ()
        async with self._pool.acquire() as connection:
            states = await connection.fetch(
                "SELECT s.*,i.market_type,i.exchange_symbol,i.onboard_time "
                "FROM statistics_retention_state s "
                "JOIN instruments i ON i.id=s.instrument_id",
            )
        completed = 0
        for state in states:
            duration = DurationCode(state["duration_code"])
            days = self._retention.days[duration]
            origin = max(self._bootstrap_start, state["onboard_time"] or self._bootstrap_start)
            if days is not None:
                origin = max(origin, now - timedelta(days=days))
            desired = bucket_for(duration, origin).start
            end = state["eol_through"]
            if desired >= end:
                continue
            if self._market_statistics is not None:
                from historian.ingestion.tasks.statistics import MarketStatisticsCoordinator

                if isinstance(self._market_statistics, MarketStatisticsCoordinator):
                    await self._market_statistics.recompute_exact_range(
                        state["instrument_id"],
                        desired,
                        end,
                        frozenset({"candles", "funding", "open_interest"}),
                        state["feature_schema_version"],
                        _rebuild_duration=duration,
                    )
            if await self._statistics.lower_eol_boundary_atomically(
                state["instrument_id"],
                duration,
                state["feature_schema_version"],
                desired,
            ):
                completed += 1
                continue
            if self._planner is not None and self._imports is not None:
                # Planner accepts UTC days; statistics boundaries may lie inside a day.
                plan_start = desired.replace(hour=0, minute=0, second=0, microsecond=0)
                day_end = end.replace(hour=0, minute=0, second=0, microsecond=0)
                plan_end = day_end if end == day_end else day_end + timedelta(days=1)
                request = ArchivePlanRequest(
                    state["instrument_id"],
                    MarketType(state["market_type"]),
                    state["exchange_symbol"],
                    plan_start,
                    plan_end,
                    now,
                    ArchivePurpose.COLD_BOOTSTRAP,
                    state["feature_schema_version"],
                    self._retention,
                )
                for item in await self._planner.plan(request):
                    archive = item.archive
                    await self._imports.register(
                        ArchiveRegistration(
                            archive.instrument_id,
                            "aggTrades",
                            "",
                            archive.period_kind,
                            archive.period_start,
                            archive.period_end,
                            archive.source_url,
                            archive.content_length,
                        )
                    )
            self.reason_codes = ("statistics_rebuild_waiting_namespaces",)
            if self._health is not None:
                await self._health.degrade(
                    "statistics_rebuild_waiting_namespaces", self.reason_codes
                )
        return completed
