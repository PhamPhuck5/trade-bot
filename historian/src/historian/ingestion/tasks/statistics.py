"""Recompute market statistics from durable raw rows and dirty checkpoints."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

from historian.domain.market import FeedType, MarketType
from historian.domain.statistics import DurationCode, NamespaceWrite, bucket_for
from historian.repositories.candles import CandleRepository
from historian.repositories.checkpoints import CheckpointRepository
from historian.repositories.funding import FundingRepository
from historian.repositories.instruments import MetadataRepository
from historian.repositories.open_interest import OpenInterestRepository
from historian.repositories.statistics import ConnectionPool, StatisticsRepository
from historian.statistics.candles import (
    NamespaceBuildContext,
    build_candle_namespace,
    expected_candle_count,
)
from historian.statistics.dirty import clear_dirty_through, read_dirty_ranges
from historian.statistics.sparse import (
    FundingSchedule,
    FundingScheduleResolver,
    build_funding_namespace,
    build_open_interest_namespace,
    select_oi_slots,
)

NAMESPACES = frozenset({"trades", "candles", "funding", "open_interest"})
_MINUTE = timedelta(minutes=1)
_SLOT = timedelta(minutes=5)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class MarketStatisticsCoordinator:
    def __init__(
        self,
        pool: ConnectionPool,
        statistics: StatisticsRepository,
        *,
        bootstrap_start: datetime,
        enabled_feeds: dict[MarketType, frozenset[FeedType]],
    ) -> None:
        self._pool = pool
        self._statistics = statistics
        self._bootstrap_start = bootstrap_start
        self._enabled_feeds = enabled_feeds
        self._checkpoints = CheckpointRepository()
        self._candles = CandleRepository(pool)
        self._funding = FundingRepository(pool)
        self._oi = OpenInterestRepository(pool)
        self._schedule = FundingScheduleResolver(self._funding, MetadataRepository(pool))

    async def recompute_dirty_stream(self, stream_key: str, now: datetime) -> int:
        """Replay a committed dirty snapshot; a concurrent append remains dirty."""
        changed = 0
        for _ in range(4):
            async with self._pool.acquire() as connection:
                row = await connection.fetchrow(
                    "SELECT instrument_id,feed_type,checkpoint::text AS checkpoint "
                    "FROM collector_checkpoints WHERE stream_key=$1",
                    stream_key,
                )
            if row is None:
                return changed
            import json

            payload = json.loads(row["checkpoint"])
            dirty = read_dirty_ranges(payload)
            if not dirty:
                return changed
            generation = payload.get("statistics_dirty_generation", 0)
            feed = FeedType(row["feed_type"])
            namespace = {
                FeedType.CANDLE: "candles",
                FeedType.FUNDING: "funding",
                FeedType.OPEN_INTEREST: "open_interest",
            }.get(feed)
            if namespace is None:
                return changed
            committed_end = dirty[-1].end
            for item in dirty:
                start, end = await self._expand_dirty(
                    row["instrument_id"], feed, item.start, item.end, now
                )
                changed += await self.recompute_exact_range(
                    row["instrument_id"],
                    start,
                    end,
                    frozenset({"candles", "funding", "open_interest"}),
                    1,
                )
            async with self._pool.acquire() as connection, connection.transaction():
                current = await self._checkpoints.load_for_update(connection, stream_key)
                if current.token.checkpoint.get("statistics_dirty_generation", 0) != generation:
                    continue
                updated = clear_dirty_through(current.token.checkpoint, committed_end)
                if await self._checkpoints.replace_payload_if_position_unchanged(
                    connection, stream_key, current.token, updated
                ):
                    return changed
        return changed

    async def recompute_exact_range(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        namespaces: frozenset[str],
        feature_schema_version: int,
        *,
        _rebuild_duration: DurationCode | None = None,
    ) -> int:
        if start >= end or not namespaces <= NAMESPACES - {"trades"}:
            raise ValueError("invalid_statistics_recompute_range")
        async with self._pool.acquire() as connection:
            instrument = await connection.fetchrow(
                "SELECT market_type,onboard_time,delivery_time FROM instruments WHERE id=$1",
                instrument_id,
            )
        if instrument is None:
            raise ValueError("statistics_instrument_not_found")
        market = MarketType(instrument["market_type"])
        active_start = max(
            self._bootstrap_start, instrument["onboard_time"] or self._bootstrap_start
        )
        active_end = instrument["delivery_time"]
        changed = 0
        for duration in (
            (_rebuild_duration,) if _rebuild_duration is not None else tuple(DurationCode)
        ):
            bucket = bucket_for(duration, start)
            while bucket.start < end:
                async with self._pool.acquire() as connection:
                    eol = await connection.fetchval(
                        "SELECT eol_through FROM statistics_retention_state "
                        "WHERE instrument_id=$1 AND duration_code=$2 AND feature_schema_version=$3",
                        instrument_id,
                        duration.value,
                        feature_schema_version,
                    )
                if _rebuild_duration is not None or eol is None or bucket.start >= eol:
                    for namespace in ("candles", "funding", "open_interest"):
                        if namespace in namespaces:
                            write = await self._build(
                                namespace,
                                instrument_id,
                                market,
                                bucket,
                                feature_schema_version,
                                active_start,
                                active_end,
                                end,
                            )
                            async with self._pool.acquire() as connection, connection.transaction():
                                await self._statistics.replace_namespace(
                                    connection, write, required_namespaces=NAMESPACES
                                )
                            changed += 1
                bucket = bucket_for(duration, bucket.end)
        return changed

    async def materialize_terminal_unavailable(
        self, instrument_id: int, market_type: MarketType, start: datetime, end: datetime
    ) -> int:
        enabled = self._enabled_feeds.get(market_type, frozenset())
        namespaces = frozenset(
            name
            for feed, name in (
                (FeedType.FUNDING, "funding"),
                (FeedType.OPEN_INTEREST, "open_interest"),
            )
            if market_type is MarketType.SPOT or feed not in enabled
        )
        if not namespaces:
            return 0
        return await self.recompute_exact_range(
            instrument_id,
            start,
            end,
            namespaces,
            1,
        )

    async def _build(
        self,
        namespace: str,
        instrument_id: int,
        market: MarketType,
        bucket: object,
        version: int,
        active_start: datetime,
        active_end: datetime | None,
        source_frontier: datetime,
    ) -> NamespaceWrite:
        from historian.domain.statistics import Bucket

        assert isinstance(bucket, Bucket)
        cutoff = min(bucket.end, source_frontier)
        enabled = self._enabled_feeds.get(market, frozenset())
        applicable = market is MarketType.USD_M_PERPETUAL or namespace == "candles"
        feed = {
            "candles": FeedType.CANDLE,
            "funding": FeedType.FUNDING,
            "open_interest": FeedType.OPEN_INTEREST,
        }[namespace]
        active = applicable and feed in enabled
        async with self._pool.acquire() as connection:
            gap_rows = await connection.fetch(
                "SELECT id,gap_end,reason FROM ingestion_gaps "
                "WHERE instrument_id=$1 AND feed_type=$2 "
                "AND status <> 'resolved' AND gap_start < $4 AND gap_end > $3 ORDER BY id",
                instrument_id,
                feed.value,
                bucket.start,
                bucket.end,
            )
        gap_ids = tuple(str(row["id"]) for row in gap_rows)
        history_unavailable = (
            max(
                (
                    row["gap_end"]
                    for row in gap_rows
                    if row["reason"] == "provider_history_unavailable"
                ),
                default=None,
            )
            if namespace == "open_interest"
            else None
        )
        if namespace == "candles" and active:
            latest = await self._candles.latest_closed_before(instrument_id, bucket.end)
            cutoff = (
                min(cutoff, latest.close_time + timedelta(microseconds=1))
                if latest
                else bucket.start
            )
        context = NamespaceBuildContext(
            instrument_id,
            bucket,
            version,
            cutoff,
            max(active_start, history_unavailable) if history_unavailable else active_start,
            active_end,
            gap_ids,
            history_unavailable is not None,
            applicable,
        )
        if namespace == "candles":
            candle_rows = await self._candles.read_closed_range(
                instrument_id, bucket.start, bucket.end
            )
            if (
                active
                and not gap_ids
                and cutoff >= bucket.end
                and len(candle_rows)
                < expected_candle_count(bucket, active_start, active_end, active_start)
            ):
                context = replace(context, gap_ids=("missing_candle_gap_untracked",))
            if not active:
                context = NamespaceBuildContext(
                    instrument_id,
                    bucket,
                    version,
                    cutoff,
                    active_start,
                    active_start,
                    (),
                    False,
                    False,
                )
            write = build_candle_namespace(context, candle_rows)
            return (
                replace(write, coverage=replace(write.coverage, reason_codes=("feed_disabled",)))
                if not active
                else write
            )
        if namespace == "funding":
            funding_rows = await self._funding.read_range(instrument_id, bucket.start, bucket.end)
            funding_prior = await self._funding.latest_before(instrument_id, bucket.start)
            schedule = (
                await self._schedule.resolve(instrument_id, bucket.start, bucket.end)
                if active
                else FundingSchedule((), False, "feed_disabled")
            )
            return build_funding_namespace(context, funding_rows, funding_prior, schedule)
        slot_start = _EPOCH + ((bucket.start - _EPOCH) // _SLOT) * _SLOT
        slot_end = (
            _EPOCH + ((bucket.end - _EPOCH + _SLOT - timedelta(microseconds=1)) // _SLOT) * _SLOT
        )
        raw = await self._oi.read_range(instrument_id, slot_start, slot_end)
        selected = select_oi_slots(raw, slot_start, slot_end)
        oi_rows = tuple(row for row in selected if bucket.start <= row.sample_time < bucket.end)
        oi_prior = await self._oi.latest_before(instrument_id, bucket.start)
        if not active and applicable:
            context = replace(context, active_end=active_start)
        write = build_open_interest_namespace(
            context,
            oi_rows,
            oi_prior,
            raw_input_count=sum(bucket.start <= row.sample_time < bucket.end for row in raw),
        )
        return (
            replace(write, coverage=replace(write.coverage, reason_codes=("feed_disabled",)))
            if not active and applicable
            else write
        )

    async def _expand_dirty(
        self,
        instrument_id: int,
        feed: FeedType,
        start: datetime,
        end: datetime,
        now: datetime,
    ) -> tuple[datetime, datetime]:
        if feed is FeedType.OPEN_INTEREST:
            start = _EPOCH + ((start - _EPOCH) // _SLOT) * _SLOT
            end = _EPOCH + ((end - _EPOCH + _SLOT - timedelta(microseconds=1)) // _SLOT) * _SLOT
        else:
            start = bucket_for(DurationCode.PT1M, start).start
            end = bucket_for(DurationCode.PT1M, end - timedelta(microseconds=1)).end
        if end >= now:
            return start, end
        if feed is FeedType.FUNDING:
            later_funding = await self._funding.read_range(instrument_id, end, now)
            end = min(now, later_funding[0].funding_time) if later_funding else now
        elif feed is FeedType.OPEN_INTEREST:
            later_oi = await self._oi.read_range(instrument_id, end, now)
            if later_oi:
                end = _EPOCH + ((later_oi[0].sample_time - _EPOCH) // _SLOT + 1) * _SLOT
            else:
                end = max(end, now)
        return start, end
