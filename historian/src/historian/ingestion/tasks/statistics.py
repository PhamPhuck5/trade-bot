"""Recompute market statistics from durable raw rows and dirty checkpoints."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Literal, cast

from historian.domain.market import (
    FeedType,
    FundingSettlement,
    InstrumentSnapshot,
    MarketType,
    OpenInterestSample,
)
from historian.domain.statistics import (
    Bucket,
    CandleFeatures,
    CoverageState,
    DurationCode,
    FeatureValue,
    FundingFeatures,
    NamespaceCoverage,
    NamespaceWrite,
    OpenInterestFeatures,
    bucket_for,
    child_buckets,
)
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
    fold_candle_children,
)
from historian.statistics.candles import (
    _field_availability as candle_field_availability,
)
from historian.statistics.dirty import add_dirty_range, clear_processed_snapshot, read_dirty_ranges
from historian.statistics.sparse import (
    FundingAccumulator,
    FundingSchedule,
    FundingScheduleResolver,
    OpenInterestAccumulator,
    _funding_field_availability,
    _open_interest_field_availability,
    build_funding_namespace,
    build_open_interest_namespace,
    select_oi_slots,
)

NAMESPACES = frozenset({"trades", "candles", "funding", "open_interest"})
_MINUTE = timedelta(minutes=1)
_SLOT = timedelta(minutes=5)
_DIRTY_REPLAY_WINDOW = timedelta(days=7)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class MarketStatisticsCoordinator:
    def __init__(
        self,
        pool: ConnectionPool,
        statistics: StatisticsRepository,
        *,
        bootstrap_start: datetime,
        enabled_feeds: dict[tuple[str, MarketType, str], frozenset[FeedType]],
        dirty_replay_duration: DurationCode | None = None,
    ) -> None:
        if dirty_replay_duration is not None and not isinstance(
            dirty_replay_duration, DurationCode
        ):
            raise ValueError("invalid_dirty_replay_duration")
        self._pool = pool
        self._statistics = statistics
        self._bootstrap_start = bootstrap_start
        self._enabled_feeds = enabled_feeds
        self._dirty_replay_duration = dirty_replay_duration
        self._checkpoints = CheckpointRepository()
        self._candles = CandleRepository(pool)
        self._funding = FundingRepository(pool)
        self._oi = OpenInterestRepository(pool)
        self._metadata = MetadataRepository(pool)
        self._schedule = FundingScheduleResolver(self._funding, self._metadata)

    def enabled_for_instrument(
        self, market: MarketType, symbol: str, provider_id: str | None = None
    ) -> frozenset[FeedType]:
        return frozenset().union(
            *(
                feeds
                for (
                    provider,
                    configured_market,
                    configured_symbol,
                ), feeds in self._enabled_feeds.items()
                if configured_market is market
                and configured_symbol == symbol.upper()
                and (provider_id is None or provider == provider_id)
            )
        )

    async def recompute_dirty_stream(self, stream_key: str, now: datetime) -> int:
        """Replay a committed dirty snapshot; a concurrent append remains dirty."""
        async with self._pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT instrument_id,feed_type,checkpoint::text AS checkpoint "
                "FROM collector_checkpoints WHERE stream_key=$1",
                stream_key,
            )
        if row is None:
            return 0
        import json

        payload = json.loads(row["checkpoint"])
        dirty = read_dirty_ranges(payload)
        if not dirty:
            return 0
        generation = payload.get("statistics_dirty_generation", 0)
        feed = FeedType(row["feed_type"])
        if feed not in {FeedType.CANDLE, FeedType.FUNDING, FeedType.OPEN_INTEREST}:
            return 0
        item = dirty[0]
        closed_end = bucket_for(DurationCode.PT1M, now).start
        committed_end = min(item.end, item.start + _DIRTY_REPLAY_WINDOW, closed_end)
        if committed_end <= item.start:
            return 0
        start, end = await self._expand_dirty(
            row["instrument_id"], feed, item.start, committed_end, now
        )
        propagated_end = min(end, closed_end)
        # Sparse carry-forward expansion can span months. Bound the work, not
        # merely the input checkpoint prefix, and persist what remains below.
        end = min(propagated_end, start + _DIRTY_REPLAY_WINDOW)
        committed_end = min(committed_end, end)
        changed = await self.recompute_exact_range(
            row["instrument_id"],
            start,
            end,
            frozenset({"candles", "funding", "open_interest"}),
            1,
            _rebuild_duration=self._dirty_replay_duration,
        )
        for _ in range(4):
            async with self._pool.acquire() as connection, connection.transaction():
                current = await self._checkpoints.load_for_update(connection, stream_key)
                updated = clear_processed_snapshot(
                    current.token.checkpoint, generation, committed_end
                )
                if end < propagated_end:
                    updated = add_dirty_range(updated, end, propagated_end)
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
                "SELECT market_type,exchange_symbol,onboard_time,delivery_time "
                "FROM instruments WHERE id=$1",
                instrument_id,
            )
        if instrument is None:
            raise ValueError("statistics_instrument_not_found")
        market = MarketType(instrument["market_type"])
        active_start = max(
            self._bootstrap_start, instrument["onboard_time"] or self._bootstrap_start
        )
        active_end = instrument["delivery_time"]
        if _rebuild_duration is DurationCode.PT1M:
            return await self._recompute_pt1m_range(
                instrument_id,
                market,
                instrument["exchange_symbol"],
                start,
                end,
                namespaces,
                feature_schema_version,
                active_start,
                active_end,
            )
        changed = 0
        computed: dict[tuple[str, DurationCode, datetime], NamespaceWrite] = {}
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
                            write = None
                            if duration is not DurationCode.PT1M:
                                write = await self._fold_parent(
                                    namespace,
                                    instrument_id,
                                    bucket,
                                    feature_schema_version,
                                    computed,
                                )
                            if write is None:
                                write = await self._build(
                                    namespace,
                                    instrument_id,
                                    market,
                                    bucket,
                                    feature_schema_version,
                                    active_start,
                                    active_end,
                                    instrument["exchange_symbol"],
                                )
                            # Each child is durably committed below. Parent folds
                            # load those children from PostgreSQL; retaining every
                            # historical minute here makes multi-year replay unbounded.
                            async with self._pool.acquire() as connection, connection.transaction():
                                await self._statistics.replace_namespace(
                                    connection, write, required_namespaces=NAMESPACES
                                )
                            changed += 1
                bucket = bucket_for(duration, bucket.end)
        return changed

    async def _recompute_pt1m_range(
        self,
        instrument_id: int,
        market: MarketType,
        symbol: str,
        start: datetime,
        end: datetime,
        namespaces: frozenset[str],
        feature_schema_version: int,
        active_start: datetime,
        active_end: datetime | None,
    ) -> int:
        """Build bounded PT1M ranges from prefetched raw rows and batch their writes."""

        candle_rows = (
            await self._candles.read_closed_range(instrument_id, start, end)
            if "candles" in namespaces
            else ()
        )
        latest_candle = (
            await self._candles.latest_closed_before(instrument_id, start)
            if "candles" in namespaces
            else None
        )
        funding_rows = (
            await self._funding.read_range(instrument_id, start, end)
            if "funding" in namespaces
            else ()
        )
        funding_prior = (
            await self._funding.latest_before(instrument_id, start)
            if "funding" in namespaces
            else None
        )
        slot_start = _EPOCH + ((start - _EPOCH) // _SLOT) * _SLOT
        slot_end = _EPOCH + ((end - _EPOCH + _SLOT - timedelta(microseconds=1)) // _SLOT) * _SLOT
        oi_raw = (
            await self._oi.read_range(instrument_id, slot_start, slot_end)
            if "open_interest" in namespaces
            else ()
        )
        oi_selected = select_oi_slots(oi_raw, slot_start, slot_end) if oi_raw else ()
        oi_prior = (
            await self._latest_selected_oi_before(instrument_id, start)
            if "open_interest" in namespaces
            else None
        )

        async with self._pool.acquire() as connection:
            gap_rows = await connection.fetch(
                "SELECT id,feed_type,gap_start,gap_end,reason FROM ingestion_gaps "
                "WHERE instrument_id=$1 AND status <> 'resolved' "
                "AND gap_start < $3 AND gap_end > $2 ORDER BY id",
                instrument_id,
                start,
                end,
            )
            frontier_rows = await connection.fetch(
                "SELECT feed_type,max((checkpoint->>'source_query_frontier_v1')::timestamptz) "
                "AS frontier FROM collector_checkpoints WHERE instrument_id=$1 "
                "AND checkpoint ? 'source_query_frontier_v1' GROUP BY feed_type",
                instrument_id,
            )
        frontiers = {row["feed_type"]: row["frontier"] for row in frontier_rows}
        candles_by_minute = {candle.open_time: candle for candle in candle_rows}
        funding_by_minute: dict[datetime, list[FundingSettlement]] = {}
        for settlement in funding_rows:
            minute = bucket_for(DurationCode.PT1M, settlement.funding_time).start
            funding_by_minute.setdefault(minute, []).append(settlement)
        oi_by_minute: dict[datetime, list[OpenInterestSample]] = {}
        for sample in oi_selected:
            minute = bucket_for(DurationCode.PT1M, sample.sample_time).start
            oi_by_minute.setdefault(minute, []).append(sample)
        oi_raw_counts: dict[datetime, int] = {}
        for raw_sample in oi_raw:
            minute = bucket_for(DurationCode.PT1M, raw_sample.sample_time).start
            oi_raw_counts[minute] = oi_raw_counts.get(minute, 0) + 1

        enabled = self.enabled_for_instrument(market, symbol)
        metadata_cache: dict[datetime, InstrumentSnapshot | None] = {}
        writes: list[NamespaceWrite] = []
        changed = 0
        bucket = bucket_for(DurationCode.PT1M, start)
        while bucket.start < end:
            overlaps = {
                feed: tuple(
                    row
                    for row in gap_rows
                    if row["feed_type"] == feed.value
                    and row["gap_start"] < bucket.end
                    and row["gap_end"] > bucket.start
                )
                for feed in (FeedType.CANDLE, FeedType.FUNDING, FeedType.OPEN_INTEREST)
            }
            if "candles" in namespaces:
                candle = candles_by_minute.get(bucket.start)
                if candle is not None:
                    latest_candle = candle
                candle_cutoff = (
                    bucket.start
                    if latest_candle is None
                    else min(bucket.end, latest_candle.close_time + timedelta(microseconds=1))
                )
                candle_gaps = tuple(str(row["id"]) for row in overlaps[FeedType.CANDLE])
                if (
                    FeedType.CANDLE in enabled
                    and candle is None
                    and not candle_gaps
                    and candle_cutoff >= bucket.end
                    and expected_candle_count(bucket, active_start, active_end, active_start) > 0
                ):
                    candle_gaps = ("missing_candle_gap_untracked",)
                candle_context = NamespaceBuildContext(
                    instrument_id,
                    bucket,
                    feature_schema_version,
                    candle_cutoff,
                    active_start,
                    active_end,
                    candle_gaps,
                    False,
                    True,
                )
                if FeedType.CANDLE not in enabled:
                    candle_context = NamespaceBuildContext(
                        instrument_id,
                        bucket,
                        feature_schema_version,
                        min(bucket.end, active_start),
                        active_start,
                        active_start,
                        (),
                        False,
                        False,
                    )
                candle_write = build_candle_namespace(
                    candle_context, () if candle is None else (candle,)
                )
                if FeedType.CANDLE not in enabled:
                    candle_write = replace(
                        candle_write,
                        coverage=replace(candle_write.coverage, reason_codes=("feed_disabled",)),
                    )
                writes.append(candle_write)

            current_funding = tuple(funding_by_minute.get(bucket.start, ()))
            if "funding" in namespaces:
                funding_active = (
                    market is MarketType.USD_M_PERPETUAL and FeedType.FUNDING in enabled
                )
                funding_cutoff = min(bucket.end, active_start)
                if funding_active:
                    frontier = frontiers.get(FeedType.FUNDING.value)
                    funding_latest = current_funding[-1] if current_funding else funding_prior
                    if frontier is None:
                        frontier = (
                            funding_latest.funding_time
                            if funding_latest is not None
                            else bucket.start
                        )
                    funding_cutoff = min(bucket.end, frontier)
                funding_context = NamespaceBuildContext(
                    instrument_id,
                    bucket,
                    feature_schema_version,
                    funding_cutoff,
                    active_start,
                    active_end,
                    tuple(str(row["id"]) for row in overlaps[FeedType.FUNDING]),
                    False,
                    market is MarketType.USD_M_PERPETUAL,
                )
                schedule = FundingSchedule((), False, "feed_disabled")
                if funding_active:
                    anchor = funding_prior or (current_funding[0] if current_funding else None)
                    schedule = await self._pt1m_funding_schedule(
                        instrument_id,
                        bucket.start,
                        bucket.end,
                        anchor,
                        metadata_cache,
                    )
                writes.append(
                    build_funding_namespace(
                        funding_context,
                        current_funding,
                        funding_prior,
                        schedule,
                    )
                )
            if current_funding:
                funding_prior = current_funding[-1]

            current_oi = tuple(oi_by_minute.get(bucket.start, ()))
            if "open_interest" in namespaces:
                oi_gap_rows = overlaps[FeedType.OPEN_INTEREST]
                history_unavailable = max(
                    (
                        row["gap_end"]
                        for row in oi_gap_rows
                        if row["reason"] == "provider_history_unavailable"
                    ),
                    default=None,
                )
                oi_active = (
                    market is MarketType.USD_M_PERPETUAL and FeedType.OPEN_INTEREST in enabled
                )
                oi_cutoff = min(bucket.end, active_start)
                if oi_active:
                    frontier = frontiers.get(FeedType.OPEN_INTEREST.value)
                    oi_latest = current_oi[-1] if current_oi else oi_prior
                    if frontier is None:
                        frontier = oi_latest.sample_time if oi_latest is not None else bucket.start
                    containing_slot_end = _EPOCH + ((bucket.start - _EPOCH) // _SLOT + 1) * _SLOT
                    oi_cutoff = min(containing_slot_end, frontier)
                oi_context = NamespaceBuildContext(
                    instrument_id,
                    bucket,
                    feature_schema_version,
                    oi_cutoff,
                    max(active_start, history_unavailable)
                    if history_unavailable is not None
                    else active_start,
                    active_end,
                    tuple(str(row["id"]) for row in oi_gap_rows),
                    history_unavailable is not None,
                    market is MarketType.USD_M_PERPETUAL,
                )
                if not oi_active and market is MarketType.USD_M_PERPETUAL:
                    oi_context = replace(oi_context, active_end=oi_context.active_start)
                oi_write = build_open_interest_namespace(
                    oi_context,
                    current_oi,
                    oi_prior,
                    raw_input_count=oi_raw_counts.get(bucket.start, 0),
                )
                if not oi_active and market is MarketType.USD_M_PERPETUAL:
                    oi_write = replace(
                        oi_write,
                        coverage=replace(oi_write.coverage, reason_codes=("feed_disabled",)),
                    )
                writes.append(oi_write)
            if current_oi:
                oi_prior = current_oi[-1]

            if len(writes) >= 1_500:
                changed += await self._commit_namespace_batch(writes)
                writes = []
            bucket = bucket_for(DurationCode.PT1M, bucket.end)
        changed += await self._commit_namespace_batch(writes)
        return changed

    async def _commit_namespace_batch(self, writes: list[NamespaceWrite]) -> int:
        if not writes:
            return 0
        async with self._pool.acquire() as connection, connection.transaction():
            await self._statistics.replace_namespaces(
                connection,
                writes,
                required_namespaces=NAMESPACES,
            )
        return len(writes)

    async def _pt1m_funding_schedule(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        anchor: FundingSettlement | None,
        metadata_cache: dict[datetime, InstrumentSnapshot | None],
    ) -> FundingSchedule:
        if anchor is None:
            return FundingSchedule((), False, "schedule_unknown")
        anchor_time = anchor.funding_time
        if anchor_time not in metadata_cache:
            metadata_cache[anchor_time] = await self._metadata.as_known_at(
                instrument_id, anchor_time
            )
        snapshot = metadata_cache[anchor_time]
        interval = None if snapshot is None else snapshot.funding_interval_minutes
        if isinstance(interval, bool) or not isinstance(interval, int) or interval <= 0:
            return FundingSchedule((), False, "schedule_unknown")
        return await self._schedule.resolve(instrument_id, start, end)

    async def _latest_selected_oi_before(
        self, instrument_id: int, before: datetime
    ) -> OpenInterestSample | None:
        latest = await self._oi.latest_before(instrument_id, before)
        while latest is not None:
            prior_slot = _EPOCH + ((latest.sample_time - _EPOCH) // _SLOT) * _SLOT
            raw = await self._oi.read_range(instrument_id, prior_slot, prior_slot + _SLOT)
            selected = select_oi_slots(raw, prior_slot, prior_slot + _SLOT)
            if selected and selected[0].sample_time < before:
                return selected[0]
            latest = await self._oi.latest_before(instrument_id, prior_slot)
        return None

    async def _fold_parent(
        self,
        namespace: Literal["candles", "funding", "open_interest"],
        instrument_id: int,
        bucket: Bucket,
        version: int,
        computed: dict[tuple[str, DurationCode, datetime], NamespaceWrite],
    ) -> NamespaceWrite | None:
        child_duration = {
            DurationCode.PT1H: DurationCode.PT1M,
            DurationCode.P1D: DurationCode.PT1H,
            DurationCode.P1W: DurationCode.P1D,
            DurationCode.P1M: DurationCode.P1D,
            DurationCode.P1Y: DurationCode.P1D,
        }[bucket.duration]
        async with self._pool.acquire() as connection:
            persisted = await self._statistics.load_namespace_children(
                connection,
                namespace=namespace,
                instrument_id=instrument_id,
                child_duration=child_duration,
                start=bucket.start,
                end=bucket.end,
                feature_schema_version=version,
            )
        children_by_start = {item.bucket.start: item for item in persisted}
        children_by_start.update(
            {
                start: item
                for (name, duration, start), item in computed.items()
                if name == namespace
                and duration is child_duration
                and bucket.start <= start < bucket.end
            }
        )
        expected = tuple(child_buckets(bucket))
        if any(child.start not in children_by_start for child in expected):
            return None
        children = tuple(children_by_start[child.start] for child in expected)
        features: FeatureValue
        if namespace == "candles":
            features = fold_candle_children(
                cast(CandleFeatures, item.features) for item in children
            )
        elif namespace == "funding":
            funding_accumulator = FundingAccumulator()
            for item in children:
                funding_accumulator.merge(cast(FundingFeatures, item.features))
            features = funding_accumulator.finish(bucket.end)
        else:
            oi_accumulator = OpenInterestAccumulator()
            for item in children:
                oi_accumulator.merge(cast(OpenInterestFeatures, item.features))
            features = oi_accumulator.finish(bucket.end)
        coverage = tuple(item.coverage for item in children)
        terminal = all(item.terminal for item in coverage)
        expected_counts = tuple(item.expected_count for item in coverage)
        if namespace == "open_interest" and child_duration is DurationCode.PT1M:
            expected_count = sum(
                all(
                    child.coverage.state is not CoverageState.UNAVAILABLE
                    for child in children[i : i + 5]
                )
                and max(child.source_cutoff for child in children[i : i + 5])
                >= children[i + 4].bucket.end
                for i in range(0, len(children), 5)
            )
        elif all(value is not None for value in expected_counts):
            expected_count = sum(cast(tuple[int, ...], expected_counts))
        else:
            expected_count = None
        state = (
            CoverageState.COMPLETE
            if all(item.state is CoverageState.COMPLETE for item in coverage)
            else CoverageState.PROVISIONAL
            if not terminal
            else CoverageState.UNAVAILABLE
            if all(item.state is CoverageState.UNAVAILABLE for item in coverage)
            else CoverageState.SPARSE
        )
        if namespace == "open_interest" and state is not CoverageState.UNAVAILABLE:
            state = (
                CoverageState.PARTIAL
                if any(item.state is CoverageState.PARTIAL for item in coverage)
                else CoverageState.PROVISIONAL
                if not terminal
                else CoverageState.COMPLETE
                if expected_count == sum(item.observed_count for item in coverage)
                else CoverageState.SPARSE
            )
        field_availability = (
            candle_field_availability(cast(CandleFeatures, features))
            if namespace == "candles"
            else _funding_field_availability(cast(FundingFeatures, features))
            if namespace == "funding"
            else _open_interest_field_availability(cast(OpenInterestFeatures, features))
        )
        reason_codes = tuple(sorted({reason for item in coverage for reason in item.reason_codes}))
        if namespace == "open_interest":
            if state is CoverageState.COMPLETE:
                reason_codes = ()
            elif state is CoverageState.SPARSE:
                reason_codes = ("missing_open_interest_slots",)
            elif state is CoverageState.PROVISIONAL:
                reason_codes = ("source_range_open",)
            elif state is CoverageState.PARTIAL:
                reason_codes = ("missing_open_interest_slots", "repairable_gap")
        return NamespaceWrite(
            instrument_id,
            namespace,
            bucket,
            version,
            max(item.source_cutoff for item in children),
            features,
            NamespaceCoverage(
                state,
                terminal,
                expected_count,
                sum(item.observed_count for item in coverage),
                sum(item.raw_input_count for item in coverage),
                tuple(sorted({gap for item in coverage for gap in item.gap_ids})),
                tuple(sorted({source for item in coverage for source in item.sources})),
                tuple(
                    sorted(
                        {
                            resolution
                            for item in coverage
                            for resolution in item.native_resolutions_seconds
                        }
                    )
                ),
                field_availability,
                reason_codes,
            ),
        )

    async def materialize_terminal_unavailable(
        self, instrument_id: int, market_type: MarketType, start: datetime, end: datetime
    ) -> int:
        async with self._pool.acquire() as connection:
            symbol = await connection.fetchval(
                "SELECT exchange_symbol FROM instruments WHERE id=$1", instrument_id
            )
        enabled = self.enabled_for_instrument(market_type, symbol)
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
        symbol: str,
    ) -> NamespaceWrite:
        from historian.domain.statistics import Bucket

        assert isinstance(bucket, Bucket)
        cutoff = bucket.end
        enabled = self.enabled_for_instrument(market, symbol)
        applicable = market is MarketType.USD_M_PERPETUAL or namespace == "candles"
        feed = {
            "candles": FeedType.CANDLE,
            "funding": FeedType.FUNDING,
            "open_interest": FeedType.OPEN_INTEREST,
        }[namespace]
        active = applicable and feed in enabled
        if not active:
            cutoff = min(bucket.end, active_start)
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
                min(bucket.end, latest.close_time + timedelta(microseconds=1))
                if latest
                else bucket.start
            )
        elif active:
            async with self._pool.acquire() as connection:
                frontier = await connection.fetchval(
                    "SELECT max((checkpoint->>'source_query_frontier_v1')::timestamptz) "
                    "FROM collector_checkpoints WHERE instrument_id=$1 AND feed_type=$2 "
                    "AND checkpoint ? 'source_query_frontier_v1'",
                    instrument_id,
                    feed.value,
                )
            if frontier is None:
                if namespace == "funding":
                    prior_funding = await self._funding.latest_before(instrument_id, bucket.end)
                    frontier = prior_funding.funding_time if prior_funding else bucket.start
                else:
                    prior_oi = await self._oi.latest_before(instrument_id, bucket.end)
                    frontier = prior_oi.sample_time if prior_oi else bucket.start
            cutoff_end = bucket.end
            if namespace == "open_interest" and bucket.duration is DurationCode.PT1M:
                cutoff_end = _EPOCH + ((bucket.start - _EPOCH) // _SLOT + 1) * _SLOT
            cutoff = min(cutoff_end, frontier)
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
        latest_prior = await self._oi.latest_before(instrument_id, bucket.start)
        oi_prior = None
        while latest_prior is not None:
            prior_slot = _EPOCH + ((latest_prior.sample_time - _EPOCH) // _SLOT) * _SLOT
            prior_raw = (
                raw
                if prior_slot == slot_start
                else await self._oi.read_range(instrument_id, prior_slot, prior_slot + _SLOT)
            )
            prior_selected = select_oi_slots(
                prior_raw,
                prior_slot,
                prior_slot + _SLOT,
            )
            if prior_selected and prior_selected[0].sample_time < bucket.start:
                oi_prior = prior_selected[0]
                break
            latest_prior = await self._oi.latest_before(instrument_id, prior_slot)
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
