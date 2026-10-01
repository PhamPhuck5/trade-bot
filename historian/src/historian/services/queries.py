"""Retention-aware application query service shared by REST and MCP."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Generic, Literal, TypeVar, cast
from uuid import UUID

from historian.config import Settings
from historian.domain.errors import (
    CursorExpiredByRetentionError,
    DataInvariantError,
    InvalidCursorError,
    LatestPriceNotFoundError,
    LatestPriceUnavailableError,
    NotFoundError,
    RangeLimitError,
    RawRetentionStateMissingError,
    UnsupportedDurationError,
    UnsupportedIntervalError,
    UnsupportedResolutionError,
    UnsupportedSchemaVersionError,
)
from historian.domain.market import FeedType
from historian.domain.query import (
    CandleQuery,
    CandleRecord,
    CoverageSummary,
    CursorField,
    CursorState,
    FreshnessQuery,
    FreshnessRecord,
    FundingRecord,
    GapsQuery,
    GapStatus,
    InstrumentListQuery,
    InstrumentRecord,
    JsonValue,
    LatestPriceRecord,
    LatestPricesQuery,
    MarketKey,
    OpenInterestQuery,
    OpenInterestRecord,
    PageSpec,
    PublicDataType,
    QueryCoverageState,
    QueryGap,
    QueryMeta,
    QueryPage,
    SeriesQuery,
    StatisticsQuery,
    StatisticsRecord,
    TradeRecord,
)
from historian.ingestion.base import StreamBinding
from historian.repositories.queries import QueryRepository, ResolvedInstrument
from historian.runtime.data_health import safe_code
from historian.runtime.models import StreamPhase
from historian.runtime.readiness import ReadinessRegistry, stream_is_current
from historian.services.coverage import EffectiveRange, apply_retention, summarize_coverage
from historian.services.cursors import CursorCodec, encode_cursor_time, query_fingerprint
from historian.services.serialization import (
    PublicCandleRecord,
    PublicFreshnessRecord,
    PublicFundingRecord,
    PublicGapRecord,
    PublicInstrumentRecord,
    PublicLatestPriceRecord,
    PublicOpenInterestRecord,
    PublicPage,
    PublicStatisticsRecord,
    PublicTradeRecord,
    enforce_response_size,
    serialize_page,
)

T = TypeVar("T")
A = TypeVar("A")


@dataclass(frozen=True, slots=True)
class _FeedProjection:
    configured: bool
    catchup_complete: bool
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _SeriesSpec(Generic[T, A]):  # noqa: UP046 - mirrors public generic style
    operation: str
    membership_timestamp: str
    tuple_schema: tuple[CursorField, ...]
    feed_type: FeedType | None
    public_feed_type: PublicDataType
    retention_reason: Literal["raw_trade_eol", "statistics_eol"] | None
    archive_data_types: tuple[str, ...]
    fingerprint_fields: Mapping[str, JsonValue]
    source_semantics: Mapping[str, JsonValue]
    reader: Callable[[int, datetime, datetime, datetime, A | None, int], Awaitable[Sequence[T]]]
    encode_last: Callable[[T], tuple[str, ...]]
    decode_last: Callable[[tuple[str, ...]], A]


class MarketQueryService:
    def __init__(
        self,
        repository: QueryRepository,
        cursors: CursorCodec,
        readiness: ReadinessRegistry,
        bindings_by_stream: Mapping[str, StreamBinding],
        settings: Settings,
    ) -> None:
        self._repository = repository
        self._cursors = cursors
        self._readiness = readiness
        self._bindings = bindings_by_stream
        self._settings = settings

    async def get_instruments(self, query: InstrumentListQuery) -> QueryPage[InstrumentRecord]:
        self._validate_page(query.page)
        self._validate_symbol_count(len(query.symbols))
        as_of = await self._repository.database_now()
        fingerprint = query_fingerprint(
            "instruments",
            {
                "exchange": query.exchange,
                "market_type": query.market_type.value if query.market_type is not None else None,
                "symbols": list(query.symbols),
                "status": query.status,
                "sort": "exchange_market_type_symbol_asc",
            },
        )
        cursor_state = (
            self._cursors.decode(
                query.page.cursor,
                expected_fingerprint=fingerprint,
                tuple_schema=("str", "str", "str"),
                last_time_bounds=None,
            )
            if query.page.cursor is not None
            else None
        )
        cutoff = cursor_state.snapshot_cutoff if cursor_state is not None else as_of
        after = _decode_instrument_last(cursor_state.last) if cursor_state is not None else None
        rows = tuple(
            await self._repository.list_instruments(
                query,
                cutoff,
                after,
                query.page.limit + 1,
            )
        )
        page_rows = rows[: query.page.limit]
        next_cursor = None
        if len(rows) > query.page.limit and page_rows:
            last = page_rows[-1].record
            next_cursor = self._cursors.encode(
                CursorState(
                    1,
                    fingerprint,
                    cutoff,
                    None,
                    None,
                    (last.exchange, last.market_type.value, last.symbol),
                )
            )
        return QueryPage(
            tuple(row.record for row in page_rows),
            _standalone_meta(
                as_of=as_of,
                cutoff=cutoff,
                instrument=None,
                next_cursor=next_cursor,
                source_semantics={
                    "raw_exchange_metadata_included": False,
                    "sort": "exchange_market_type_symbol_asc",
                },
            ),
        )

    async def get_latest_prices(self, query: LatestPricesQuery) -> QueryPage[LatestPriceRecord]:
        self._validate_symbol_count(len(query.symbols))
        as_of = await self._repository.database_now()
        resolved: list[ResolvedInstrument] = []
        for symbol in query.symbols:
            instrument = await self._repository.resolve_instrument(
                MarketKey(query.exchange, query.market_type, symbol)
            )
            if instrument is None:
                raise NotFoundError() from None
            resolved.append(instrument)

        prices = await self._repository.latest_trade_prices(resolved, as_of)
        data: list[LatestPriceRecord] = []
        source_time_ahead = False
        for instrument in resolved:
            feed = await self._feed_projection(instrument, FeedType.AGG_TRADE, as_of)
            if not feed.configured or "feed_not_current" in feed.reason_codes:
                raise LatestPriceUnavailableError() from None
            price = prices.get(instrument.instrument_id)
            if price is None:
                if await self._repository.raw_trade_retained_from(instrument.instrument_id) is None:
                    raise RawRetentionStateMissingError() from None
                raise LatestPriceNotFoundError() from None
            source_time_ahead = source_time_ahead or price.price_time > as_of
            data.append(price)

        coverage = CoverageSummary(
            QueryCoverageState.PARTIAL if source_time_ahead else QueryCoverageState.COMPLETE,
            ("source_time_ahead",) if source_time_ahead else (),
        )
        return QueryPage(
            tuple(data),
            _standalone_meta(
                as_of=as_of,
                cutoff=as_of,
                instrument=None,
                next_cursor=None,
                source_semantics={
                    "kind": "agg_trade",
                    "membership_timestamp": "event_time",
                    "fallback": False,
                    "synchronized_snapshot": False,
                    "sort": "request_order",
                },
                coverage=coverage,
            ),
        )

    async def check_data_freshness(self, query: FreshnessQuery) -> QueryPage[FreshnessRecord]:
        as_of = await self._repository.database_now()
        resolved = await self._repository.resolve_instrument(query.key)
        if resolved is None:
            raise NotFoundError() from None
        snapshots = {item.stream_key: item for item in await self._readiness.stream_snapshots()}
        records: list[FreshnessRecord] = []
        for stream_key, binding in self._bindings.items():
            if binding.instrument_id != resolved.instrument_id:
                continue
            snapshot = snapshots.get(stream_key)
            if snapshot is None:
                raise DataInvariantError() from None
            progress = snapshot.progress
            watermark = progress.committed_watermark
            lag_seconds = (
                None if watermark is None else max(0, int((as_of - watermark).total_seconds()))
            )
            records.append(
                FreshnessRecord(
                    feed_type=binding.feed_type,
                    required_for_ready=snapshot.requirement.required_for_ready,
                    phase=progress.phase.value,
                    source_watermark=progress.source_watermark,
                    committed_watermark=watermark,
                    lag_seconds=lag_seconds,
                    stale=not stream_is_current(snapshot.requirement, progress, as_of),
                    catchup_complete=progress.catchup_complete,
                    reason_codes=(safe_code(progress.reason_code),)
                    if progress.reason_code is not None
                    else (),
                )
            )
        records.sort(key=lambda record: record.feed_type.value)
        return QueryPage(
            tuple(records),
            _standalone_meta(
                as_of=as_of,
                cutoff=as_of,
                instrument=query.key,
                next_cursor=None,
                source_semantics={
                    "runtime_registry": True,
                    "internal_stream_keys_included": False,
                },
            ),
        )

    async def find_data_gaps(self, query: GapsQuery) -> QueryPage[QueryGap]:
        self._validate_page(query.page)
        as_of = await self._repository.database_now()
        resolved = await self._repository.resolve_instrument(query.key)
        if resolved is None:
            raise NotFoundError() from None
        fingerprint = query_fingerprint(
            "data_gaps",
            {
                "instrument_id": resolved.instrument_id,
                "range": {
                    "start": encode_cursor_time(query.time_range.start),
                    "end": encode_cursor_time(query.time_range.end),
                },
                "feed_types": [feed.value for feed in query.feed_types],
                "statuses": [status.value for status in query.statuses],
                "sort": "gap_start_id_asc",
            },
        )
        cursor_state = (
            self._cursors.decode(
                query.page.cursor,
                expected_fingerprint=fingerprint,
                tuple_schema=("time", "uuid"),
                last_time_bounds=None,
            )
            if query.page.cursor is not None
            else None
        )
        cutoff = cursor_state.snapshot_cutoff if cursor_state is not None else as_of
        after = _decode_gap_last(cursor_state.last) if cursor_state is not None else None
        rows = tuple(
            await self._repository.read_gaps(
                resolved.instrument_id,
                query.time_range.start,
                query.time_range.end,
                cutoff,
                after,
                query.page.limit + 1,
                feed_types=query.feed_types,
                statuses=query.statuses,
            )
        )
        data = rows[: query.page.limit]
        next_cursor = None
        if len(rows) > query.page.limit and data:
            last = data[-1]
            if last.gap_id is None:
                raise DataInvariantError() from None
            next_cursor = self._cursors.encode(
                CursorState(
                    1,
                    fingerprint,
                    cutoff,
                    None,
                    None,
                    (encode_cursor_time(last.start), str(last.gap_id)),
                )
            )
        return QueryPage(
            data,
            _standalone_meta(
                as_of=as_of,
                cutoff=cutoff,
                instrument=query.key,
                next_cursor=next_cursor,
                source_semantics={
                    "durable_gap_rows": True,
                    "synthetic_gaps_in_meta": True,
                    "sort": "gap_start_id_asc",
                },
            ),
        )

    async def get_trades(self, query: SeriesQuery) -> QueryPage[TradeRecord]:
        async def read(
            instrument_id: int,
            start: datetime,
            end: datetime,
            cutoff: datetime,
            after: tuple[datetime, int] | None,
            fetch_limit: int,
        ) -> Sequence[TradeRecord]:
            return await self._repository.read_trades(
                instrument_id, start, end, cutoff, after, fetch_limit
            )

        return await self._run_series(
            query,
            _SeriesSpec(
                operation="trades",
                membership_timestamp="event_time",
                tuple_schema=("time", "int"),
                feed_type=FeedType.AGG_TRADE,
                public_feed_type=FeedType.AGG_TRADE,
                retention_reason="raw_trade_eol",
                archive_data_types=("aggTrades",),
                fingerprint_fields={"sort": "event_time_native_id_asc"},
                source_semantics={
                    "kind": "agg_trade",
                    "membership_timestamp": "event_time",
                    "raw_scope": "hot_retained_only",
                    "archive_history": "external_binance_public_archive",
                    "historian_export": False,
                    "fallback": False,
                    "sort": "event_time_native_id_asc",
                },
                reader=read,
                encode_last=lambda row: (
                    encode_cursor_time(row.event_time),
                    str(row.native_aggregate_id),
                ),
                decode_last=lambda last: (_decode_time(last[0]), int(last[1])),
            ),
        )

    async def get_candles(self, query: CandleQuery) -> QueryPage[CandleRecord]:
        supported = self._settings.query_candle_intervals_seconds
        if query.interval_seconds not in supported:
            raise UnsupportedIntervalError(
                {
                    "interval_seconds": query.interval_seconds,
                    "supported_interval_seconds": _csv_int(supported),
                }
            )
        derived = query.interval_seconds in (300, 900)

        async def read(
            instrument_id: int,
            start: datetime,
            end: datetime,
            cutoff: datetime,
            after: datetime | None,
            fetch_limit: int,
        ) -> Sequence[CandleRecord]:
            if derived:
                return await self._repository.read_derived_candles(
                    instrument_id,
                    start,
                    end,
                    cutoff,
                    after,
                    fetch_limit,
                    interval_seconds=cast(Literal[300, 900], query.interval_seconds),
                    include_open=query.include_open,
                )
            return await self._repository.read_candles(
                instrument_id,
                start,
                end,
                cutoff,
                after,
                fetch_limit,
                interval_seconds=query.interval_seconds,
                include_open=query.include_open,
            )

        return await self._run_series(
            query,
            _SeriesSpec(
                operation="candles",
                membership_timestamp="open_time",
                tuple_schema=("time",),
                feed_type=FeedType.CANDLE,
                public_feed_type=FeedType.CANDLE,
                retention_reason=None,
                archive_data_types=("klines",),
                fingerprint_fields={
                    "interval_seconds": query.interval_seconds,
                    "include_open": query.include_open,
                    "sort": "open_time_asc",
                },
                source_semantics={
                    "kind": "derived_candle" if derived else "exchange_candle",
                    "membership_timestamp": "open_time",
                    "interval_seconds": query.interval_seconds,
                    "open_rows_included": query.include_open,
                    "source": "derived_1m" if derived else "stored_1m",
                    "derived_from_interval_seconds": 60 if derived else None,
                    "fallback": False,
                    "sort": "open_time_asc",
                },
                reader=read,
                encode_last=lambda row: (encode_cursor_time(row.open_time),),
                decode_last=lambda last: _decode_time(last[0]),
            ),
        )

    async def get_funding_history(self, query: SeriesQuery) -> QueryPage[FundingRecord]:
        async def read(
            instrument_id: int,
            start: datetime,
            end: datetime,
            cutoff: datetime,
            after: datetime | None,
            fetch_limit: int,
        ) -> Sequence[FundingRecord]:
            return await self._repository.read_funding(
                instrument_id, start, end, cutoff, after, fetch_limit
            )

        return await self._run_series(
            query,
            _SeriesSpec(
                operation="funding",
                membership_timestamp="funding_time",
                tuple_schema=("time",),
                feed_type=FeedType.FUNDING,
                public_feed_type=FeedType.FUNDING,
                retention_reason=None,
                archive_data_types=(),
                fingerprint_fields={"sort": "funding_time_asc"},
                source_semantics={
                    "kind": "settled_funding",
                    "membership_timestamp": "funding_time",
                    "estimates_included": False,
                    "fallback": False,
                    "sort": "funding_time_asc",
                },
                reader=read,
                encode_last=lambda row: (encode_cursor_time(row.funding_time),),
                decode_last=lambda last: _decode_time(last[0]),
            ),
        )

    async def get_open_interest(self, query: OpenInterestQuery) -> QueryPage[OpenInterestRecord]:
        supported = self._settings.query_open_interest_resolutions_seconds
        if query.resolution_seconds not in supported:
            raise UnsupportedResolutionError(
                {
                    "resolution_seconds": query.resolution_seconds,
                    "supported_resolution_seconds": _csv_int(supported),
                }
            )

        async def read(
            instrument_id: int,
            start: datetime,
            end: datetime,
            cutoff: datetime,
            after: datetime | None,
            fetch_limit: int,
        ) -> Sequence[OpenInterestRecord]:
            return await self._repository.read_open_interest(
                instrument_id,
                start,
                end,
                cutoff,
                after,
                fetch_limit,
                resolution_seconds=query.resolution_seconds,
            )

        return await self._run_series(
            query,
            _SeriesSpec(
                operation="open_interest",
                membership_timestamp="sample_time",
                tuple_schema=("time",),
                feed_type=FeedType.OPEN_INTEREST,
                public_feed_type=FeedType.OPEN_INTEREST,
                retention_reason=None,
                archive_data_types=(),
                fingerprint_fields={
                    "resolution_seconds": query.resolution_seconds,
                    "sort": "sample_time_asc",
                },
                source_semantics={
                    "kind": "observed_open_interest",
                    "membership_timestamp": "sample_time",
                    "resolution_seconds": query.resolution_seconds,
                    "selection": "source_precedence_then_latest_sample",
                    "source_precedence": ["historical_rest", "current_poll"],
                    "interpolated": False,
                    "fallback": False,
                    "sort": "sample_time_asc",
                },
                reader=read,
                encode_last=lambda row: (encode_cursor_time(row.sample_time),),
                decode_last=lambda last: _decode_time(last[0]),
            ),
        )

    async def get_market_statistics(self, query: StatisticsQuery) -> QueryPage[StatisticsRecord]:
        durations = self._settings.query_statistics_durations
        if query.duration_code not in durations:
            raise UnsupportedDurationError(
                {
                    "duration_code": query.duration_code.value,
                    "supported_duration_codes": _csv_str(item.value for item in durations),
                }
            )
        schemas = self._settings.query_statistics_schema_versions
        if query.feature_schema_version not in schemas:
            raise UnsupportedSchemaVersionError(
                {
                    "feature_schema_version": query.feature_schema_version,
                    "supported_schema_versions": _csv_int(schemas),
                }
            )

        async def read(
            instrument_id: int,
            start: datetime,
            end: datetime,
            cutoff: datetime,
            after: datetime | None,
            fetch_limit: int,
        ) -> Sequence[StatisticsRecord]:
            return await self._repository.read_statistics(
                instrument_id,
                start,
                end,
                cutoff,
                after,
                fetch_limit,
                duration_code=query.duration_code,
                feature_schema_version=query.feature_schema_version,
            )

        return await self._run_series(
            query,
            _SeriesSpec(
                operation="market_statistics",
                membership_timestamp="start_time",
                tuple_schema=("time",),
                feed_type=None,
                public_feed_type="market_statistics",
                retention_reason="statistics_eol",
                archive_data_types=("aggTrades", "klines"),
                fingerprint_fields={
                    "duration_code": query.duration_code.value,
                    "feature_schema_version": query.feature_schema_version,
                    "sort": "start_time_asc",
                },
                source_semantics={
                    "kind": "application_statistics",
                    "membership_timestamp": "start_time",
                    "duration_code": query.duration_code.value,
                    "feature_schema_version": query.feature_schema_version,
                    "sparse_policy": "option_c",
                    "fallback": False,
                    "sort": "start_time_asc",
                },
                reader=read,
                encode_last=lambda row: (encode_cursor_time(row.start_time),),
                decode_last=lambda last: _decode_time(last[0]),
            ),
        )

    async def _run_series(self, query: SeriesQuery, spec: _SeriesSpec[T, A]) -> QueryPage[T]:
        self._validate_page(query.page)
        as_of = await self._repository.database_now()
        resolved = await self._repository.resolve_instrument(query.key)
        if resolved is None:
            raise NotFoundError() from None

        fingerprint = query_fingerprint(
            spec.operation,
            {
                "instrument_id": resolved.instrument_id,
                "range": {
                    "start": encode_cursor_time(query.time_range.start),
                    "end": encode_cursor_time(query.time_range.end),
                },
                "membership_timestamp": spec.membership_timestamp,
                **spec.fingerprint_fields,
            },
        )
        cursor_state = (
            self._cursors.decode(
                query.page.cursor,
                expected_fingerprint=fingerprint,
                tuple_schema=spec.tuple_schema,
                last_time_bounds=query.time_range,
            )
            if query.page.cursor is not None
            else None
        )
        cutoff = (
            cursor_state.snapshot_cutoff
            if cursor_state is not None
            else min(query.time_range.end, as_of)
        )
        feed = await self._feed_projection(resolved, spec.feed_type, as_of)
        if not feed.configured:
            effective = EffectiveRange(query.time_range, query.time_range, None, ())
            coverage = summarize_coverage(
                effective_range=effective,
                durable_gaps=(),
                provider_reason_codes=feed.reason_codes,
            )
            return QueryPage(
                (),
                self._meta(
                    as_of=as_of,
                    cutoff=cutoff,
                    query=query,
                    coverage=coverage,
                    gaps=(),
                    gaps_truncated=False,
                    semantics=spec.source_semantics,
                    next_cursor=None,
                    raw_retained_from=None,
                    statistics_retained_from=None,
                ),
            )

        current_retention = await self._retention_boundary(resolved, query, spec)
        if (
            spec.feed_type is FeedType.AGG_TRADE
            and feed.catchup_complete
            and current_retention is None
        ):
            raise RawRetentionStateMissingError() from None

        if cursor_state is None:
            effective = (
                apply_retention(
                    query.time_range,
                    current_retention,
                    feed_type=spec.public_feed_type,
                    reason=spec.retention_reason,
                )
                if spec.retention_reason is not None
                else EffectiveRange(query.time_range, query.time_range, None, ())
            )
            signed_retention = current_retention if spec.retention_reason is not None else None
        else:
            if (
                current_retention is not None
                and cursor_state.effective_start is not None
                and current_retention > cursor_state.effective_start
            ):
                raise CursorExpiredByRetentionError() from None
            signed_retention = cursor_state.retention_boundary
            effective = (
                apply_retention(
                    query.time_range,
                    signed_retention,
                    feed_type=spec.public_feed_type,
                    reason=spec.retention_reason,
                )
                if spec.retention_reason is not None
                else EffectiveRange(query.time_range, query.time_range, None, ())
            )

        after = spec.decode_last(cursor_state.last) if cursor_state is not None else None
        rows = tuple(
            await spec.reader(
                resolved.instrument_id,
                effective.effective.start,
                query.time_range.end,
                cutoff,
                after,
                query.page.limit + 1,
            )
        )
        data = rows[: query.page.limit]
        next_cursor = None
        if len(rows) > query.page.limit and data:
            next_cursor = self._cursors.encode(
                CursorState(
                    1,
                    fingerprint,
                    cutoff,
                    effective.effective.start,
                    signed_retention,
                    spec.encode_last(data[-1]),
                )
            )

        gap_feed_types = () if spec.feed_type is None else (spec.feed_type,)
        durable = tuple(
            await self._repository.read_gaps(
                resolved.instrument_id,
                query.time_range.start,
                query.time_range.end,
                cutoff,
                None,
                self._settings.query_max_gap_metadata + 1,
                feed_types=gap_feed_types,
                statuses=(
                    # Resolved rows remain available through the dedicated endpoint only.
                    # Series metadata carries active gaps.
                    _GAP_DETECTED,
                    _GAP_QUEUED,
                    _GAP_REPAIRING,
                    _GAP_FAILED,
                ),
            )
        )
        merged = _merge_gaps(effective.synthetic_gaps, durable)
        maximum = self._settings.query_max_gap_metadata
        gaps = merged[:maximum]
        provider_reasons = set(feed.reason_codes)
        if (
            spec.archive_data_types
            and query.time_range.start < cutoff
            and await self._repository.archive_coverage_pending(
                resolved.instrument_id,
                query.time_range.start,
                cutoff,
                data_types=spec.archive_data_types,
            )
        ):
            provider_reasons.add("archive_bootstrap_pending")
        coverage = summarize_coverage(
            effective_range=effective,
            durable_gaps=durable,
            provider_reason_codes=tuple(provider_reasons),
        )
        return QueryPage(
            data,
            self._meta(
                as_of=as_of,
                cutoff=cutoff,
                query=query,
                coverage=coverage,
                gaps=gaps,
                gaps_truncated=len(merged) > maximum,
                semantics=spec.source_semantics,
                next_cursor=next_cursor,
                raw_retained_from=signed_retention
                if spec.retention_reason == "raw_trade_eol"
                else None,
                statistics_retained_from=signed_retention
                if spec.retention_reason == "statistics_eol"
                else None,
            ),
        )

    async def _feed_projection(
        self,
        resolved: ResolvedInstrument,
        feed_type: FeedType | None,
        as_of: datetime,
    ) -> _FeedProjection:
        bindings = tuple(
            binding
            for binding in self._bindings.values()
            if binding.instrument_id == resolved.instrument_id
            and (feed_type is None or binding.feed_type is feed_type)
        )
        if not bindings:
            return _FeedProjection(False, False, ("feed_not_configured",))
        snapshots = {item.stream_key: item for item in await self._readiness.stream_snapshots()}
        states = tuple(
            (binding.requirement, snapshots[binding.requirement.stream_key].progress)
            for binding in bindings
            if binding.requirement.stream_key in snapshots
        )
        if len(states) != len(bindings):
            return _FeedProjection(True, False, ("feed_not_current",))
        reasons: set[str] = set()
        for requirement, progress in states:
            if not stream_is_current(requirement, progress, as_of):
                reasons.add("feed_not_current")
            if progress.phase is StreamPhase.CATCHING_UP:
                reasons.add("bootstrap_in_progress")
            if progress.reason_code in {
                "provider_history_unavailable",
                "bootstrap_in_progress",
            }:
                reasons.add(progress.reason_code)
        return _FeedProjection(
            True,
            all(progress.catchup_complete for _, progress in states),
            tuple(sorted(reasons)),
        )

    def _validate_page(self, page: PageSpec) -> None:
        limit = page.limit
        cursor = page.cursor
        maximum = getattr(self._settings, "query_max_limit", 5000)
        if limit > maximum:
            raise RangeLimitError({"limit": limit, "max_limit": maximum}) from None
        cursor_ceiling = getattr(self._settings, "cursor_max_bytes", 2048)
        if cursor is not None and len(cursor.encode("utf-8")) > cursor_ceiling:
            raise InvalidCursorError() from None

    def _validate_symbol_count(self, count: int) -> None:
        maximum = getattr(self._settings, "query_max_symbols", 100)
        if count > maximum:
            raise RangeLimitError({"max_symbols": maximum}) from None

    async def _retention_boundary(
        self,
        resolved: ResolvedInstrument,
        query: SeriesQuery,
        spec: _SeriesSpec[T, A],
    ) -> datetime | None:
        if spec.retention_reason == "raw_trade_eol":
            return await self._repository.raw_trade_retained_from(resolved.instrument_id)
        if spec.retention_reason == "statistics_eol":
            if not isinstance(query, StatisticsQuery):
                raise RawRetentionStateMissingError() from None
            return await self._repository.statistics_retained_from(
                resolved.instrument_id,
                query.duration_code,
                query.feature_schema_version,
            )
        return None

    @staticmethod
    def _meta(
        *,
        as_of: datetime,
        cutoff: datetime,
        query: SeriesQuery,
        coverage: CoverageSummary,
        gaps: tuple[QueryGap, ...],
        gaps_truncated: bool,
        semantics: Mapping[str, JsonValue],
        next_cursor: str | None,
        raw_retained_from: datetime | None,
        statistics_retained_from: datetime | None,
    ) -> QueryMeta:
        return QueryMeta(
            as_of=as_of,
            snapshot_cutoff=cutoff,
            snapshot_consistency="bounded_event_time",
            instrument=query.key,
            next_cursor=next_cursor,
            partial=coverage.state in {QueryCoverageState.PARTIAL, QueryCoverageState.UNAVAILABLE},
            coverage=coverage,
            gaps=gaps,
            gaps_truncated=gaps_truncated,
            source_semantics=semantics,
            raw_retained_from=raw_retained_from,
            statistics_retained_from=statistics_retained_from,
        )


class MarketDataService:
    """Transport-facing serializer and response-boundary facade."""

    def __init__(
        self,
        queries: MarketQueryService,
        *,
        max_response_bytes: int = 8_388_608,
    ) -> None:
        if type(max_response_bytes) is not int or max_response_bytes <= 0:
            raise ValueError("max_response_bytes_must_be_positive")
        self._queries = queries
        self._max_response_bytes = max_response_bytes

    async def get_instruments(
        self, query: InstrumentListQuery
    ) -> PublicPage[PublicInstrumentRecord]:
        page = serialize_page(await self._queries.get_instruments(query), PublicInstrumentRecord)
        enforce_response_size(page, self._max_response_bytes)
        return page

    async def get_latest_prices(
        self, query: LatestPricesQuery
    ) -> PublicPage[PublicLatestPriceRecord]:
        page = serialize_page(await self._queries.get_latest_prices(query), PublicLatestPriceRecord)
        enforce_response_size(page, self._max_response_bytes)
        return page

    async def get_trades(self, query: SeriesQuery) -> PublicPage[PublicTradeRecord]:
        page = serialize_page(await self._queries.get_trades(query), PublicTradeRecord)
        enforce_response_size(page, self._max_response_bytes)
        return page

    async def get_candles(self, query: CandleQuery) -> PublicPage[PublicCandleRecord]:
        page = serialize_page(await self._queries.get_candles(query), PublicCandleRecord)
        enforce_response_size(page, self._max_response_bytes)
        return page

    async def get_funding_history(self, query: SeriesQuery) -> PublicPage[PublicFundingRecord]:
        page = serialize_page(await self._queries.get_funding_history(query), PublicFundingRecord)
        enforce_response_size(page, self._max_response_bytes)
        return page

    async def get_open_interest(
        self, query: OpenInterestQuery
    ) -> PublicPage[PublicOpenInterestRecord]:
        page = serialize_page(
            await self._queries.get_open_interest(query), PublicOpenInterestRecord
        )
        enforce_response_size(page, self._max_response_bytes)
        return page

    async def get_market_statistics(
        self, query: StatisticsQuery
    ) -> PublicPage[PublicStatisticsRecord]:
        page = serialize_page(
            await self._queries.get_market_statistics(query), PublicStatisticsRecord
        )
        enforce_response_size(page, self._max_response_bytes)
        return page

    async def check_data_freshness(
        self, query: FreshnessQuery
    ) -> PublicPage[PublicFreshnessRecord]:
        page = serialize_page(
            await self._queries.check_data_freshness(query), PublicFreshnessRecord
        )
        enforce_response_size(page, self._max_response_bytes)
        return page

    async def find_data_gaps(self, query: GapsQuery) -> PublicPage[PublicGapRecord]:
        page = serialize_page(await self._queries.find_data_gaps(query), PublicGapRecord)
        enforce_response_size(page, self._max_response_bytes)
        return page


_GAP_DETECTED = GapStatus.DETECTED
_GAP_QUEUED = GapStatus.QUEUED
_GAP_REPAIRING = GapStatus.REPAIRING
_GAP_FAILED = GapStatus.FAILED


def _csv_int(values: Iterable[int]) -> str:
    return ",".join(str(value) for value in sorted(values))


def _csv_str(values: Iterable[str]) -> str:
    return ",".join(sorted(values))


def _decode_time(value: str) -> datetime:
    return datetime.fromisoformat(value[:-1] + "+00:00")


def _decode_gap_last(value: tuple[str, ...]) -> tuple[datetime, UUID]:
    return _decode_time(value[0]), UUID(value[1])


def _decode_instrument_last(value: tuple[str, ...]) -> tuple[str, str, str]:
    first, second, third = value
    return first, second, third


def _standalone_meta(
    *,
    as_of: datetime,
    cutoff: datetime,
    instrument: MarketKey | None,
    next_cursor: str | None,
    source_semantics: Mapping[str, JsonValue],
    coverage: CoverageSummary | None = None,
) -> QueryMeta:
    summary = coverage or CoverageSummary(QueryCoverageState.COMPLETE, ())
    return QueryMeta(
        as_of=as_of,
        snapshot_cutoff=cutoff,
        snapshot_consistency="bounded_event_time",
        instrument=instrument,
        next_cursor=next_cursor,
        partial=summary.state in {QueryCoverageState.PARTIAL, QueryCoverageState.UNAVAILABLE},
        coverage=summary,
        gaps=(),
        gaps_truncated=False,
        source_semantics=source_semantics,
        raw_retained_from=None,
        statistics_retained_from=None,
    )


def _merge_gaps(*groups: Sequence[QueryGap]) -> tuple[QueryGap, ...]:
    unique = {
        (
            gap.gap_id,
            gap.feed_type,
            gap.start,
            gap.end,
            gap.first_sequence,
            gap.last_sequence,
            gap.status,
            gap.reason,
        ): gap
        for group in groups
        for gap in group
    }
    return tuple(
        sorted(
            unique.values(),
            key=lambda gap: (
                gap.start,
                gap.end,
                gap.feed_type.value if isinstance(gap.feed_type, FeedType) else gap.feed_type,
                "" if gap.gap_id is None else str(gap.gap_id),
            ),
        )
    )
