from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import cast
from uuid import UUID

import pytest

from historian.config import Settings
from historian.domain.errors import (
    CursorExpiredByRetentionError,
    RawRetentionStateMissingError,
    UnsupportedDurationError,
    UnsupportedIntervalError,
    UnsupportedResolutionError,
    UnsupportedSchemaVersionError,
)
from historian.domain.market import FeedType, MarketType
from historian.domain.query import (
    CandleQuery,
    CandleRecord,
    FundingRecord,
    GapStatus,
    InstrumentRecord,
    MarketKey,
    OpenInterestQuery,
    OpenInterestRecord,
    PageSpec,
    QueryCoverageState,
    QueryGap,
    SeriesQuery,
    StatisticsQuery,
    StatisticsRecord,
    TimeRange,
    TradeRecord,
)
from historian.domain.statistics import DurationCode
from historian.ingestion.base import StreamBinding
from historian.repositories.queries import QueryRepository, ResolvedInstrument
from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.readiness import ReadinessRegistry, StreamStateSnapshot
from historian.services.cursors import CursorCodec, encode_cursor_time, query_fingerprint
from historian.services.queries import MarketQueryService

BASE = datetime(2026, 9, 1, tzinfo=UTC)


def _record() -> InstrumentRecord:
    return InstrumentRecord(
        exchange="binance",
        market_type=MarketType.SPOT,
        symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        base_asset="BTC",
        quote_asset="USDT",
        margin_asset=None,
        contract_type=None,
        contract_size=None,
        status="TRADING",
        price_precision=2,
        quantity_precision=6,
        tick_size=Decimal("0.01"),
        step_size=Decimal("0.000001"),
        min_qty=None,
        max_qty=None,
        min_notional=None,
        funding_interval_minutes=None,
        onboard_time=None,
        delivery_time=None,
        metadata_observed_at=BASE,
    )


def _trade(minute: int, native_id: int) -> TradeRecord:
    instant = BASE + timedelta(minutes=minute)
    return TradeRecord(
        event_time=instant,
        native_aggregate_id=native_id,
        first_native_trade_id=None,
        last_native_trade_id=None,
        price=Decimal("100"),
        quantity=Decimal("1"),
        quote_quantity=Decimal("100"),
        buyer_is_maker=False,
        source="websocket",
        received_time=instant,
    )


def _candle(minute: int, close: str = "100") -> CandleRecord:
    instant = BASE + timedelta(minutes=minute)
    return CandleRecord(
        interval_seconds=60,
        open_time=instant,
        close_time=instant + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("101"),
        low=Decimal("99"),
        close=Decimal(close),
        base_volume=Decimal("1"),
        quote_volume=Decimal("100"),
        trade_count=1,
        taker_buy_base_volume=Decimal("0.5"),
        taker_buy_quote_volume=Decimal("50"),
        is_closed=True,
        source="exchange_archive",
        received_time=instant,
    )


def _gap(minute: int, identifier: int, reason: str) -> QueryGap:
    return QueryGap(
        gap_id=UUID(int=identifier),
        feed_type=FeedType.AGG_TRADE,
        start=BASE + timedelta(minutes=minute),
        end=BASE + timedelta(minutes=minute + 1),
        first_sequence=None,
        last_sequence=None,
        status=GapStatus.DETECTED,
        reason=reason,
    )


class FakeRepository:
    def __init__(self) -> None:
        self.now_values = [BASE + timedelta(hours=2)]
        self.database_now_calls = 0
        self.calls: list[tuple[str, tuple[object, ...], dict[str, object]]] = []
        self.retention_values: list[datetime | None] = [BASE]
        self.statistics_retention_values: list[datetime | None] = [None]
        self.trades = [_trade(1, 1), _trade(2, 2), _trade(3, 3)]
        self.candles: list[CandleRecord] = []
        self.funding: list[FundingRecord] = []
        self.open_interest: list[OpenInterestRecord] = []
        self.statistics: list[StatisticsRecord] = []
        self.gaps: list[QueryGap] = []
        self.series_read_count = 0

    async def database_now(self) -> datetime:
        value = self.now_values[min(self.database_now_calls, len(self.now_values) - 1)]
        self.database_now_calls += 1
        return value

    async def resolve_instrument(self, key: MarketKey) -> ResolvedInstrument | None:
        self.calls.append(("resolve", (key,), {}))
        return ResolvedInstrument(7, _record(), BASE - timedelta(days=1))

    async def raw_trade_retained_from(self, instrument_id: int) -> datetime | None:
        self.calls.append(("raw_retention", (instrument_id,), {}))
        return (
            self.retention_values.pop(0)
            if len(self.retention_values) > 1
            else self.retention_values[0]
        )

    async def statistics_retained_from(
        self, instrument_id: int, duration_code: DurationCode, feature_schema_version: int
    ) -> datetime | None:
        self.calls.append(
            ("statistics_retention", (instrument_id, duration_code, feature_schema_version), {})
        )
        values = self.statistics_retention_values
        return values.pop(0) if len(values) > 1 else values[0]

    async def read_trades(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: tuple[datetime, int] | None,
        fetch_limit: int,
    ) -> list[TradeRecord]:
        self.series_read_count += 1
        self.calls.append(("trades", (instrument_id, start, end, cutoff, after, fetch_limit), {}))
        return [
            row
            for row in self.trades
            if start <= row.event_time < end
            and row.event_time < cutoff
            and (after is None or (row.event_time, row.native_aggregate_id) > after)
        ][:fetch_limit]

    async def read_candles(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        interval_seconds: int,
        include_open: bool,
    ) -> list[CandleRecord]:
        self.series_read_count += 1
        self.calls.append(
            (
                "candles",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {"interval_seconds": interval_seconds, "include_open": include_open},
            )
        )
        return [
            row
            for row in self.candles
            if start <= row.open_time < end
            and row.open_time < cutoff
            and (after is None or row.open_time > after)
            and (include_open or row.is_closed)
        ][:fetch_limit]

    async def read_funding(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
    ) -> list[FundingRecord]:
        self.series_read_count += 1
        self.calls.append(("funding", (instrument_id, start, end, cutoff, after, fetch_limit), {}))
        return self.funding

    async def read_open_interest(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        resolution_seconds: int,
    ) -> list[OpenInterestRecord]:
        self.series_read_count += 1
        self.calls.append(
            (
                "open_interest",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {"resolution_seconds": resolution_seconds},
            )
        )
        return self.open_interest

    async def read_statistics(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        duration_code: DurationCode,
        feature_schema_version: int,
    ) -> list[StatisticsRecord]:
        self.series_read_count += 1
        self.calls.append(
            (
                "statistics",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {
                    "duration_code": duration_code,
                    "feature_schema_version": feature_schema_version,
                },
            )
        )
        return self.statistics

    async def read_gaps(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: tuple[datetime, UUID] | None,
        fetch_limit: int,
        *,
        feed_types: tuple[FeedType, ...],
        statuses: tuple[GapStatus, ...],
    ) -> list[QueryGap]:
        self.calls.append(
            (
                "gaps",
                (instrument_id, start, end, cutoff, after, fetch_limit),
                {"feed_types": feed_types, "statuses": statuses},
            )
        )
        return self.gaps[:fetch_limit]


class FakeReadiness:
    def __init__(self, snapshots: tuple[StreamStateSnapshot, ...]) -> None:
        self._snapshots = snapshots

    async def stream_snapshots(self) -> tuple[StreamStateSnapshot, ...]:
        return self._snapshots


def _binding(
    feed: FeedType,
    *,
    current: bool = True,
    watermark: datetime = BASE + timedelta(hours=2),
) -> tuple[StreamBinding, StreamStateSnapshot]:
    key = f"binance:spot:BTCUSDT:{feed.value}"
    requirement = StreamRequirement(key, "binance", False, 120, 30)
    binding = StreamBinding(requirement, 7, MarketType.SPOT, "BTCUSDT", feed)
    progress = StreamProgress(
        phase=StreamPhase.CURRENT if current else StreamPhase.CATCHING_UP,
        subscribed=True,
        first_valid_persisted=current,
        catchup_complete=current,
        source_watermark=watermark,
        committed_watermark=watermark if current else BASE,
        last_success_at=watermark,
        reason_code=None,
    )
    return binding, StreamStateSnapshot(key, requirement, progress)


def _service(
    repository: FakeRepository,
    *,
    feeds: tuple[FeedType, ...] = tuple(FeedType),
    current: bool = True,
    watermark: datetime = BASE + timedelta(hours=2),
    settings: object | None = None,
) -> MarketQueryService:
    pairs = [_binding(feed, current=current, watermark=watermark) for feed in feeds]
    configuration = settings or SimpleNamespace(
        query_candle_intervals_seconds=frozenset({60}),
        query_open_interest_resolutions_seconds=frozenset({60, 300}),
        query_statistics_durations=frozenset(DurationCode),
        query_statistics_schema_versions=frozenset({1}),
        query_max_gap_metadata=100,
    )
    return MarketQueryService(
        cast(QueryRepository, repository),
        CursorCodec(b"test-key"),
        cast(ReadinessRegistry, FakeReadiness(tuple(snapshot for _, snapshot in pairs))),
        {binding.requirement.stream_key: binding for binding, _ in pairs},
        cast(Settings, configuration),
    )


def _series(*, limit: int = 2, cursor: str | None = None) -> SeriesQuery:
    return SeriesQuery(
        MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
        TimeRange(BASE, BASE + timedelta(hours=3)),
        PageSpec(limit, cursor),
    )


@pytest.mark.asyncio
async def test_trade_pagination_pins_cutoff_and_refreshes_as_of() -> None:
    repository = FakeRepository()
    repository.now_values = [BASE + timedelta(hours=1), BASE + timedelta(hours=1, seconds=5)]
    service = _service(repository)

    first = await service.get_trades(_series())
    second = await service.get_trades(_series(cursor=first.meta.next_cursor))

    assert [(row.event_time, row.native_aggregate_id) for row in first.data + second.data] == [
        (BASE + timedelta(minutes=1), 1),
        (BASE + timedelta(minutes=2), 2),
        (BASE + timedelta(minutes=3), 3),
    ]
    assert repository.database_now_calls == 2
    assert first.meta.snapshot_cutoff == second.meta.snapshot_cutoff == BASE + timedelta(hours=1)
    assert second.meta.as_of == BASE + timedelta(hours=1, seconds=5)
    assert first.meta.snapshot_consistency == "bounded_event_time"


@pytest.mark.asyncio
async def test_partial_retention_cursor_fingerprint_keeps_original_range() -> None:
    repository = FakeRepository()
    repository.retention_values = [BASE + timedelta(minutes=1)]
    codec = CursorCodec(b"test-key")
    service = _service(repository)
    query = _series(limit=1)

    page = await service.get_trades(query)
    expected = query_fingerprint(
        "trades",
        {
            "instrument_id": 7,
            "range": {
                "start": encode_cursor_time(query.time_range.start),
                "end": encode_cursor_time(query.time_range.end),
            },
            "membership_timestamp": "event_time",
            "sort": "event_time_native_id_asc",
        },
    )
    state = codec.decode(
        page.meta.next_cursor or "",
        expected_fingerprint=expected,
        tuple_schema=("time", "int"),
        last_time_bounds=query.time_range,
    )

    assert state.effective_start == BASE + timedelta(minutes=1)
    assert state.retention_boundary == BASE + timedelta(minutes=1)
    assert page.meta.raw_retained_from == BASE + timedelta(minutes=1)
    assert page.meta.gaps[0].start == query.time_range.start


@pytest.mark.asyncio
async def test_retention_advance_expires_cursor_before_series_reader() -> None:
    repository = FakeRepository()
    repository.retention_values = [BASE + timedelta(minutes=1), BASE + timedelta(minutes=2)]
    service = _service(repository)
    first = await service.get_trades(_series(limit=1))
    reads = repository.series_read_count

    with pytest.raises(CursorExpiredByRetentionError, match="cursor_expired_by_retention"):
        await service.get_trades(_series(limit=1, cursor=first.meta.next_cursor))

    assert repository.series_read_count == reads


@pytest.mark.asyncio
async def test_current_trade_stream_requires_authoritative_retention_state() -> None:
    repository = FakeRepository()
    repository.retention_values = [None]

    with pytest.raises(RawRetentionStateMissingError, match="raw_retention_state_missing"):
        await _service(repository).get_trades(_series())

    assert repository.series_read_count == 0


@pytest.mark.asyncio
async def test_unconfigured_feed_returns_unavailable_without_series_read() -> None:
    repository = FakeRepository()
    page = await _service(repository, feeds=(FeedType.CANDLE,)).get_trades(_series())

    assert page.data == ()
    assert page.meta.coverage.state is QueryCoverageState.UNAVAILABLE
    assert page.meta.coverage.reason_codes == ("feed_not_configured",)
    assert page.meta.partial is True
    assert repository.series_read_count == 0


@pytest.mark.asyncio
async def test_optional_feed_catching_up_returns_rows_with_partial_coverage() -> None:
    repository = FakeRepository()
    page = await _service(repository, current=False).get_trades(_series())

    assert page.data
    assert page.meta.coverage.state is QueryCoverageState.PARTIAL
    assert "feed_not_current" in page.meta.coverage.reason_codes
    assert "bootstrap_in_progress" in page.meta.coverage.reason_codes


@pytest.mark.asyncio
async def test_current_optional_feed_with_stale_watermark_is_partial_at_database_as_of() -> None:
    repository = FakeRepository()
    repository.now_values = [BASE + timedelta(hours=2)]
    service = _service(
        repository,
        feeds=(FeedType.AGG_TRADE,),
        watermark=BASE + timedelta(hours=1, minutes=57, seconds=29),
    )

    page = await service.get_trades(_series())

    assert page.data
    assert page.meta.as_of == BASE + timedelta(hours=2)
    assert page.meta.partial is True
    assert page.meta.coverage.state is QueryCoverageState.PARTIAL
    assert page.meta.coverage.reason_codes == ("feed_not_current",)


@pytest.mark.asyncio
async def test_series_gap_metadata_is_sorted_capped_and_marks_partial() -> None:
    repository = FakeRepository()
    repository.gaps = [
        _gap(3, 3, "third_gap"),
        _gap(1, 1, "first_gap"),
        _gap(2, 2, "second_gap"),
    ]
    settings = SimpleNamespace(
        query_candle_intervals_seconds=frozenset({60}),
        query_open_interest_resolutions_seconds=frozenset({60, 300}),
        query_statistics_durations=frozenset(DurationCode),
        query_statistics_schema_versions=frozenset({1}),
        query_max_gap_metadata=2,
    )

    page = await _service(repository, settings=settings).get_trades(_series(limit=5))

    assert [gap.reason for gap in page.meta.gaps] == ["first_gap", "second_gap"]
    assert page.meta.gaps_truncated is True
    assert page.meta.partial is True
    assert page.meta.coverage.reason_codes == ("first_gap", "second_gap", "third_gap")
    gap_call = next(call for call in repository.calls if call[0] == "gaps")
    assert gap_call[1][-1] == 3
    assert gap_call[2]["statuses"] == (
        GapStatus.DETECTED,
        GapStatus.QUEUED,
        GapStatus.REPAIRING,
        GapStatus.FAILED,
    )


@pytest.mark.asyncio
async def test_capability_validation_happens_before_repository_access() -> None:
    repository = FakeRepository()
    service = _service(repository)
    base = _series()

    with pytest.raises(UnsupportedIntervalError) as interval:
        await service.get_candles(CandleQuery(base.key, base.time_range, base.page, 90, False))
    with pytest.raises(UnsupportedResolutionError) as resolution:
        await service.get_open_interest(
            OpenInterestQuery(base.key, base.time_range, base.page, 900)
        )
    limited = SimpleNamespace(
        query_candle_intervals_seconds=frozenset({60}),
        query_open_interest_resolutions_seconds=frozenset({60, 300}),
        query_statistics_durations=frozenset({DurationCode.PT1M}),
        query_statistics_schema_versions=frozenset({1}),
        query_max_gap_metadata=100,
    )
    limited_service = _service(repository, settings=limited)
    with pytest.raises(UnsupportedDurationError) as duration:
        await limited_service.get_market_statistics(
            StatisticsQuery(base.key, base.time_range, base.page, DurationCode.PT1H, 1)
        )
    with pytest.raises(UnsupportedSchemaVersionError) as schema:
        await service.get_market_statistics(
            StatisticsQuery(base.key, base.time_range, base.page, DurationCode.PT1M, 2)
        )

    assert repository.calls == []
    assert interval.value.details == {
        "interval_seconds": 90,
        "supported_interval_seconds": "60",
    }
    assert resolution.value.details["supported_resolution_seconds"] == "60,300"
    assert duration.value.details["supported_duration_codes"] == "PT1M"
    assert schema.value.details["supported_schema_versions"] == "1"


@pytest.mark.asyncio
async def test_exact_series_methods_pass_requested_capabilities_and_semantics() -> None:
    repository = FakeRepository()
    service = _service(repository)
    base = _series(limit=5)

    candle = await service.get_candles(CandleQuery(base.key, base.time_range, base.page, 60, False))
    funding = await service.get_funding_history(base)
    oi = await service.get_open_interest(
        OpenInterestQuery(base.key, base.time_range, base.page, 300)
    )
    statistics = await service.get_market_statistics(
        StatisticsQuery(base.key, base.time_range, base.page, DurationCode.P1W, 1)
    )

    assert candle.meta.source_semantics["interval_seconds"] == 60
    assert candle.meta.source_semantics["open_rows_included"] is False
    assert funding.meta.source_semantics["estimates_included"] is False
    assert oi.meta.source_semantics["resolution_seconds"] == 300
    assert oi.meta.source_semantics["interpolated"] is False
    assert statistics.meta.source_semantics["duration_code"] == "P1W"
    calls = {name: kwargs for name, _, kwargs in repository.calls}
    assert calls["candles"] == {"interval_seconds": 60, "include_open": False}
    assert calls["open_interest"] == {"resolution_seconds": 300}
    assert calls["statistics"] == {
        "duration_code": DurationCode.P1W,
        "feature_schema_version": 1,
    }


@pytest.mark.asyncio
async def test_repair_between_pages_remains_bounded_event_time_not_snapshot() -> None:
    repository = FakeRepository()
    service = _service(repository)
    first = await service.get_trades(_series(limit=1))
    repository.trades.insert(1, _trade(1, 9))
    repository.trades.append(_trade(60, 99))

    second = await service.get_trades(_series(limit=3, cursor=first.meta.next_cursor))

    assert [row.native_aggregate_id for row in second.data] == [9, 2, 3]
    assert second.meta.snapshot_consistency == "bounded_event_time"
    assert all(row.event_time < second.meta.snapshot_cutoff for row in second.data)


@pytest.mark.asyncio
async def test_replaced_candle_between_pages_keeps_bounded_event_time_label() -> None:
    repository = FakeRepository()
    repository.candles = [_candle(1), _candle(2)]
    service = _service(repository)
    base = _series(limit=1)
    query = CandleQuery(base.key, base.time_range, base.page, 60, False)
    first = await service.get_candles(query)
    repository.candles[0] = replace(repository.candles[0], close=Decimal("105"))

    second = await service.get_candles(replace(query, page=PageSpec(1, first.meta.next_cursor)))

    assert first.data[0].close == Decimal("100")
    assert second.data[0].open_time == BASE + timedelta(minutes=2)
    assert second.meta.snapshot_consistency == "bounded_event_time"
