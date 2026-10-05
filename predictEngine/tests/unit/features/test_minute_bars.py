from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from predict_engine.data import (
    AggTradeRecord,
    CandleRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketStatisticsRecord,
    MarketType,
)
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.features.missingness import MissingnessScenario, apply_missingness
from predict_engine.features.point_in_time import PointInTimeView

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def ingest(
    view: PointInTimeView,
    kind: DataKind,
    records,
    *,
    coverage: CoverageState = CoverageState.COMPLETE,
    gaps: tuple[DataGap, ...] = (),
    source_cutoff: datetime | None = None,
    input_source: InputSource = InputSource.HISTORIAN_SERVICE,
) -> None:
    view.ingest(
        MarketDataBatch(
            input_source=input_source,
            data_type=kind,
            instrument=BTC,
            records=tuple(records),
            coverage=coverage,
            gaps=gaps,
            source_cutoff=source_cutoff,
        )
    )


def trade(start: datetime, trade_id: int, price: str, quantity: str, maker: bool):
    event_time = start + timedelta(seconds=trade_id)
    price_value = Decimal(price)
    quantity_value = Decimal(quantity)
    return AggTradeRecord(
        event_time=event_time,
        native_aggregate_id=trade_id,
        first_native_trade_id=trade_id,
        last_native_trade_id=trade_id,
        price=price_value,
        quantity=quantity_value,
        quote_quantity=price_value * quantity_value,
        buyer_is_maker=maker,
        native_source="websocket",
        received_time=event_time,
    )


def candle(start: datetime, close: str, *, is_closed: bool = True) -> CandleRecord:
    return CandleRecord(
        interval_seconds=60,
        open_time=start,
        close_time=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("102"),
        low=Decimal("98"),
        close=Decimal(close),
        base_volume=Decimal("3"),
        quote_volume=Decimal("300"),
        trade_count=2,
        taker_buy_base_volume=Decimal("2"),
        taker_buy_quote_volume=Decimal("200"),
        is_closed=is_closed,
        native_source="exchange_rest",
        received_time=start + timedelta(minutes=1),
    )


def statistics(
    start: datetime,
    close: str,
    *,
    final: bool = True,
    cutoff_minutes: int = 1,
) -> MarketStatisticsRecord:
    return MarketStatisticsRecord(
        duration_code="PT1M",
        start_time=start,
        end_time=start + timedelta(minutes=1),
        feature_schema_version=1,
        source_cutoff=start + timedelta(minutes=cutoff_minutes),
        computed_at=start + timedelta(minutes=max(cutoff_minutes, 1)),
        is_final=final,
        features={
            "trades": {
                "open": "100",
                "high": "102",
                "low": "98",
                "close": close,
                "vwap": "100.5",
                "base_volume": "3",
                "quote_volume": "301.5",
                "taker_buy_base_volume": "2",
                "taker_sell_base_volume": "1",
                "aggregate_event_count": 2,
                "underlying_trade_count": 3,
                "first_sequence": 10,
                "last_sequence": 11,
                "min_quantity": "1",
                "max_quantity": "2",
                "mean_quantity": "1.5",
                "min_notional": "100",
                "max_notional": "201.5",
                "mean_notional": "150.75",
            }
        },
        native_coverage={
            "trades": {
                "state": "verified",
                "terminal": True,
                "complete": True,
                "source": "binance_archive",
                "known_gap_ids": [],
            }
        },
    )


def test_aggregates_trades_into_one_minute_bar() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(
        view,
        DataKind.AGG_TRADE,
        (trade(start, 1, "100", "1", True), trade(start, 2, "102", "2", False)),
    )

    bars = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)

    assert len(bars) == 1
    assert (bars[0].open, bars[0].high, bars[0].low, bars[0].close) == (
        Decimal("100"),
        Decimal("102"),
        Decimal("100"),
        Decimal("102"),
    )
    assert bars[0].base_volume == Decimal("3")
    assert bars[0].quote_volume == Decimal("304")
    assert bars[0].vwap == Decimal("304") / Decimal("3")
    assert bars[0].aggregate_event_count == 2
    assert bars[0].underlying_trade_count == 2
    assert bars[0].mean_quantity == Decimal("1.5")
    assert bars[0].mean_notional == Decimal("152")
    assert bars[0].coverage_ratio == 1.0


def test_statistics_bar_reuse_preserves_future_gap_availability() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(
        view,
        DataKind.MARKET_STATISTICS,
        (statistics(start, "101"),),
        input_source=InputSource.HISTORIAN_EXPORT,
        coverage=CoverageState.PARTIAL,
        gaps=(
            DataGap(
                start=start,
                end=start + timedelta(minutes=1),
                known_at=start + timedelta(minutes=3),
                reason="native_gap",
            ),
        ),
    )
    builder = MinuteBarBuilder()

    first = builder.build(view, BTC, start + timedelta(minutes=1), 1)
    repeated = builder.build(view, BTC, start + timedelta(minutes=1), 1)
    assert first == repeated
    assert first[0] is repeated[0]
    assert first[0].coverage_ratio == 1.0
    known = builder.build(view, BTC, start + timedelta(minutes=3), 3)
    assert known[0].coverage_ratio == 0.5
    assert builder.build(view, BTC, start + timedelta(minutes=1), 1) == first


def test_statistics_bar_reuse_has_a_fixed_memory_bound() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    records = tuple(statistics(start + timedelta(minutes=i), "101") for i in range(1100))
    ingest(view, DataKind.MARKET_STATISTICS, records)
    builder = MinuteBarBuilder()
    first = builder.build(view, BTC, start + timedelta(minutes=1), 1)
    for i in range(1, 1100):
        builder.build(view, BTC, start + timedelta(minutes=i + 1), 1)
    assert len(builder._statistics_bars) <= 1024
    assert builder.build(view, BTC, start + timedelta(minutes=1), 1) == first


@pytest.mark.parametrize(
    "feed_type,expected",
    [
        (DataKind.OPEN_INTEREST, 1.0),
        (DataKind.FUNDING, 1.0),
        (DataKind.CANDLE, 1.0),
        (DataKind.AGG_TRADE, 0.5),
        (None, 0.5),
    ],
)
def test_statistics_price_bar_uses_only_its_native_gap_scope(feed_type, expected) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(
        view,
        DataKind.MARKET_STATISTICS,
        (statistics(start, "101"),),
        input_source=InputSource.HISTORIAN_EXPORT,
        gaps=(
            DataGap(
                start=start,
                end=start + timedelta(minutes=1),
                reason="native_gap",
                feed_type=feed_type,
            ),
        ),
    )
    result = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)
    assert result[0].coverage_ratio == expected


def test_aggregates_complementary_trades_across_input_sources() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(
        view,
        DataKind.AGG_TRADE,
        (trade(start, 1, "100", "1", True),),
        input_source=InputSource.ARCHIVE_FILE,
    )
    ingest(
        view,
        DataKind.AGG_TRADE,
        (trade(start, 2, "102", "2", False),),
        input_source=InputSource.HISTORIAN_SERVICE,
    )

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.aggregate_event_count == 2
    assert bar.base_volume == Decimal("3")
    assert bar.close == Decimal("102")


def test_final_pt1m_statistics_beats_candle_for_same_minute() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (candle(start, "99"),))
    ingest(view, DataKind.MARKET_STATISTICS, (statistics(start, "101"),))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.close == Decimal("101")
    assert bar.source == "market_statistics"
    assert bar.aggregate_event_count == 2
    assert bar.underlying_trade_count == 3
    assert bar.first_sequence == 10


def test_future_statistics_and_open_candle_are_excluded() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (candle(start, "99", is_closed=False),))
    ingest(
        view,
        DataKind.MARKET_STATISTICS,
        (statistics(start, "101", final=False, cutoff_minutes=2),),
    )

    bars = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)

    assert bars == ()


def test_known_gap_reduces_coverage_without_deleting_observation() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="known_gap")
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (candle(start, "100"),), gaps=(gap,))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.close == Decimal("100")
    assert bar.coverage_ratio <= 0.5


def test_gap_only_degrades_candidate_from_the_same_data_kind() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="candle_gap")
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (candle(start, "99"),), gaps=(gap,))
    ingest(view, DataKind.MARKET_STATISTICS, (statistics(start, "101"),))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.source == "market_statistics"
    assert bar.coverage_ratio == 1.0


def test_gap_only_degrades_candidate_from_the_same_input_source() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="ws_gap")
    view = PointInTimeView()
    ingest(
        view,
        DataKind.CANDLE,
        (candle(start, "101"),),
        input_source=InputSource.ARCHIVE_FILE,
    )
    ingest(
        view,
        DataKind.CANDLE,
        (),
        coverage=CoverageState.MISSING,
        gaps=(gap,),
        input_source=InputSource.HISTORIAN_SERVICE,
    )

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.coverage_ratio == 1.0


def test_precise_gap_does_not_degrade_observed_minutes_outside_it() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    gap = DataGap(
        start=start + timedelta(minutes=1),
        end=start + timedelta(minutes=2),
        reason="missing_middle_minute",
    )
    view = PointInTimeView()
    ingest(
        view,
        DataKind.CANDLE,
        (candle(start, "100"), candle(start + timedelta(minutes=2), "102")),
        coverage=CoverageState.PARTIAL,
        gaps=(gap,),
    )

    bars = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=3), 3)

    assert [bar.coverage_ratio for bar in bars] == [1.0, 1.0]


def test_future_gap_does_not_promote_partial_coverage_before_it_is_known() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    gap = DataGap(
        start=start + timedelta(minutes=1),
        end=start + timedelta(minutes=2),
        reason="late_gap_audit",
    )
    view = PointInTimeView()
    ingest(
        view,
        DataKind.CANDLE,
        (candle(start, "100"),),
        coverage=CoverageState.PARTIAL,
        gaps=(gap,),
        source_cutoff=start + timedelta(minutes=3),
    )

    before_cutoff = MinuteBarBuilder().build(
        view,
        BTC,
        start + timedelta(minutes=1),
        1,
    )[0]
    after_cutoff = MinuteBarBuilder().build(
        view,
        BTC,
        start + timedelta(minutes=3),
        3,
    )[0]

    assert before_cutoff.coverage_ratio == 0.5
    assert after_cutoff.coverage_ratio == 1.0


def test_simulated_gap_does_not_promote_preexisting_partial_coverage() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=(
            trade(start, 1, "100", "1", True),
            trade(start + timedelta(minutes=1), 2, "102", "1", False),
        ),
        coverage=CoverageState.PARTIAL,
    )
    scenario = MissingnessScenario(
        scenario_id="second_minute_missing",
        expected_gap_profile="partial_core_window",
        start=start + timedelta(minutes=1),
        end=start + timedelta(minutes=2),
        data_types=frozenset({DataKind.AGG_TRADE}),
    )
    view = PointInTimeView()
    for degraded in apply_missingness((batch,), scenario):
        view.ingest(degraded)

    first = MinuteBarBuilder().build(
        view,
        BTC,
        start + timedelta(minutes=2),
        2,
    )[0]

    assert first.coverage_ratio == 0.5


def test_ongoing_simulated_gap_degrades_already_closed_minute() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=(
            trade(start, 1, "100", "1", True),
            trade(start, 2, "102", "1", False),
        ),
        coverage=CoverageState.COMPLETE,
    )
    scenario = MissingnessScenario(
        scenario_id="ongoing_trade_gap",
        expected_gap_profile="partial_core_window",
        start=start + timedelta(seconds=1, microseconds=500_000),
        end=start + timedelta(minutes=2),
        data_types=frozenset({DataKind.AGG_TRADE}),
    )
    view = PointInTimeView()
    for degraded in apply_missingness((batch,), scenario):
        view.ingest(degraded)

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.aggregate_event_count == 1
    assert bar.coverage_ratio == 0.5


def test_partial_trade_minute_is_not_exposed_as_closed_bar() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(view, DataKind.AGG_TRADE, (trade(start, 1, "100", "1", True),))

    bars = MinuteBarBuilder().build(view, BTC, start + timedelta(seconds=30), 1)

    assert bars == ()


def test_statistics_keeps_unknown_underlying_count_as_none() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    original = statistics(start, "101")
    row = original.model_copy(
        update={
            "features": {
                **original.features,
                "trades": {
                    **original.features["trades"],
                    "underlying_trade_count": None,
                },
            }
        }
    )
    view = PointInTimeView()
    ingest(view, DataKind.MARKET_STATISTICS, (row,))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.aggregate_event_count == 2
    assert bar.underlying_trade_count is None


def test_provisional_statistics_is_not_used_as_final_bar() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    row = statistics(start, "101").model_copy(
        update={
            "native_coverage": {
                "trades": {
                    "state": "provisional",
                    "terminal": False,
                    "complete": False,
                    "source": "live_recent",
                    "known_gap_ids": [],
                }
            }
        }
    )
    view = PointInTimeView()
    ingest(view, DataKind.MARKET_STATISTICS, (row,))

    assert MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1) == ()


def test_empty_final_statistics_uses_candle_fallback_without_fabricating_price() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    original = statistics(start, "101")
    empty = original.model_copy(
        update={
            "features": {
                "trades": {
                    **original.features["trades"],
                    "open": None,
                    "high": None,
                    "low": None,
                    "close": None,
                    "vwap": None,
                    "base_volume": "0",
                    "quote_volume": "0",
                    "taker_buy_base_volume": "0",
                    "taker_sell_base_volume": "0",
                    "aggregate_event_count": 0,
                    "underlying_trade_count": 0,
                }
            }
        }
    )
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (candle(start, "99"),))
    ingest(view, DataKind.MARKET_STATISTICS, (empty,))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.source == "candle"
    assert bar.close == Decimal("99")


def test_empty_final_statistics_without_price_source_returns_no_bar() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    original = statistics(start, "101")
    empty = original.model_copy(
        update={
            "features": {
                "trades": {
                    **original.features["trades"],
                    "open": None,
                    "high": None,
                    "low": None,
                    "close": None,
                }
            }
        }
    )
    view = PointInTimeView()
    ingest(view, DataKind.MARKET_STATISTICS, (empty,))

    assert MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1) == ()


def test_native_candle_close_is_normalized_to_canonical_minute_end() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    native = candle(start, "101").model_copy(
        update={"close_time": start + timedelta(seconds=59, milliseconds=999)}
    )
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (native,))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.start == start
    assert bar.end == start + timedelta(minutes=1)
