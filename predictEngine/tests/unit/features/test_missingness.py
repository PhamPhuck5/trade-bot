from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan

from predict_engine.data import (
    AggTradeRecord,
    CoverageState,
    DataKind,
    FundingRecord,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.features.contracts import FeatureQualityTier, GapProfile
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.features.missingness import MissingnessScenario, apply_missingness
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import PointInTimeView

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def trade(event_time: datetime, trade_id: int) -> AggTradeRecord:
    return AggTradeRecord(
        event_time=event_time,
        native_aggregate_id=trade_id,
        first_native_trade_id=trade_id,
        last_native_trade_id=trade_id,
        price=Decimal(100 + trade_id),
        quantity=Decimal("1"),
        quote_quantity=Decimal(100 + trade_id),
        buyer_is_maker=True,
        native_source="websocket",
        received_time=event_time,
    )


def test_scenario_removes_only_selected_records_and_adds_gap() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=tuple(trade(start + timedelta(minutes=i), i) for i in range(3)),
        coverage=CoverageState.COMPLETE,
    )
    scenario = MissingnessScenario(
        scenario_id="one_minute_gap",
        expected_gap_profile=GapProfile.PARTIAL_CORE_WINDOW,
        start=start + timedelta(minutes=1),
        end=start + timedelta(minutes=2),
        data_types=frozenset({DataKind.AGG_TRADE}),
    )

    output = apply_missingness((batch,), scenario)[0]

    assert [row.native_aggregate_id for row in output.records] == [0, 2]
    assert output.coverage is CoverageState.COMPLETE
    assert output.gaps[-1].reason == "simulated:one_minute_gap"


def test_scenario_can_drop_optional_family_without_removing_price_anchor() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    price_batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=(trade(start + timedelta(seconds=1), 1),),
        coverage=CoverageState.COMPLETE,
    )
    funding = FundingRecord(
        funding_time=start,
        funding_rate=Decimal("0.0001"),
        mark_price=None,
        index_price=None,
        funding_interval_minutes=480,
        native_source="funding_rate_rest",
        received_time=start,
    )
    funding_batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.FUNDING,
        instrument=BTC,
        records=(funding,),
        coverage=CoverageState.SPARSE,
    )
    scenario = MissingnessScenario(
        scenario_id="funding_outage",
        expected_gap_profile=GapProfile.MISSING_FUNDING,
        start=start,
        end=start + timedelta(minutes=1),
        data_types=frozenset({DataKind.FUNDING}),
    )
    view = PointInTimeView()
    for batch in apply_missingness((price_batch, funding_batch), scenario):
        view.ingest(batch)

    row = FeaturePipeline().build(view, BTC, start + timedelta(minutes=1))

    assert row.quality_tier is not FeatureQualityTier.UNAVAILABLE
    assert isnan(row.values["funding_rate"])
    assert row.missing["funding_rate"] is True


def test_scenario_does_not_reduce_coverage_before_its_interval() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=tuple(trade(start + timedelta(minutes=i, seconds=1), i) for i in range(61)),
        coverage=CoverageState.COMPLETE,
    )
    scenario = MissingnessScenario(
        scenario_id="last_minute_gap",
        expected_gap_profile=GapProfile.PARTIAL_CORE_WINDOW,
        start=start + timedelta(minutes=60),
        end=start + timedelta(minutes=61),
        data_types=frozenset({DataKind.AGG_TRADE}),
    )
    original_view = PointInTimeView()
    original_view.ingest(batch)
    simulated_view = PointInTimeView()
    simulated_view.ingest(apply_missingness((batch,), scenario)[0])
    as_of = start + timedelta(minutes=31)

    original = FeaturePipeline().build(original_view, BTC, as_of)
    simulated = FeaturePipeline().build(simulated_view, BTC, as_of)

    assert simulated.values["return_1m"] == original.values["return_1m"]
    assert simulated.feature_coverage["return_1m"] == 1.0


def test_simulated_gap_is_visible_before_original_batch_cutoff() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    minute = start + timedelta(minutes=59)
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=(
            trade(minute + timedelta(seconds=1), 1),
            trade(minute + timedelta(seconds=2), 2),
        ),
        coverage=CoverageState.COMPLETE,
        source_cutoff=start + timedelta(minutes=70),
    )
    scenario = MissingnessScenario(
        scenario_id="partial_minute_burst",
        expected_gap_profile=GapProfile.PARTIAL_CORE_WINDOW,
        start=minute + timedelta(seconds=1, milliseconds=500),
        end=minute + timedelta(seconds=2, milliseconds=500),
        data_types=frozenset({DataKind.AGG_TRADE}),
    )
    view = PointInTimeView()
    view.ingest(apply_missingness((batch,), scenario)[0])

    bar = MinuteBarBuilder().build(
        view,
        BTC,
        start + timedelta(minutes=61),
        3,
    )[0]

    assert bar.aggregate_event_count == 1
    assert bar.coverage_ratio == 0.5
