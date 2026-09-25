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
from predict_engine.data.errors import SourceContractError
from predict_engine.features.point_in_time import PointInTimeView

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def test_old_event_received_after_as_of_is_not_visible() -> None:
    event = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    trade = AggTradeRecord(
        event_time=event,
        native_aggregate_id=1,
        first_native_trade_id=1,
        last_native_trade_id=1,
        price=Decimal("100"),
        quantity=Decimal("1"),
        quote_quantity=Decimal("100"),
        buyer_is_maker=True,
        native_source="websocket",
        received_time=event + timedelta(seconds=10),
    )
    view = PointInTimeView()
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.AGG_TRADE,
            instrument=BTC,
            records=(trade,),
            coverage=CoverageState.COMPLETE,
        )
    )

    assert view.records_as_of(BTC, DataKind.AGG_TRADE, event + timedelta(seconds=5)) == ()
    assert len(
        view.records_as_of(BTC, DataKind.AGG_TRADE, event + timedelta(seconds=10))
    ) == 1


def test_open_candle_is_never_visible_and_gap_is_queryable() -> None:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    candle = CandleRecord(
        interval_seconds=60,
        open_time=start,
        close_time=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("101"),
        low=Decimal("99"),
        close=Decimal("100"),
        base_volume=Decimal("1"),
        quote_volume=Decimal("100"),
        trade_count=1,
        taker_buy_base_volume=Decimal("0.4"),
        taker_buy_quote_volume=Decimal("40"),
        is_closed=False,
        native_source="exchange_ws",
        received_time=start + timedelta(minutes=1),
    )
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="ws_gap")
    view = PointInTimeView()
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.CANDLE,
            instrument=BTC,
            records=(candle,),
            coverage=CoverageState.PARTIAL,
            gaps=(gap,),
        )
    )

    assert view.records_as_of(BTC, DataKind.CANDLE, start + timedelta(minutes=2)) == ()
    assert view.gaps_overlapping(BTC, start, start + timedelta(minutes=2)) == (gap,)


def test_gap_is_not_visible_before_batch_source_cutoff() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="late_audit")
    view = PointInTimeView()
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.CANDLE,
            instrument=BTC,
            records=(),
            coverage=CoverageState.MISSING,
            gaps=(gap,),
            source_cutoff=start + timedelta(minutes=2),
        )
    )

    assert view.gaps_overlapping(
        BTC,
        start,
        start + timedelta(minutes=1),
        as_of=start + timedelta(minutes=1),
    ) == ()
    assert view.gaps_overlapping(
        BTC,
        start,
        start + timedelta(minutes=1),
        as_of=start + timedelta(minutes=2),
    ) == (gap,)


def test_statistics_waits_for_source_cutoff() -> None:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    row = MarketStatisticsRecord(
        duration_code="PT1M",
        start_time=start,
        end_time=start + timedelta(minutes=1),
        feature_schema_version=1,
        source_cutoff=start + timedelta(minutes=2),
        computed_at=start + timedelta(minutes=3),
        is_final=True,
        features={"trades": {"close": "100"}},
        native_coverage={"trades": {"complete": True}},
    )
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.MARKET_STATISTICS,
        instrument=BTC,
        records=(row,),
        coverage=CoverageState.VERIFIED,
    )
    view = PointInTimeView()
    view.ingest(batch)

    assert view.records_as_of(
        BTC, DataKind.MARKET_STATISTICS, start + timedelta(minutes=1)
    ) == ()
    assert (
        len(
            view.records_as_of(
                BTC, DataKind.MARKET_STATISTICS, start + timedelta(minutes=2)
            )
        )
        == 1
    )


def test_duplicate_identity_is_rejected() -> None:
    event = datetime(2026, 1, 1, tzinfo=UTC)
    trade = AggTradeRecord(
        event_time=event,
        native_aggregate_id=1,
        first_native_trade_id=1,
        last_native_trade_id=1,
        price=Decimal("100"),
        quantity=Decimal("1"),
        quote_quantity=Decimal("100"),
        buyer_is_maker=True,
        native_source="websocket",
        received_time=event,
    )
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=(trade,),
        coverage=CoverageState.COMPLETE,
    )
    view = PointInTimeView()
    view.ingest(batch)

    with pytest.raises(SourceContractError) as caught:
        view.ingest(batch)
    assert caught.value.code == "duplicate_feature_input"
