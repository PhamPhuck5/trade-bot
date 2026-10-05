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
    assert len(view.records_as_of(BTC, DataKind.AGG_TRADE, event + timedelta(seconds=10))) == 1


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

    assert (
        view.gaps_overlapping(
            BTC,
            start,
            start + timedelta(minutes=1),
            as_of=start + timedelta(minutes=1),
        )
        == ()
    )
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

    assert view.records_as_of(BTC, DataKind.MARKET_STATISTICS, start + timedelta(minutes=1)) == ()
    assert (
        len(view.records_as_of(BTC, DataKind.MARKET_STATISTICS, start + timedelta(minutes=2))) == 1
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


def test_record_window_preserves_late_availability_and_ingest_order() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    for offset, delay in ((4, 0), (2, 120), (1, 0), (3, 0)):
        at = start + timedelta(minutes=offset)
        view.ingest(
            MarketDataBatch(
                input_source=InputSource.HISTORIAN_SERVICE,
                data_type=DataKind.AGG_TRADE,
                instrument=BTC,
                records=(
                    AggTradeRecord(
                        event_time=at,
                        received_time=at + timedelta(seconds=delay),
                        native_aggregate_id=offset,
                        price=Decimal("100"),
                        quantity=Decimal("1"),
                        quote_quantity=Decimal("100"),
                        buyer_is_maker=True,
                        native_source="websocket",
                    ),
                ),
                coverage=CoverageState.COMPLETE,
            )
        )
    rows = view.records_as_of(
        BTC, DataKind.AGG_TRADE, start + timedelta(minutes=3), start=start + timedelta(minutes=2)
    )
    assert [row.record.event_time for row in rows] == [start + timedelta(minutes=3)]
    rows = view.records_as_of(
        BTC, DataKind.AGG_TRADE, start + timedelta(minutes=4), start=start + timedelta(minutes=2)
    )
    assert [row.record.event_time for row in rows] == [
        start + timedelta(minutes=2),
        start + timedelta(minutes=3),
        start + timedelta(minutes=4),
    ]


def test_minute_builder_reads_only_lookback_availability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from predict_engine.features import point_in_time
    from predict_engine.features.minute_bars import MinuteBarBuilder

    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_EXPORT,
            data_type=DataKind.MARKET_STATISTICS,
            instrument=BTC,
            records=tuple(
                MarketStatisticsRecord(
                    start_time=start + timedelta(minutes=offset),
                    end_time=start + timedelta(minutes=offset + 1),
                    source_cutoff=start + timedelta(minutes=offset + 1),
                    computed_at=start + timedelta(days=31),
                    duration_code="PT1M",
                    feature_schema_version=1,
                    is_final=True,
                    features={
                        "trades": {
                            "open": "100",
                            "high": "101",
                            "low": "99",
                            "close": "100",
                            "vwap": "100",
                            "base_volume": "1",
                            "quote_volume": "100",
                        }
                    },
                    native_coverage={
                        "trades": {"state": "verified", "complete": True, "terminal": True}
                    },
                )
                for offset in range(1000)
            ),
            coverage=CoverageState.COMPLETE,
        )
    )
    calls = 0
    original = point_in_time.available_at

    def counted(stored: point_in_time.StoredRecord) -> datetime:
        nonlocal calls
        calls += 1
        return original(stored)

    monkeypatch.setattr(point_in_time, "available_at", counted)
    bars = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1000), 2)
    assert [bar.start for bar in bars] == [
        start + timedelta(minutes=998),
        start + timedelta(minutes=999),
    ]
    assert calls <= 3  # Historical rows outside the two-minute window are not scanned.
