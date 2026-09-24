from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from predict_engine.data.contracts import (
    AggTradeRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.base import ensure_strict_order


def trade(event_time: datetime, aggregate_id: int = 1) -> AggTradeRecord:
    return AggTradeRecord(
        event_time=event_time,
        native_aggregate_id=aggregate_id,
        first_native_trade_id=aggregate_id,
        last_native_trade_id=aggregate_id,
        price=Decimal("100.25"),
        quantity=Decimal("2"),
        quote_quantity=Decimal("200.50"),
        buyer_is_maker=True,
        native_source="binance_agg_trade_archive",
        received_time=None,
    )


def test_batch_json_round_trip_preserves_decimal_gap_and_utc() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    batch = MarketDataBatch(
        input_source=InputSource.ARCHIVE_FILE,
        data_type=DataKind.AGG_TRADE,
        instrument=InstrumentKey(
            exchange="binance",
            market_type=MarketType.USD_M_PERPETUAL,
            symbol="BTCUSDT",
        ),
        records=(trade(start),),
        coverage=CoverageState.PARTIAL,
        gaps=(
            DataGap(
                start=start,
                end=datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
                reason="missing_archive",
            ),
        ),
        source_cutoff=start,
        next_cursor=None,
    )

    restored = MarketDataBatch.model_validate_json(batch.model_dump_json())

    assert restored == batch
    assert restored.records[0].price == Decimal("100.25")


def test_contract_rejects_naive_datetime_and_float_price() -> None:
    with pytest.raises(ValidationError):
        trade(datetime(2026, 1, 1))

    with pytest.raises(ValidationError):
        AggTradeRecord(
            event_time=datetime(2026, 1, 1, tzinfo=UTC),
            native_aggregate_id=1,
            first_native_trade_id=1,
            last_native_trade_id=1,
            price=100.25,
            quantity=Decimal("2"),
            quote_quantity=Decimal("200.50"),
            buyer_is_maker=True,
            native_source="historian_websocket",
            received_time=None,
        )


def test_ordering_rejects_duplicate_or_older_record() -> None:
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(SourceContractError) as caught:
        ensure_strict_order((trade(instant, 2), trade(instant, 1)))
    assert caught.value.code == "records_not_strictly_ordered"


def test_batch_rejects_record_kind_mismatch() -> None:
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(ValidationError):
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.FUNDING,
            instrument=InstrumentKey(
                exchange="binance",
                market_type=MarketType.SPOT,
                symbol="BTCUSDT",
            ),
            records=(trade(instant),),
            coverage=CoverageState.COMPLETE,
            source_cutoff=instant,
        )
