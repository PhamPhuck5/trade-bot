from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan

import pytest

from predict_engine.data import (
    AggTradeRecord,
    CoverageState,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import FeatureVariant, FeatureVariantKind
from predict_engine.features import FeaturePipeline, PointInTimeView
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def batch(start: datetime, future_shift: int) -> MarketDataBatch:
    rows = []
    for index in range(70):
        event_time = start + timedelta(minutes=index, seconds=1)
        base_price = 100 + index
        price = base_price if index < 61 else base_price + future_shift
        rows.append(
            AggTradeRecord(
                event_time=event_time,
                native_aggregate_id=index,
                first_native_trade_id=index,
                last_native_trade_id=index,
                price=Decimal(price),
                quantity=Decimal("1"),
                quote_quantity=Decimal(price),
                buyer_is_maker=index % 2 == 0,
                native_source="fixture",
                received_time=event_time,
            )
        )
    return MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=tuple(rows),
        coverage=CoverageState.COMPLETE,
    )


def build(start: datetime, future_shift: int):
    view = PointInTimeView()
    view.ingest(batch(start, future_shift))
    decision = start + timedelta(minutes=61)
    feature = FeaturePipeline().build(view, BTC, decision)
    variant = FeatureVariant(
        feature=feature,
        variant_id=f"natural:{feature.gap_profile}",
        kind=FeatureVariantKind.NATURAL_GAP,
    )
    final_as_of = start + timedelta(minutes=70)
    outcome_bars = MinuteBarBuilder().build(view, BTC, final_as_of, 70)
    labels = LabelConfig(horizons_minutes=(5, 8))
    result = DatasetBuilder(labels, CostModelConfig()).build(
        (variant,),
        {instrument_key(BTC): OutcomeSeries(BTC, outcome_bars)},
    )
    return feature, result


def test_future_mutation_changes_labels_but_not_point_in_time_features() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)

    baseline_feature, baseline = build(start, 0)
    shifted_feature, shifted = build(start, 1_000)

    assert baseline_feature.missing == shifted_feature.missing
    for name in baseline_feature.columns:
        left = baseline_feature.values[name]
        right = shifted_feature.values[name]
        if baseline_feature.missing[name]:
            assert isnan(left)
            assert isnan(right)
        else:
            assert left == pytest.approx(right)
    assert [row.targets.horizon_minutes for row in baseline.examples] == [5, 8]
    assert [row.targets.forward_return for row in baseline.examples] != [
        row.targets.forward_return for row in shifted.examples
    ]
