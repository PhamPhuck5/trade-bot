from datetime import datetime, timedelta
from decimal import Decimal

from predict_engine.data import InstrumentKey, MarketType
from predict_engine.datasets.contracts import FeatureVariant, FeatureVariantKind
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureQualityTier,
    FeatureRow,
    FeatureSourceQuality,
    GapProfile,
)
from predict_engine.features.minute_bars import MinuteBar

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def feature_row(
    as_of: datetime,
    tier: FeatureQualityTier = FeatureQualityTier.FULL,
    gap_profile: GapProfile = GapProfile.NONE,
) -> FeatureRow:
    return FeatureRow(
        instrument=BTC,
        as_of=as_of,
        feature_set_version="market_v1",
        values={"return_1m": 0.01},
        missing={"return_1m": False},
        ages_seconds={"return_1m": 0.0},
        feature_coverage={"return_1m": 1.0},
        feature_source_quality={"return_1m": FeatureSourceQuality.OBSERVED},
        family_coverage={FeatureFamily.RETURN: 1.0},
        quality_tier=tier,
        gap_profile=gap_profile,
        quality_reasons=("full_quality",),
        anchor_time=as_of,
    )


def observed_variant(
    as_of: datetime,
    tier: FeatureQualityTier = FeatureQualityTier.FULL,
    gap_profile: GapProfile = GapProfile.NONE,
) -> FeatureVariant:
    feature = feature_row(as_of, tier, gap_profile)
    kind = (
        FeatureVariantKind.ORIGINAL
        if gap_profile is GapProfile.NONE
        else FeatureVariantKind.NATURAL_GAP
    )
    return FeatureVariant(
        feature=feature,
        variant_id=(
            "original"
            if kind is FeatureVariantKind.ORIGINAL
            else f"natural:{gap_profile}"
        ),
        kind=kind,
    )


def bars(start: datetime, count: int) -> tuple[MinuteBar, ...]:
    output = []
    for offset in range(count):
        value = Decimal(100 + offset)
        bar_start = start + timedelta(minutes=offset)
        output.append(
            MinuteBar(
                start=bar_start,
                end=bar_start + timedelta(minutes=1),
                open=value,
                high=value,
                low=value,
                close=value,
                vwap=value,
                base_volume=Decimal("1"),
                quote_volume=value,
                taker_buy_base_volume=Decimal("0.5"),
                taker_sell_base_volume=Decimal("0.5"),
                coverage_ratio=1.0,
                source="agg_trade",
            )
        )
    return tuple(output)
