from datetime import UTC, datetime
from math import isnan

import pytest
from pydantic import ValidationError

from predict_engine.data import InstrumentKey, MarketType
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureFragment,
    FeatureQualityTier,
    FeatureRow,
    FeatureSetConfig,
    FeatureSourceQuality,
    GapProfile,
)


def test_market_v1_config_has_sorted_positive_windows() -> None:
    config = FeatureSetConfig()
    assert config.version == "market_v1"
    assert config.return_windows_minutes == (1, 5, 15, 60)
    assert config.context_symbols == ("ETHUSDT", "SOLUSDT")


def test_config_rejects_duplicate_or_nonpositive_windows() -> None:
    with pytest.raises(ValidationError):
        FeatureSetConfig(return_windows_minutes=(1, 1, 5))
    with pytest.raises(ValidationError):
        FeatureSetConfig(volatility_windows_minutes=(0, 5))


def test_feature_row_preserves_nan_and_explicit_missing_mask() -> None:
    row = FeatureRow(
        instrument=InstrumentKey(
            exchange="binance",
            market_type=MarketType.USD_M_PERPETUAL,
            symbol="BTCUSDT",
        ),
        as_of=datetime(2026, 1, 1, tzinfo=UTC),
        feature_set_version="market_v1",
        values={"funding_rate": float("nan")},
        missing={"funding_rate": True},
        ages_seconds={"funding_rate": None},
        feature_coverage={"funding_rate": 0.0},
        feature_source_quality={"funding_rate": FeatureSourceQuality.MISSING},
        family_coverage={FeatureFamily.FUNDING: 0.0},
        quality_tier=FeatureQualityTier.DEGRADED,
        gap_profile=GapProfile.MISSING_FUNDING,
        quality_reasons=("funding_missing",),
        anchor_time=datetime(2026, 1, 1, tzinfo=UTC),
    )
    assert isnan(row.values["funding_rate"])
    assert row.missing["funding_rate"] is True
    with pytest.raises(ValidationError, match="full_quality_requires_no_gap_profile"):
        FeatureRow(
            **(row.model_dump() | {"quality_tier": FeatureQualityTier.FULL})
        )
    with pytest.raises(
        ValidationError,
        match="full_quality_requires_complete_features",
    ):
        FeatureRow(
            **(
                row.model_dump()
                | {
                    "quality_tier": FeatureQualityTier.FULL,
                    "gap_profile": GapProfile.NONE,
                }
            )
        )


def test_fragment_requires_matching_keys() -> None:
    with pytest.raises(ValidationError):
        FeatureFragment(
            family=FeatureFamily.RETURN,
            values={"return_1m": 0.1},
            missing={},
            ages_seconds={"return_1m": 60.0},
            coverage={"return_1m": 1.0},
            source_quality={"return_1m": FeatureSourceQuality.OBSERVED},
        )


def test_fragment_rejects_nan_without_missing_mask() -> None:
    with pytest.raises(ValidationError):
        FeatureFragment(
            family=FeatureFamily.RETURN,
            values={"return_1m": float("nan")},
            missing={"return_1m": False},
            ages_seconds={"return_1m": None},
            coverage={"return_1m": 0.0},
            source_quality={"return_1m": FeatureSourceQuality.MISSING},
        )
