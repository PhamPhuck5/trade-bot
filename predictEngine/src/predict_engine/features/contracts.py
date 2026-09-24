from __future__ import annotations

from enum import StrEnum
from math import isfinite, isnan

from pydantic import ConfigDict, Field, model_validator

from predict_engine.data.contracts import FrozenModel, InstrumentKey, UtcDateTime


class FeatureFamily(StrEnum):
    RETURN = "return"
    VOLATILITY = "volatility"
    RANGE = "range"
    LIQUIDITY = "liquidity"
    FLOW = "flow"
    TRADE_ACTIVITY = "trade_activity"
    FUNDING = "funding"
    OPEN_INTEREST = "open_interest"
    MARKET_CONTEXT = "market_context"
    CALENDAR = "calendar"


class FeatureSourceQuality(StrEnum):
    VERIFIED = "verified"
    OBSERVED = "observed"
    PROVISIONAL = "provisional"
    DERIVED = "derived"
    MISSING = "missing"


class FeatureQualityTier(StrEnum):
    FULL = "full"
    DEGRADED = "degraded"
    MINIMAL = "minimal"
    UNAVAILABLE = "unavailable"


class GapProfile(StrEnum):
    NONE = "none"
    MISSING_TRADE_ACTIVITY = "missing_trade_activity"
    MISSING_FUNDING = "missing_funding"
    MISSING_OPEN_INTEREST = "missing_open_interest"
    MISSING_MARKET_CONTEXT = "missing_market_context"
    PARTIAL_CORE_WINDOW = "partial_core_window"
    MULTI_FAMILY_GAP = "multi_family_gap"


class FeatureSetConfig(FrozenModel):
    version: str = Field(default="market_v1", min_length=1)
    return_windows_minutes: tuple[int, ...] = (1, 5, 15, 60)
    volatility_windows_minutes: tuple[int, ...] = (5, 15, 60)
    imbalance_windows_minutes: tuple[int, ...] = (1, 5, 15)
    oi_change_windows_minutes: tuple[int, ...] = (5, 15, 60)
    context_return_windows_minutes: tuple[int, ...] = (5, 15, 60)
    context_symbols: tuple[str, ...] = ("ETHUSDT", "SOLUSDT")
    full_anchor_age_seconds: int = 120
    maximum_anchor_age_seconds: int = 300
    full_core_coverage: float = 0.95
    degraded_core_coverage: float = 0.60

    @model_validator(mode="after")
    def validate_config(self) -> FeatureSetConfig:
        window_sets = (
            self.return_windows_minutes,
            self.volatility_windows_minutes,
            self.imbalance_windows_minutes,
            self.oi_change_windows_minutes,
            self.context_return_windows_minutes,
        )
        if any(not values or any(value <= 0 for value in values) for values in window_sets):
            raise ValueError("feature_windows_must_be_positive")
        if any(tuple(sorted(set(values))) != values for values in window_sets):
            raise ValueError("feature_windows_must_be_unique_and_sorted")
        if len(set(self.context_symbols)) != len(self.context_symbols):
            raise ValueError("context_symbols_must_be_unique")
        if not 0 <= self.degraded_core_coverage <= self.full_core_coverage <= 1:
            raise ValueError("coverage_thresholds_invalid")
        if self.full_anchor_age_seconds > self.maximum_anchor_age_seconds:
            raise ValueError("anchor_age_thresholds_invalid")
        return self

    @property
    def maximum_lookback_minutes(self) -> int:
        return max(
            *self.return_windows_minutes,
            *self.volatility_windows_minutes,
            *self.imbalance_windows_minutes,
            *self.oi_change_windows_minutes,
            *self.context_return_windows_minutes,
        )


class FeatureFragment(FrozenModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=True)

    family: FeatureFamily
    values: dict[str, float]
    missing: dict[str, bool]
    ages_seconds: dict[str, float | None]
    coverage: dict[str, float]
    source_quality: dict[str, FeatureSourceQuality]

    @model_validator(mode="after")
    def keys_and_ranges_match(self) -> FeatureFragment:
        keys = set(self.values)
        if (
            keys != set(self.missing)
            or keys != set(self.ages_seconds)
            or keys != set(self.coverage)
            or keys != set(self.source_quality)
        ):
            raise ValueError("feature_fragment_keys_must_match")
        if any(not 0 <= value <= 1 for value in self.coverage.values()):
            raise ValueError("feature_coverage_out_of_range")
        for name, value in self.values.items():
            if self.missing[name] != (
                self.source_quality[name] is FeatureSourceQuality.MISSING
            ):
                raise ValueError("missing_mask_and_source_quality_disagree")
            if self.missing[name] and not isnan(value):
                raise ValueError("missing_feature_must_be_nan")
            if not self.missing[name] and not isfinite(value):
                raise ValueError("observed_feature_must_be_finite")
        return self


class FeatureRow(FrozenModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=True)

    instrument: InstrumentKey
    as_of: UtcDateTime
    feature_set_version: str
    values: dict[str, float]
    missing: dict[str, bool]
    ages_seconds: dict[str, float | None]
    feature_coverage: dict[str, float]
    feature_source_quality: dict[str, FeatureSourceQuality]
    family_coverage: dict[FeatureFamily, float]
    quality_tier: FeatureQualityTier
    gap_profile: GapProfile
    quality_reasons: tuple[str, ...]
    anchor_time: UtcDateTime | None

    @model_validator(mode="after")
    def validate_maps(self) -> FeatureRow:
        keys = set(self.values)
        if keys != set(self.missing) or keys != set(self.ages_seconds):
            raise ValueError("feature_row_keys_must_match")
        if keys != set(self.feature_coverage) or keys != set(
            self.feature_source_quality
        ):
            raise ValueError("feature_row_coverage_keys_must_match")
        if any(not 0 <= value <= 1 for value in self.feature_coverage.values()):
            raise ValueError("feature_coverage_out_of_range")
        for name, value in self.values.items():
            if self.missing[name] != (
                self.feature_source_quality[name] is FeatureSourceQuality.MISSING
            ):
                raise ValueError("missing_mask_and_source_quality_disagree")
            if self.missing[name] and not isnan(value):
                raise ValueError("missing_feature_must_be_nan")
            if not self.missing[name] and not isfinite(value):
                raise ValueError("observed_feature_must_be_finite")
        if self.quality_tier is FeatureQualityTier.FULL:
            if self.gap_profile is not GapProfile.NONE:
                raise ValueError("full_quality_requires_no_gap_profile")
            if any(self.missing.values()):
                raise ValueError("full_quality_requires_complete_features")
        elif (
            self.quality_tier
            in {FeatureQualityTier.DEGRADED, FeatureQualityTier.MINIMAL}
            and self.gap_profile is GapProfile.NONE
        ):
            raise ValueError("non_full_quality_requires_gap_profile")
        return self

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(sorted(self.values))

    def vector(self) -> tuple[float, ...]:
        return tuple(self.values[name] for name in self.columns)
