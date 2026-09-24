from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureQualityTier,
    FeatureSetConfig,
    GapProfile,
)

CORE_FAMILIES = (
    FeatureFamily.RETURN,
    FeatureFamily.VOLATILITY,
    FeatureFamily.RANGE,
    FeatureFamily.LIQUIDITY,
    FeatureFamily.FLOW,
)

OPTIONAL_GAP_FAMILIES = {
    FeatureFamily.TRADE_ACTIVITY: GapProfile.MISSING_TRADE_ACTIVITY,
    FeatureFamily.FUNDING: GapProfile.MISSING_FUNDING,
    FeatureFamily.OPEN_INTEREST: GapProfile.MISSING_OPEN_INTEREST,
    FeatureFamily.MARKET_CONTEXT: GapProfile.MISSING_MARKET_CONTEXT,
}


def classify_gap_profile(
    *,
    family_coverage: dict[FeatureFamily, float],
    has_core_gap: bool,
    anchor_age_seconds: float | None,
    config: FeatureSetConfig,
) -> GapProfile:
    core_incomplete = (
        anchor_age_seconds is None
        or anchor_age_seconds > config.full_anchor_age_seconds
        or has_core_gap
        or any(
            family_coverage.get(family, 0.0) < config.full_core_coverage
            for family in CORE_FAMILIES
        )
    )
    optional_gaps = tuple(
        profile
        for family, profile in OPTIONAL_GAP_FAMILIES.items()
        if family in family_coverage and family_coverage[family] < 1.0
    )
    if (core_incomplete and optional_gaps) or len(optional_gaps) > 1:
        return GapProfile.MULTI_FAMILY_GAP
    if core_incomplete:
        return GapProfile.PARTIAL_CORE_WINDOW
    if optional_gaps:
        return optional_gaps[0]
    return GapProfile.NONE


def classify_quality(
    *,
    anchor_age_seconds: float | None,
    core_family_coverage: dict[FeatureFamily, float],
    has_core_gap: bool,
    gap_profile: GapProfile,
    config: FeatureSetConfig,
) -> tuple[FeatureQualityTier, tuple[str, ...]]:
    if anchor_age_seconds is None:
        return FeatureQualityTier.UNAVAILABLE, ("price_anchor_missing",)
    if anchor_age_seconds > config.maximum_anchor_age_seconds:
        return FeatureQualityTier.UNAVAILABLE, ("price_anchor_stale",)
    minimum = min(core_family_coverage.get(family, 0.0) for family in CORE_FAMILIES)
    reasons: list[str] = []
    if has_core_gap:
        reasons.append("core_gap_present")
    if minimum < config.full_core_coverage:
        reasons.append("core_coverage_below_full")
    if gap_profile is not GapProfile.NONE:
        reasons.append(f"gap_profile:{gap_profile}")
    if (
        anchor_age_seconds <= config.full_anchor_age_seconds
        and minimum >= config.full_core_coverage
        and not has_core_gap
        and gap_profile is GapProfile.NONE
    ):
        return FeatureQualityTier.FULL, ("full_quality",)
    if minimum >= config.degraded_core_coverage:
        return FeatureQualityTier.DEGRADED, tuple(
            reasons or ("anchor_older_than_full",)
        )
    return FeatureQualityTier.MINIMAL, tuple(
        reasons or ("core_coverage_minimal",)
    )
