from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import FeatureVariant, FeatureVariantKind
from predict_engine.features.contracts import FeatureQualityTier, GapProfile
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.phase3 import BTC, bars, feature_row, observed_variant


def test_original_variant_requires_full_row_without_gap() -> None:
    with pytest.raises(
        ValidationError,
        match="feature_variant_kind_disagrees_with_quality",
    ):
        FeatureVariant(
            feature=feature_row(
                datetime(2026, 1, 1, tzinfo=UTC),
                FeatureQualityTier.DEGRADED,
                GapProfile.MISSING_FUNDING,
            ),
            variant_id="bad-original",
            kind=FeatureVariantKind.ORIGINAL,
        )


def test_simulated_variant_requires_expected_gap_profile() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)

    with pytest.raises(
        ValidationError,
        match="simulated_variant_expected_gap_profile_required",
    ):
        FeatureVariant(
            feature=feature_row(
                decision,
                FeatureQualityTier.DEGRADED,
                GapProfile.MISSING_FUNDING,
            ),
            variant_id="sim:funding_outage_v1",
            kind=FeatureVariantKind.SIMULATED_GAP,
            missingness_scenario_id="funding_outage_v1",
        )


def test_simulated_variant_rejects_unexpected_gap_profile() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)

    with pytest.raises(
        ValidationError,
        match="simulated_variant_gap_profile_mismatch",
    ):
        FeatureVariant(
            feature=feature_row(
                decision,
                FeatureQualityTier.DEGRADED,
                GapProfile.MISSING_FUNDING,
            ),
            variant_id="sim:core_gap_v1",
            kind=FeatureVariantKind.SIMULATED_GAP,
            missingness_scenario_id="core_gap_v1",
            expected_gap_profile=GapProfile.PARTIAL_CORE_WINDOW,
        )


def test_builder_emits_one_example_per_configured_horizon() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(2, 4))
    series = OutcomeSeries(BTC, bars(decision, 5))

    result = DatasetBuilder(config, CostModelConfig()).build(
        (observed_variant(decision),),
        {instrument_key(BTC): series},
    )

    assert [row.targets.horizon_minutes for row in result.examples] == [2, 4]
    assert result.omissions == ()


def test_incomplete_outcome_omits_every_variant_without_fabricating_label() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(2, 4))
    series = OutcomeSeries(BTC, bars(decision, 2))

    result = DatasetBuilder(config, CostModelConfig()).build(
        (
            observed_variant(decision),
            observed_variant(
                decision,
                FeatureQualityTier.UNAVAILABLE,
                GapProfile.PARTIAL_CORE_WINDOW,
            ),
        ),
        {instrument_key(BTC): series},
    )

    assert result.examples == ()
    assert len(result.omissions) == 4
    assert {(item.horizon_minutes, item.reason) for item in result.omissions} == {
        (2, "outcome_tail_incomplete"),
        (4, "outcome_tail_incomplete"),
    }


def test_duplicate_feature_variant_identity_is_rejected() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    builder = DatasetBuilder(LabelConfig(horizons_minutes=(2,)), CostModelConfig())

    try:
        builder.build(
            (observed_variant(decision), observed_variant(decision)),
            {instrument_key(BTC): OutcomeSeries(BTC, bars(decision, 3))},
        )
    except ValueError as error:
        assert str(error) == "duplicate_feature_variant"
    else:
        raise AssertionError("duplicate feature variant was accepted")


def test_outcome_mapping_cannot_point_to_another_instrument() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    eth = BTC.model_copy(update={"symbol": "ETHUSDT"})
    builder = DatasetBuilder(LabelConfig(horizons_minutes=(2,)), CostModelConfig())

    try:
        builder.build(
            (observed_variant(decision),),
            {instrument_key(BTC): OutcomeSeries(eth, bars(decision, 3))},
        )
    except ValueError as error:
        assert str(error) == "outcome_series_key_mismatch"
    else:
        raise AssertionError("cross-instrument outcome series was accepted")


def test_non_minute_decision_time_is_omitted_with_stable_reason() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    feature = observed_variant(start + timedelta(seconds=30))

    result = DatasetBuilder(
        LabelConfig(horizons_minutes=(2,)),
        CostModelConfig(),
    ).build(
        (feature,),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 3))},
    )

    assert result.examples == ()
    assert result.omissions[0].reason == "decision_time_not_minute_aligned"


def test_original_and_simulated_gap_reuse_identical_strict_label() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    original = observed_variant(decision)
    simulated_feature = feature_row(
        decision,
        FeatureQualityTier.DEGRADED,
        GapProfile.MISSING_FUNDING,
    )
    simulated = FeatureVariant(
        feature=simulated_feature,
        variant_id="sim:funding_outage_v1",
        kind=FeatureVariantKind.SIMULATED_GAP,
        missingness_scenario_id="funding_outage_v1",
        expected_gap_profile=GapProfile.MISSING_FUNDING,
    )

    result = DatasetBuilder(
        LabelConfig(horizons_minutes=(2,)), CostModelConfig()
    ).build(
        (original, simulated),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(decision, 3))},
    )

    assert len(result.examples) == 2
    assert {item.base_example_id for item in result.examples} == {
        result.examples[0].base_example_id
    }
    assert result.examples[0].targets == result.examples[1].targets
