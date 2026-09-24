from predict_engine.features import (
    FeaturePipeline,
    FeatureQualityTier,
    FeatureRow,
    FeatureSetConfig,
    FeatureSourceQuality,
    GapProfile,
    MissingnessScenario,
    PointInTimeView,
)


def test_phase_two_public_api_is_importable() -> None:
    assert FeaturePipeline.__name__ == "FeaturePipeline"
    assert FeatureQualityTier.FULL.value == "full"
    assert FeatureRow.__name__ == "FeatureRow"
    assert FeatureSetConfig().version == "market_v1"
    assert FeatureSourceQuality.VERIFIED.value == "verified"
    assert GapProfile.NONE.value == "none"
    assert MissingnessScenario.__name__ == "MissingnessScenario"
    assert PointInTimeView.__name__ == "PointInTimeView"
