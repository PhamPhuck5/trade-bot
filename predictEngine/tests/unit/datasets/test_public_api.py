from predict_engine.datasets import (
    DatasetBuilder,
    DatasetLineage,
    DatasetManifest,
    DatasetWriter,
    FeatureVariant,
    FeatureVariantKind,
    FoldWindow,
    materialize_fold,
)
from predict_engine.labels import (
    CostModelConfig,
    DirectionLabel,
    LabelConfig,
    OutcomeSeries,
    generate_targets,
)


def test_phase_three_public_api_is_importable() -> None:
    assert DatasetBuilder.__name__ == "DatasetBuilder"
    assert DatasetLineage.__name__ == "DatasetLineage"
    assert DatasetManifest.__name__ == "DatasetManifest"
    assert DatasetWriter.__name__ == "DatasetWriter"
    assert FeatureVariant.__name__ == "FeatureVariant"
    assert FeatureVariantKind.SIMULATED_GAP.value == "simulated_gap"
    assert FoldWindow.__name__ == "FoldWindow"
    assert materialize_fold.__name__ == "materialize_fold"
    assert CostModelConfig().version == "research_cost_v1"
    assert DirectionLabel.FLAT.value == "flat"
    assert LabelConfig().version == "label_v1"
    assert OutcomeSeries.__name__ == "OutcomeSeries"
    assert generate_targets.__name__ == "generate_targets"
