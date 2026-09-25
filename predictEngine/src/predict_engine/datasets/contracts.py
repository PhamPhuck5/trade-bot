from enum import StrEnum

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenModel, InstrumentKey, UtcDateTime
from predict_engine.features.contracts import (
    FeatureQualityTier,
    FeatureRow,
    GapProfile,
)
from predict_engine.labels.contracts import (
    CostModelConfig,
    LabelConfig,
    TargetBundle,
)


class FeatureVariantKind(StrEnum):
    ORIGINAL = "original"
    NATURAL_GAP = "natural_gap"
    SIMULATED_GAP = "simulated_gap"


class FeatureVariant(FrozenModel):
    feature: FeatureRow
    variant_id: str = Field(min_length=1)
    kind: FeatureVariantKind
    missingness_scenario_id: str | None = None
    expected_gap_profile: GapProfile | None = None

    @model_validator(mode="after")
    def validate_scenario_lineage(self) -> "FeatureVariant":
        simulated = self.kind is FeatureVariantKind.SIMULATED_GAP
        if simulated != (self.missingness_scenario_id is not None):
            raise ValueError("simulated_variant_scenario_lineage_invalid")
        if simulated and self.expected_gap_profile is None:
            raise ValueError("simulated_variant_expected_gap_profile_required")
        if not simulated and self.expected_gap_profile is not None:
            raise ValueError("expected_gap_profile_only_valid_for_simulation")
        if simulated and self.feature.gap_profile is not self.expected_gap_profile:
            raise ValueError("simulated_variant_gap_profile_mismatch")
        original = self.kind is FeatureVariantKind.ORIGINAL
        pristine = (
            self.feature.quality_tier is FeatureQualityTier.FULL
            and self.feature.gap_profile is GapProfile.NONE
        )
        if original != pristine:
            raise ValueError("feature_variant_kind_disagrees_with_quality")
        return self


class DatasetExample(FrozenModel):
    base_example_id: str
    feature_variant_id: str
    variant_kind: FeatureVariantKind
    missingness_scenario_id: str | None
    feature: FeatureRow
    targets: TargetBundle


class OmittedExample(FrozenModel):
    base_example_id: str
    feature_variant_id: str
    instrument: InstrumentKey
    decision_time: UtcDateTime
    horizon_minutes: int = Field(gt=0)
    reason: str = Field(min_length=1)


class DatasetBuildResult(FrozenModel):
    examples: tuple[DatasetExample, ...]
    omissions: tuple[OmittedExample, ...]
    label_config: LabelConfig
    cost_config: CostModelConfig
