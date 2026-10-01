from __future__ import annotations

from datetime import timedelta
from hashlib import sha256

from predict_engine.data import MarketDataBatch
from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import (
    DatasetBuildResult,
    FeatureVariant,
    FeatureVariantKind,
)
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.datasets.shards import DecisionShard
from predict_engine.features.contracts import FeatureQualityTier, FeatureRow, GapProfile
from predict_engine.features.missingness import MissingnessScenario, apply_missingness
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import PointInTimeView
from predict_engine.labels.outcomes import OutcomeSeries


class MaterializedShard(FrozenModel):
    decision_start: UtcDateTime
    decision_end: UtcDateTime
    candidate_decision_count: int
    result: DatasetBuildResult


def make_observed_variant(feature: FeatureRow) -> FeatureVariant:
    pristine = (
        feature.quality_tier is FeatureQualityTier.FULL
        and feature.gap_profile is GapProfile.NONE
    )
    kind = FeatureVariantKind.ORIGINAL if pristine else FeatureVariantKind.NATURAL_GAP
    variant_id = "original" if pristine else f"natural:{feature.gap_profile.value}"
    return FeatureVariant(feature=feature, variant_id=variant_id, kind=kind)


def make_simulated_variant(
    feature: FeatureRow,
    scenario: MissingnessScenario,
    scenario_set_version: str,
) -> FeatureVariant:
    identity = f"{scenario_set_version}:{scenario.scenario_id}"
    variant_id = f"simulated:{sha256(identity.encode()).hexdigest()}"
    return FeatureVariant(
        feature=feature,
        variant_id=variant_id,
        kind=FeatureVariantKind.SIMULATED_GAP,
        missingness_scenario_id=scenario.scenario_id,
        expected_gap_profile=scenario.expected_gap_profile,
    )


def _view(batches: tuple[MarketDataBatch, ...]) -> PointInTimeView:
    view = PointInTimeView()
    for batch in batches:
        view.ingest(batch)
    return view


class ShardMaterializer:
    def materialize(
        self,
        batches: tuple[MarketDataBatch, ...],
        shard: DecisionShard,
        config: DatasetPreparationConfig,
    ) -> MaterializedShard:
        base_view = _view(batches)
        scenario_views = tuple(
            (scenario, _view(apply_missingness(batches, scenario)))
            for scenario in config.scenarios
        )
        pipeline = FeaturePipeline(config.feature_config)
        variants: list[FeatureVariant] = []
        candidate_count = 0
        decision = shard.decision_start
        while decision < shard.decision_end:
            for instrument in config.target_instruments:
                candidate_count += 1
                observed = pipeline.build(base_view, instrument, decision)
                variants.append(make_observed_variant(observed))
                for scenario, scenario_view in scenario_views:
                    simulated = pipeline.build(scenario_view, instrument, decision)
                    if simulated.model_dump_json() == observed.model_dump_json():
                        continue
                    variants.append(
                        make_simulated_variant(
                            simulated,
                            scenario,
                            config.scenario_set_version,
                        )
                    )
            decision += timedelta(minutes=1)

        lookback_minutes = max(
            1,
            int((shard.load_end - shard.load_start).total_seconds() // 60),
        )
        outcomes = {
            instrument_key(instrument): OutcomeSeries(
                instrument,
                FeaturePipeline(config.feature_config).minute_builder.build(
                    base_view,
                    instrument,
                    shard.load_end,
                    lookback_minutes,
                ),
            )
            for instrument in config.target_instruments
        }
        result = DatasetBuilder(config.labels, config.costs).build(
            tuple(variants),
            outcomes,
        )
        return MaterializedShard(
            decision_start=shard.decision_start,
            decision_end=shard.decision_end,
            candidate_decision_count=candidate_count,
            result=result,
        )
