from __future__ import annotations

from datetime import timedelta
from hashlib import sha256

from predict_engine.data import CandleRecord, CoverageState, DataKind, MarketDataBatch
from predict_engine.data.contracts import FrozenModel, InstrumentKey, UtcDateTime
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import (
    DatasetBuildResult,
    FeatureVariant,
    FeatureVariantKind,
)
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.datasets.shards import DecisionShard
from predict_engine.features.contracts import FeatureQualityTier, FeatureRow, GapProfile
from predict_engine.features.minute_bars import MinuteBar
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
        feature.quality_tier is FeatureQualityTier.FULL and feature.gap_profile is GapProfile.NONE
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


def _outcome_bars(
    batches: tuple[MarketDataBatch, ...],
    instrument: InstrumentKey,
    shard: DecisionShard,
) -> tuple[MinuteBar, ...]:
    bars: list[MinuteBar] = []
    for batch in batches:
        if batch.instrument != instrument or batch.data_type is not DataKind.CANDLE:
            continue
        for record in batch.records:
            if (
                not isinstance(record, CandleRecord)
                or not record.is_closed
                or record.interval_seconds != 60
            ):
                continue
            end = record.open_time + timedelta(minutes=1)
            if not shard.load_start <= record.open_time < shard.load_end or end > shard.load_end:
                continue
            gap = any(item.start < end and item.end > record.open_time for item in batch.gaps)
            complete = batch.coverage in {CoverageState.COMPLETE, CoverageState.VERIFIED} or (
                batch.coverage is CoverageState.PARTIAL and bool(batch.gaps)
            )
            bars.append(
                MinuteBar(
                    start=record.open_time,
                    end=end,
                    open=record.open,
                    high=record.high,
                    low=record.low,
                    close=record.close,
                    vwap=record.quote_volume / record.base_volume
                    if record.quote_volume is not None and record.base_volume > 0
                    else None,
                    base_volume=record.base_volume,
                    quote_volume=record.quote_volume,
                    coverage_ratio=1.0 if complete and not gap else 0.5,
                    source="candle",
                )
            )
    return tuple(sorted(bars, key=lambda bar: bar.start))


class ShardMaterializer:
    def materialize(
        self,
        batches: tuple[MarketDataBatch, ...],
        shard: DecisionShard,
        config: DatasetPreparationConfig,
    ) -> MaterializedShard:
        base_view = _view(batches)
        scenario_views = tuple(
            (scenario, _view(apply_missingness(batches, scenario))) for scenario in config.scenarios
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

        outcomes = {
            instrument_key(instrument): OutcomeSeries(
                instrument,
                _outcome_bars(batches, instrument, shard),
            )
            for instrument in config.target_instruments
        }
        result = DatasetBuilder(config.labels, config.costs).build(
            tuple(variants),
            outcomes,
        )
        result = result.model_copy(
            update={
                "examples": tuple(
                    sorted(
                        result.examples,
                        key=lambda item: (
                            item.feature.as_of,
                            instrument_key(item.feature.instrument),
                            item.targets.horizon_minutes,
                            item.feature_variant_id,
                        ),
                    )
                ),
                "omissions": tuple(
                    sorted(
                        result.omissions,
                        key=lambda item: (
                            item.decision_time,
                            instrument_key(item.instrument),
                            item.horizon_minutes,
                            item.feature_variant_id,
                        ),
                    )
                ),
            }
        )
        return MaterializedShard(
            decision_start=shard.decision_start,
            decision_end=shard.decision_end,
            candidate_decision_count=candidate_count,
            result=result,
        )
