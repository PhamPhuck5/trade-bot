from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from predict_engine.data.historian_export import HistorianExportSpec, HistorianExportVerifier
from predict_engine.data.sources import HistorianExportSource, SourceWindow
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.coverage import CoverageAccumulator
from predict_engine.datasets.materialization import MaterializedShard
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureQualityTier,
    FeatureSourceQuality,
    GapProfile,
)
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.historian_export import END, NOW, write_historian_export, write_manifest
from tests.support.phase3 import BTC, bars, feature_row, observed_variant


def test_report_distinguishes_dense_minutes_from_sparse_observations(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    manifest["selections"][0]["gaps"] = [
        {
            "start": NOW.isoformat().replace("+00:00", "Z"),
            "end": (NOW + timedelta(minutes=5)).isoformat().replace("+00:00", "Z"),
            "reason": "native_gap",
            "gap_id": "gap-5m",
        }
    ]
    write_manifest(tmp_path, manifest)
    export = HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))
    accumulator = CoverageAccumulator()
    accumulator.observe_verified_export(export)
    for batch in HistorianExportSource().iter_batches(
        export,
        SourceWindow(start=NOW, end=END),
    ):
        accumulator.observe_batch(batch)

    report = accumulator.finalize()
    candle = next(item for item in report.selections if item.data_type == "candles")
    funding = next(item for item in report.selections if item.data_type == "funding")
    open_interest = next(
        item for item in report.selections if item.data_type == "open_interest"
    )
    assert candle.expected_dense_minutes == 1
    assert candle.observed_count == 1
    assert candle.known_gap_count == 1
    assert candle.known_gap_total_seconds == 300
    assert candle.longest_gap_seconds == 300
    assert candle.anomaly_segment_count == 1
    assert funding.expected_dense_minutes is None
    assert open_interest.expected_dense_minutes is None
    assert open_interest.native_resolution_counts == {"60": 1}


def test_feature_health_uses_fixed_missing_coverage_and_age_bins() -> None:
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    observed = feature_row(instant)
    missing = observed.model_copy(
        update={
            "values": {"return_1m": float("nan")},
            "missing": {"return_1m": True},
            "ages_seconds": {"return_1m": None},
            "feature_coverage": {"return_1m": 0.0},
            "feature_source_quality": {"return_1m": FeatureSourceQuality.MISSING},
            "family_coverage": {FeatureFamily.RETURN: 0.0},
            "quality_tier": FeatureQualityTier.DEGRADED,
            "gap_profile": GapProfile.PARTIAL_CORE_WINDOW,
        }
    )
    accumulator = CoverageAccumulator()

    accumulator.observe_feature(observed)
    accumulator.observe_feature(missing)
    report = accumulator.finalize()

    health = next(item for item in report.features if item.feature_name == "return_1m")
    assert health.observed_count == 1
    assert health.missing_count == 1
    assert health.coverage_bins == {"0": 1, "1": 1}
    assert health.age_bins == {"0-60": 1, "missing": 1}


def test_shard_counts_examples_variants_and_omissions_by_horizon() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    labels = LabelConfig(horizons_minutes=(2, 5))
    costs = CostModelConfig()
    result = DatasetBuilder(labels, costs).build(
        (observed_variant(decision),),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(decision, 3))},
    )
    shard = MaterializedShard(
        decision_start=decision,
        decision_end=decision + timedelta(minutes=1),
        candidate_decision_count=1,
        result=result,
    )
    accumulator = CoverageAccumulator()

    accumulator.observe_shard(shard)
    report = accumulator.finalize()

    assert report.candidate_decision_count == 1
    assert report.example_count == 1
    assert report.variant_kind_counts == {"original": 1}
    assert report.omission_counts_by_horizon == {"5": 1}
    assert report.omission_reason_counts == {"outcome_tail_incomplete": 1}


def test_report_is_canonically_stable_and_records_pre_onboard_time(tmp_path: Path) -> None:
    write_historian_export(tmp_path)
    export = HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))
    accumulator = CoverageAccumulator()
    accumulator.observe_verified_export(export)

    first = accumulator.finalize()
    second = accumulator.finalize()

    assert first.model_dump_json() == second.model_dump_json()
    availability = next(
        item for item in first.instruments if item.symbol == "BTCUSDT"
    )
    assert availability.pre_onboard_seconds == 0
    assert first.source_manifest_sha256 == export.manifest_sha256
    assert first.source_cutoff == export.source_cutoff
