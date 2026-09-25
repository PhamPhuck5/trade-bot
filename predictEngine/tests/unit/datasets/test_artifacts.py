from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from predict_engine.datasets.artifacts import (
    DatasetArtifactError,
    DatasetLineage,
    DatasetWriter,
)
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import FeatureVariant, FeatureVariantKind
from predict_engine.features.contracts import (
    FeatureQualityTier,
    FeatureSourceQuality,
    GapProfile,
)
from predict_engine.labels.contracts import (
    CostModelConfig,
    ExecutionProxy,
    LabelConfig,
)
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.phase3 import BTC, bars, feature_row, observed_variant


def build_fixture(
    start: datetime,
    labels: LabelConfig,
    costs: CostModelConfig,
):
    return DatasetBuilder(labels, costs).build(
        (observed_variant(start),),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 61))},
    )


def test_writer_publishes_parquet_manifest_and_null_for_missing_nan(
    tmp_path: Path,
) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    missing = feature_row(start).model_copy(
        update={
            "values": {"return_1m": float("nan")},
            "missing": {"return_1m": True},
            "ages_seconds": {"return_1m": None},
            "feature_coverage": {"return_1m": 0.0},
            "feature_source_quality": {
                "return_1m": FeatureSourceQuality.MISSING
            },
            "family_coverage": {},
            "quality_tier": FeatureQualityTier.DEGRADED,
            "gap_profile": GapProfile.PARTIAL_CORE_WINDOW,
            "quality_reasons": ("simulated_core_gap",),
        }
    )
    variant = FeatureVariant(
        feature=missing,
        variant_id="sim:core_gap_v1",
        kind=FeatureVariantKind.SIMULATED_GAP,
        missingness_scenario_id="core_gap_v1",
        expected_gap_profile=GapProfile.PARTIAL_CORE_WINDOW,
    )
    result = DatasetBuilder(labels, costs).build(
        (variant,),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 6))},
    )

    artifact = DatasetWriter().write(
        result,
        tmp_path,
        labels,
        costs,
        DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123"),
    )

    assert artifact.parquet_path.exists()
    assert artifact.manifest_path.exists()
    assert artifact.manifest.row_count == 1
    assert artifact.manifest.parquet_sha256 == sha256(
        artifact.parquet_path.read_bytes()
    ).hexdigest()
    assert artifact.manifest.omissions_file_sha256 == sha256(
        artifact.omissions_path.read_bytes()
    ).hexdigest()
    table = pq.read_table(artifact.parquet_path)
    assert table.column("f__return_1m").to_pylist() == [None]
    assert table.column("m__return_1m").to_pylist() == [True]
    assert table.column("sq__return_1m").to_pylist() == ["missing"]
    assert table.column("gap_profile").to_pylist() == ["partial_core_window"]
    assert table.column("decision_time").to_pylist() == [start]
    assert table.column("anchor_time").to_pylist() == [start]
    assert table.column("label_end_time").to_pylist() == [
        start + timedelta(minutes=6)
    ]
    assert artifact.manifest.scenario_ids == ("core_gap_v1",)
    assert artifact.manifest.joint_distribution_counts == {
        "horizon=5;quality=degraded;gap=partial_core_window;variant=simulated_gap": 1
    }
    assert pa.types.is_floating(table.schema.field("f__return_1m").type)


def test_artifacts_are_immutable_and_identity_inputs_change_dataset_id(
    tmp_path: Path,
) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    result = build_fixture(start, labels, costs)
    lineage = DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123")
    writer = DatasetWriter()

    first = writer.write(result, tmp_path, labels, costs, lineage)
    with pytest.raises(DatasetArtifactError, match="dataset_artifact_exists"):
        writer.write(result, tmp_path, labels, costs, lineage)

    changed_costs = CostModelConfig(version="research_cost_v2")
    changed = writer.write(
        build_fixture(start, labels, changed_costs),
        tmp_path,
        labels,
        changed_costs,
        lineage,
    )
    assert changed.manifest.dataset_id != first.manifest.dataset_id

    changed_labels = LabelConfig(version="label_v2", horizons_minutes=(5, 15))
    changed_horizon = writer.write(
        build_fixture(start, changed_labels, costs),
        tmp_path,
        changed_labels,
        costs,
        lineage,
    )
    assert changed_horizon.manifest.dataset_id != first.manifest.dataset_id

    changed_proxy_labels = LabelConfig(
        version="label_close_v1",
        horizons_minutes=(5,),
        execution_proxy=ExecutionProxy.NEXT_MINUTE_CLOSE_V1,
    )
    changed_proxy = writer.write(
        build_fixture(start, changed_proxy_labels, costs),
        tmp_path,
        changed_proxy_labels,
        costs,
        lineage,
    )
    assert changed_proxy.manifest.dataset_id != first.manifest.dataset_id

    changed_source = writer.write(
        result,
        tmp_path,
        labels,
        costs,
        DatasetLineage(source_snapshot_id="fixture-v2", code_revision="abc123"),
    )
    assert changed_source.manifest.dataset_id != first.manifest.dataset_id


def test_writer_rejects_label_config_that_did_not_build_the_targets(
    tmp_path: Path,
) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    built_labels = LabelConfig(horizons_minutes=(60,))
    costs = CostModelConfig()
    result = build_fixture(start, built_labels, costs)

    with pytest.raises(DatasetArtifactError, match="dataset_label_config_mismatch"):
        DatasetWriter().write(
            result,
            tmp_path,
            LabelConfig(
                version="label_close_v2",
                horizons_minutes=(5,),
                execution_proxy=ExecutionProxy.NEXT_MINUTE_CLOSE_V1,
            ),
            costs,
            DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123"),
        )


def test_writer_rejects_cost_config_that_did_not_build_the_targets(
    tmp_path: Path,
) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    labels = LabelConfig(horizons_minutes=(5,))
    built_costs = CostModelConfig()
    result = build_fixture(start, labels, built_costs)

    with pytest.raises(DatasetArtifactError, match="dataset_cost_config_mismatch"):
        DatasetWriter().write(
            result,
            tmp_path,
            labels,
            CostModelConfig(version="research_cost_v2"),
            DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123"),
        )
