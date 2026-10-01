from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq  # type: ignore[import-untyped]
import pytest

from predict_engine.datasets.artifacts import DatasetArtifactError, DatasetLineage
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import DatasetBuildResult
from predict_engine.datasets.materialization import MaterializedShard
from predict_engine.datasets.streaming_artifacts import (
    DatasetDiskSpaceError,
    DatasetSizeBudget,
    DatasetSizeEstimator,
    StreamingDatasetWriter,
)
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.phase3 import BTC, bars, observed_variant


def _result(decision: datetime, labels: LabelConfig, costs: CostModelConfig):  # type: ignore[no-untyped-def]
    return DatasetBuilder(labels, costs).build(
        (observed_variant(decision),),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(decision, 6))},
    )


def _shard(decision: datetime, result: DatasetBuildResult) -> MaterializedShard:
    return MaterializedShard(
        decision_start=decision,
        decision_end=decision + timedelta(minutes=1),
        candidate_decision_count=1,
        result=result,
    )


def _source_manifest(tmp_path: Path) -> Path:
    path = tmp_path / "source.json"
    path.write_bytes(b'{"export_id":"fixture"}')
    return path


def test_streaming_writer_appends_row_groups_and_publishes_atomically(tmp_path: Path) -> None:
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    writer = StreamingDatasetWriter()
    session = writer.start(
        tmp_path / "datasets",
        labels,
        costs,
        DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123"),
        DatasetSizeBudget(max_dataset_bytes=10_000_000),
    )

    session.append(_shard(start, _result(start, labels, costs)))
    later = start + timedelta(minutes=1)
    session.append(_shard(later, _result(later, labels, costs)))
    artifact = session.finalize(
        coverage={"version": 1, "candidate_decisions": 2},
        source_manifest_path=_source_manifest(tmp_path),
    )

    assert artifact.root.exists()
    assert {item.name for item in artifact.root.iterdir()} == {
        "coverage.json",
        "dataset.parquet",
        "manifest.json",
        "omissions.jsonl",
        "source-manifest.json",
    }
    assert pq.ParquetFile(artifact.parquet_path).metadata.num_row_groups == 2
    assert artifact.manifest.schema_version == 4
    assert artifact.manifest.dataset_byte_size == sum(
        item.stat().st_size for item in artifact.root.iterdir()
    )
    assert not list((tmp_path / "datasets").glob(".dataset-staging-*"))


def test_preflight_reports_exact_disk_shortfall(tmp_path: Path) -> None:
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    writer = StreamingDatasetWriter(
        disk_usage=lambda _: SimpleNamespace(total=2_000, used=1_400, free=600)
    )
    session = writer.start(
        tmp_path,
        labels,
        costs,
        DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123"),
        DatasetSizeBudget(max_dataset_bytes=2_000),
    )

    with pytest.raises(DatasetDiskSpaceError) as captured:
        session.preflight(projected_bytes=1_000)

    assert captured.value.required_bytes == 1_000
    assert captured.value.available_bytes == 600
    assert captured.value.shortfall_bytes == 400
    session.abort()


def test_actual_write_over_budget_aborts_without_final_directory(tmp_path: Path) -> None:
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    session = StreamingDatasetWriter().start(
        tmp_path,
        labels,
        costs,
        DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123"),
        DatasetSizeBudget(max_dataset_bytes=1),
    )

    with pytest.raises(DatasetArtifactError, match="dataset_size_budget_exceeded"):
        session.append(
            _shard(
                datetime(2026, 1, 1, tzinfo=UTC),
                _result(datetime(2026, 1, 1, tzinfo=UTC), labels, costs),
            )
        )

    assert not list(tmp_path.glob(".dataset-staging-*"))
    assert not [item for item in tmp_path.iterdir() if item.is_dir()]


def test_size_projection_is_deterministic_and_never_below_written_bytes() -> None:
    projection = DatasetSizeEstimator().project(
        sampled_decisions=10,
        total_decisions=100,
        bytes_written=1_500,
        fixed_bytes=500,
    )

    assert projection.projected_total_bytes == 10_500
    assert projection.projected_total_bytes >= projection.bytes_written


def test_logical_identity_is_independent_of_shard_grouping(tmp_path: Path) -> None:
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    first = _result(start, labels, costs)
    second = _result(start + timedelta(minutes=1), labels, costs)
    lineage = DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123")
    budget = DatasetSizeBudget(max_dataset_bytes=10_000_000)
    source_manifest = _source_manifest(tmp_path)

    split_session = StreamingDatasetWriter().start(
        tmp_path / "split", labels, costs, lineage, budget
    )
    split_session.append(_shard(start, first))
    split_session.append(_shard(start + timedelta(minutes=1), second))
    split = split_session.finalize(
        coverage={"version": 1}, source_manifest_path=source_manifest
    )

    combined_result = DatasetBuildResult(
        examples=(*first.examples, *second.examples),
        omissions=(*first.omissions, *second.omissions),
        label_config=labels,
        cost_config=costs,
    )
    combined_session = StreamingDatasetWriter().start(
        tmp_path / "combined", labels, costs, lineage, budget
    )
    combined_session.append(
        MaterializedShard(
            decision_start=start,
            decision_end=start + timedelta(minutes=2),
            candidate_decision_count=2,
            result=combined_result,
        )
    )
    combined = combined_session.finalize(
        coverage={"version": 1}, source_manifest_path=source_manifest
    )

    assert split.manifest.dataset_id == combined.manifest.dataset_id
    assert split.manifest.logical_rows_sha256 == combined.manifest.logical_rows_sha256
    assert split.manifest.logical_omissions_sha256 == combined.manifest.logical_omissions_sha256


def test_finalize_refuses_existing_content_identity(tmp_path: Path) -> None:
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    writer = StreamingDatasetWriter()
    lineage = DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123")
    budget = DatasetSizeBudget(max_dataset_bytes=10_000_000)
    source = _source_manifest(tmp_path)

    first = writer.start(tmp_path / "datasets", labels, costs, lineage, budget)
    first.append(_shard(start, _result(start, labels, costs)))
    first.finalize(coverage={}, source_manifest_path=source)

    duplicate = writer.start(tmp_path / "datasets", labels, costs, lineage, budget)
    duplicate.append(_shard(start, _result(start, labels, costs)))
    with pytest.raises(DatasetArtifactError, match="dataset_artifact_exists"):
        duplicate.finalize(coverage={}, source_manifest_path=source)

    assert not list((tmp_path / "datasets").glob(".dataset-staging-*"))
