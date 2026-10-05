from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

from predict_engine.data.historian_export import HistorianExportSpec, HistorianExportVerifier
from predict_engine.datasets.artifacts import DatasetArtifactError
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.coverage import CoverageReport
from predict_engine.datasets.materialization import MaterializedShard
from predict_engine.datasets.preparation import DatasetPreparationService
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.datasets.shards import DecisionShard
from predict_engine.datasets.streaming_artifacts import DatasetSizeEstimator
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.historian_export import write_historian_export
from tests.support.phase3 import BTC, bars, observed_variant


def _result(decision: datetime):  # type: ignore[no-untyped-def]
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    return DatasetBuilder(labels, costs).build(
        (observed_variant(decision),),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(decision, 6))},
    )


@pytest.mark.parametrize("reject_projection", [False, True])
def test_service_runs_first_shard_projection_before_remaining_shards(
    tmp_path: Path,
    reject_projection: bool,
) -> None:
    source_root = tmp_path / "source"
    write_historian_export(source_root)
    export = HistorianExportVerifier().verify(HistorianExportSpec(root=source_root))
    events: list[str] = []
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    shards = tuple(
        DecisionShard(
            decision_start=decision + timedelta(minutes=index),
            decision_end=decision + timedelta(minutes=index + 1),
            load_start=decision - timedelta(minutes=60),
            load_end=decision + timedelta(minutes=62),
        )
        for index in range(2)
    )
    result = _result(decision)

    class Verifier:
        def verify(self, spec):  # type: ignore[no-untyped-def]
            events.append("verify")
            return export

    class Source:
        def iter_batches(self, export_value, window, *, batch_rows):  # type: ignore[no-untyped-def]
            events.append("read")
            return iter(())

    class Materializer:
        def materialize(self, batches, shard, config):  # type: ignore[no-untyped-def]
            events.append("materialize")
            return MaterializedShard(
                decision_start=shard.decision_start,
                decision_end=shard.decision_end,
                candidate_decision_count=1,
                result=result,
            )

    class Session:
        bytes_written = 1_000

        def append(self, shard):  # type: ignore[no-untyped-def]
            events.append("append")

        def preflight(self, projected_bytes):  # type: ignore[no-untyped-def]
            events.append("preflight")
            assert projected_bytes == len(export.manifest_bytes) + 2_000
            if reject_projection and projected_bytes > len(export.manifest_bytes) + 1_500:
                raise DatasetArtifactError("dataset_size_limit_exceeded")

        def finalize(self, *, coverage, source_manifest_path, source_manifest_bytes):  # type: ignore[no-untyped-def]
            events.append("finalize")
            manifest = SimpleNamespace(
                dataset_id="dataset-1",
                dataset_byte_size=2_000,
                row_count=2,
                omitted_count=0,
                coverage_sha256="c" * 64,
                available_bytes_after_publish=10_000,
            )
            return SimpleNamespace(root=tmp_path / "dataset-1", manifest=manifest)

        def abort(self):  # type: ignore[no-untyped-def]
            events.append("abort")

    class Writer:
        def start(self, *args):  # type: ignore[no-untyped-def]
            events.append("start")
            return Session()

    class Estimator:
        def project(self, **kwargs):  # type: ignore[no-untyped-def]
            events.append("project")
            return DatasetSizeEstimator().project(**kwargs)

    class Coverage:
        def observe_verified_export(self, value):  # type: ignore[no-untyped-def]
            events.append("coverage_export")

        def observe_batch(self, value):  # type: ignore[no-untyped-def]
            events.append("coverage_batch")

        def observe_feature(self, value):  # type: ignore[no-untyped-def]
            pass

        def observe_shard(self, value):  # type: ignore[no-untyped-def]
            events.append("coverage_shard")

        def finalize(self):  # type: ignore[no-untyped-def]
            return CoverageReport(candidate_decision_count=2)

    service = DatasetPreparationService(
        verifier=Verifier(),
        source=Source(),
        materializer=Materializer(),
        writer=Writer(),
        estimator=Estimator(),
        coverage_factory=Coverage,
        shard_planner=lambda *_: shards,
    )

    def prepare():  # type: ignore[no-untyped-def]
        return service.prepare(
            source_root,
            tmp_path / "output",
            DatasetPreparationConfig.canonical().model_copy(
                update={"labels": LabelConfig(horizons_minutes=(5,))}
            ),
            code_revision="abc123",
        )

    if reject_projection:
        with pytest.raises(DatasetArtifactError, match="dataset_size_limit_exceeded"):
            prepare()
        assert events[-1] == "abort"
        assert events.count("read") == 1
        assert "finalize" not in events
        return

    receipt = prepare()

    assert events.index("verify") < events.index("read")
    assert events.index("append") < events.index("project") < events.index("preflight")
    assert events.index("preflight") < events.index("finalize")
    assert events.count("read") == 2
    assert receipt.dataset_id == "dataset-1"
    assert receipt.source_export_id == UUID("11111111-1111-1111-1111-111111111111")


def test_service_aborts_writer_on_processing_error(tmp_path: Path) -> None:
    source_root = tmp_path / "source"
    write_historian_export(source_root)
    export = HistorianExportVerifier().verify(HistorianExportSpec(root=source_root))
    events: list[str] = []
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    shard = DecisionShard(
        decision,
        decision + timedelta(minutes=1),
        decision - timedelta(minutes=60),
        decision + timedelta(minutes=62),
    )

    session = SimpleNamespace(
        abort=lambda: events.append("abort"),
        bytes_written=0,
    )
    service = DatasetPreparationService(
        verifier=SimpleNamespace(verify=lambda _: export),
        source=SimpleNamespace(iter_batches=lambda *args, **kwargs: iter(())),
        materializer=SimpleNamespace(
            materialize=lambda *args: (_ for _ in ()).throw(RuntimeError("boom"))
        ),
        writer=SimpleNamespace(start=lambda *args: session),
        shard_planner=lambda *_: (shard,),
    )

    with pytest.raises(RuntimeError, match="boom"):
        service.prepare(
            source_root,
            tmp_path / "output",
            DatasetPreparationConfig.canonical(),
            code_revision="abc123",
        )

    assert events == ["abort"]
