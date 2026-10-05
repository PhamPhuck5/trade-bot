from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from typing import Protocol
from uuid import UUID

from pydantic import Field

from predict_engine.data import MarketDataBatch
from predict_engine.data.contracts import FrozenModel
from predict_engine.data.historian_export import (
    HistorianExportSpec,
    HistorianExportVerifier,
    VerifiedHistorianExport,
)
from predict_engine.data.sources import HistorianExportSource, SourceWindow
from predict_engine.datasets.artifacts import DatasetArtifact, DatasetLineage
from predict_engine.datasets.coverage import CoverageAccumulator, CoverageReport
from predict_engine.datasets.materialization import MaterializedShard, ShardMaterializer
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.datasets.shards import DecisionShard, plan_decision_shards
from predict_engine.datasets.streaming_artifacts import (
    DatasetSizeBudget,
    DatasetSizeEstimator,
    DatasetSizeProjection,
    StreamingDatasetWriter,
)
from predict_engine.features.contracts import FeatureRow
from predict_engine.labels.contracts import CostModelConfig, LabelConfig


class DatasetPreparationReceipt(FrozenModel):
    dataset_id: str = Field(min_length=1)
    dataset_path: Path
    dataset_byte_size: int = Field(ge=0)
    source_export_id: UUID
    source_manifest_sha256: str
    row_count: int = Field(ge=0)
    omitted_count: int = Field(ge=0)
    coverage_sha256: str
    available_bytes_after_publish: int = Field(ge=0)
    candidate_decision_count: int = Field(ge=0)
    variant_count: int = Field(ge=0)


class _Verifier(Protocol):
    def verify(self, spec: HistorianExportSpec) -> VerifiedHistorianExport: ...


class _Source(Protocol):
    def iter_batches(
        self,
        export: VerifiedHistorianExport,
        window: SourceWindow,
        *,
        batch_rows: int,
    ) -> Iterator[MarketDataBatch]: ...


class _Materializer(Protocol):
    def materialize(
        self,
        batches: tuple[MarketDataBatch, ...],
        shard: DecisionShard,
        config: DatasetPreparationConfig,
    ) -> MaterializedShard: ...


class _Session(Protocol):
    @property
    def bytes_written(self) -> int: ...

    def append(self, shard: MaterializedShard) -> None: ...

    def preflight(self, projected_bytes: int) -> None: ...

    def finalize(
        self,
        *,
        coverage: CoverageReport,
        source_manifest_path: Path,
        source_manifest_bytes: bytes,
    ) -> DatasetArtifact: ...

    def abort(self) -> None: ...


class _Writer(Protocol):
    def start(
        self,
        output_root: Path,
        labels: LabelConfig,
        costs: CostModelConfig,
        lineage: DatasetLineage,
        budget: DatasetSizeBudget,
    ) -> _Session: ...


class _Estimator(Protocol):
    def project(
        self,
        *,
        sampled_decisions: int,
        total_decisions: int,
        bytes_written: int,
        fixed_bytes: int,
    ) -> DatasetSizeProjection: ...


class _Coverage(Protocol):
    def observe_verified_export(self, export: VerifiedHistorianExport) -> None: ...

    def observe_batch(self, batch: MarketDataBatch) -> None: ...

    def observe_feature(self, feature: FeatureRow) -> None: ...

    def observe_shard(self, shard: MaterializedShard) -> None: ...

    def finalize(self) -> CoverageReport: ...


ShardPlanner = Callable[
    [DatasetPreparationConfig, datetime, datetime],
    tuple[DecisionShard, ...],
]


class DatasetPreparationService:
    def __init__(
        self,
        *,
        verifier: _Verifier | None = None,
        source: _Source | None = None,
        materializer: _Materializer | None = None,
        writer: _Writer | None = None,
        estimator: _Estimator | None = None,
        coverage_factory: Callable[[], _Coverage] = CoverageAccumulator,
        shard_planner: ShardPlanner = plan_decision_shards,
    ) -> None:
        self.verifier: _Verifier = verifier or HistorianExportVerifier()
        self.source: _Source = source or HistorianExportSource()
        self.materializer: _Materializer = materializer or ShardMaterializer()
        self.writer: _Writer = writer or StreamingDatasetWriter()
        self.estimator: _Estimator = estimator or DatasetSizeEstimator()
        self.coverage_factory = coverage_factory
        self.shard_planner = shard_planner

    def prepare(
        self,
        source_root: Path,
        output_root: Path,
        config: DatasetPreparationConfig,
        *,
        code_revision: str,
    ) -> DatasetPreparationReceipt:
        export = self.verifier.verify(HistorianExportSpec(root=source_root))
        shards = self.shard_planner(config, export.request_start, export.request_end)
        coverage = self.coverage_factory()
        coverage.observe_verified_export(export)
        session = self.writer.start(
            output_root,
            config.labels,
            config.costs,
            DatasetLineage(
                source_snapshot_id=export.source_snapshot_id,
                code_revision=code_revision,
                missingness_scenario_set_version=config.scenario_set_version,
                target_instruments=tuple(
                    ":".join(
                        (item.exchange, item.market_type.value, item.symbol)
                    )
                    for item in config.target_instruments
                ),
                context_instruments=tuple(
                    ":".join(
                        (item.exchange, item.market_type.value, item.symbol)
                    )
                    for item in config.context_instruments
                ),
                source_artifact_checksums={
                    str(item.artifact_id): item.sha256 for item in export.artifacts
                },
            ),
            DatasetSizeBudget(max_dataset_bytes=config.max_dataset_bytes),
        )
        total_decisions = sum(
            int((item.decision_end - item.decision_start).total_seconds() // 60)
            * len(config.target_instruments)
            for item in shards
        )
        try:
            for index, shard in enumerate(shards):
                batches = tuple(
                    self.source.iter_batches(
                        export,
                        SourceWindow(start=shard.load_start, end=shard.load_end),
                        batch_rows=config.source_batch_rows,
                    )
                )
                for batch in batches:
                    coverage.observe_batch(batch)
                materialized = self.materializer.materialize(batches, shard, config)
                self._observe_features(coverage, materialized)
                coverage.observe_shard(materialized)
                session.append(materialized)
                if index == 0:
                    projection = self.estimator.project(
                        sampled_decisions=materialized.candidate_decision_count,
                        total_decisions=total_decisions,
                        # The estimator expects fixed bytes included in its sample.
                        # The pinned source manifest is written only at finalize.
                        bytes_written=session.bytes_written + len(export.manifest_bytes),
                        fixed_bytes=len(export.manifest_bytes),
                    )
                    session.preflight(projection.projected_total_bytes)
            report = coverage.finalize()
            artifact = session.finalize(
                coverage=report,
                source_manifest_path=export.manifest_path,
                source_manifest_bytes=export.manifest_bytes,
            )
        except Exception:
            session.abort()
            raise
        manifest = artifact.manifest
        if (
            manifest.dataset_byte_size is None
            or manifest.coverage_sha256 is None
            or manifest.available_bytes_after_publish is None
        ):
            raise ValueError("dataset_v4_receipt_fields_missing")
        return DatasetPreparationReceipt(
            dataset_id=manifest.dataset_id,
            dataset_path=artifact.root,
            dataset_byte_size=manifest.dataset_byte_size,
            source_export_id=export.export_id,
            source_manifest_sha256=export.manifest_sha256,
            row_count=manifest.row_count,
            omitted_count=manifest.omitted_count,
            coverage_sha256=manifest.coverage_sha256,
            available_bytes_after_publish=manifest.available_bytes_after_publish,
            candidate_decision_count=report.candidate_decision_count,
            variant_count=report.variant_count,
        )

    @staticmethod
    def _observe_features(coverage: _Coverage, shard: MaterializedShard) -> None:
        seen: set[tuple[str, datetime, str]] = set()
        for example in shard.result.examples:
            key = (
                example.feature.instrument.model_dump_json(),
                example.feature.as_of,
                example.feature_variant_id,
            )
            if key in seen:
                continue
            seen.add(key)
            coverage.observe_feature(example.feature)
