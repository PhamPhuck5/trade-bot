from __future__ import annotations

import errno
import shutil
from collections import Counter
from collections.abc import Callable, Mapping
from datetime import datetime
from hashlib import sha256
from math import ceil
from os import replace
from pathlib import Path
from tempfile import mkdtemp
from typing import Any, BinaryIO, NoReturn, Protocol

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from pydantic import BaseModel, Field

from predict_engine.data.contracts import FrozenModel
from predict_engine.datasets.artifacts import (
    DatasetArtifact,
    DatasetArtifactError,
    DatasetLineage,
    DatasetManifest,
    _arrow_schema,
    _instrument_name,
    _json_bytes,
    _sha256,
    flatten_example,
)
from predict_engine.datasets.contracts import DatasetExample, OmittedExample
from predict_engine.datasets.coverage import CoverageReport
from predict_engine.datasets.materialization import MaterializedShard
from predict_engine.labels.contracts import CostModelConfig, LabelConfig

_ROW_GROUP_ROWS = 4096


class _DiskUsage(Protocol):
    @property
    def free(self) -> int: ...


def _default_disk_usage(path: Path) -> _DiskUsage:
    return shutil.disk_usage(path)


class DatasetSizeBudget(FrozenModel):
    max_dataset_bytes: int = Field(default=26_843_545_600, gt=0)


class DatasetSizeProjection(FrozenModel):
    sampled_decisions: int = Field(ge=0)
    total_decisions: int = Field(ge=0)
    bytes_written: int = Field(ge=0)
    projected_total_bytes: int = Field(ge=0)


class DatasetSizeEstimator:
    def project(
        self,
        *,
        sampled_decisions: int,
        total_decisions: int,
        bytes_written: int,
        fixed_bytes: int,
    ) -> DatasetSizeProjection:
        if sampled_decisions < 0 or total_decisions < sampled_decisions:
            raise ValueError("dataset_size_projection_decisions_invalid")
        if bytes_written < 0 or fixed_bytes < 0:
            raise ValueError("dataset_size_projection_bytes_invalid")
        if sampled_decisions == 0:
            projected = max(bytes_written, fixed_bytes)
            if total_decisions > 0:
                raise ValueError("dataset_size_projection_sample_required")
        else:
            sampled_variable = max(0, bytes_written - fixed_bytes)
            projected = fixed_bytes + ceil(sampled_variable * total_decisions / sampled_decisions)
            projected = max(projected, bytes_written)
        return DatasetSizeProjection(
            sampled_decisions=sampled_decisions,
            total_decisions=total_decisions,
            bytes_written=bytes_written,
            projected_total_bytes=projected,
        )


class DatasetDiskSpaceError(DatasetArtifactError):
    def __init__(self, required_bytes: int, available_bytes: int) -> None:
        super().__init__("dataset_disk_space_insufficient")
        self.required_bytes = required_bytes
        self.available_bytes = available_bytes
        self.shortfall_bytes = max(0, required_bytes - available_bytes)


def _directory_size(root: Path) -> int:
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def _jsonable(value: object) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if isinstance(value, Mapping):
        return dict(value)
    raise TypeError("coverage_report_must_be_model_or_mapping")


class StreamingDatasetWriter:
    def __init__(
        self,
        *,
        disk_usage: Callable[[Path], _DiskUsage] | None = None,
    ) -> None:
        self._disk_usage = disk_usage or _default_disk_usage

    def start(
        self,
        output_root: Path,
        labels: LabelConfig,
        costs: CostModelConfig,
        lineage: DatasetLineage,
        budget: DatasetSizeBudget,
    ) -> DatasetWriteSession:
        output_root.mkdir(parents=True, exist_ok=True)
        staging = Path(mkdtemp(prefix=".dataset-staging-", dir=output_root))
        return DatasetWriteSession(
            output_root=output_root,
            staging=staging,
            labels=labels,
            costs=costs,
            lineage=lineage,
            budget=budget,
            disk_usage=self._disk_usage,
        )


class DatasetWriteSession:
    def __init__(
        self,
        *,
        output_root: Path,
        staging: Path,
        labels: LabelConfig,
        costs: CostModelConfig,
        lineage: DatasetLineage,
        budget: DatasetSizeBudget,
        disk_usage: Callable[[Path], _DiskUsage],
    ) -> None:
        self.output_root = output_root
        self.staging = staging
        self.labels = labels
        self.costs = costs
        self.lineage = lineage
        self.budget = budget
        self._disk_usage = disk_usage
        self._parquet_path = staging / "dataset.parquet"
        self._omissions_path = staging / "omissions.jsonl"
        self._coverage_path = staging / "coverage.json"
        self._source_manifest_path = staging / "source-manifest.json"
        self._manifest_path = staging / "manifest.json"
        self._omissions_stream: BinaryIO = self._omissions_path.open("wb")
        self._parquet_writer: pq.ParquetWriter | None = None
        self._schema: pa.Schema | None = None
        self._columns: tuple[str, ...] | None = None
        self._row_digest = sha256()
        self._omission_digest = sha256()
        self._row_count = 0
        self._omitted_count = 0
        self._candidate_decisions = 0
        self._feature_version: str | None = None
        self._decision_times: list[datetime] = []
        self._variant_counts: Counter[str] = Counter()
        self._gap_counts: Counter[str] = Counter()
        self._joint_counts: Counter[str] = Counter()
        self._scenario_ids: set[str] = set()
        self._instruments: set[str] = set()
        self._available_at_preflight: int | None = None
        self._closed = False

    @property
    def bytes_written(self) -> int:
        return 0 if not self.staging.exists() else _directory_size(self.staging)

    def preflight(self, projected_bytes: int) -> None:
        self._ensure_open()
        if projected_bytes > self.budget.max_dataset_bytes:
            raise DatasetArtifactError("dataset_size_budget_exceeded")
        available = self._disk_usage(self.output_root).free
        self._available_at_preflight = available
        remaining = max(0, projected_bytes - self.bytes_written)
        if remaining > available:
            raise DatasetDiskSpaceError(remaining, available)

    def append(self, shard: MaterializedShard) -> None:
        self._ensure_open()
        result = shard.result
        if result.label_config != self.labels:
            self.abort()
            raise DatasetArtifactError("dataset_label_config_mismatch")
        if result.cost_config != self.costs:
            self.abort()
            raise DatasetArtifactError("dataset_cost_config_mismatch")
        try:
            self._append_examples(result.examples)
            self._append_omissions(result.omissions)
            self._candidate_decisions += shard.candidate_decision_count
            if _directory_size(self.staging) > self.budget.max_dataset_bytes:
                raise DatasetArtifactError("dataset_size_budget_exceeded")
        except Exception as error:
            self._fail(error)

    def _append_examples(self, examples: tuple[DatasetExample, ...]) -> None:
        for offset in range(0, len(examples), _ROW_GROUP_ROWS):
            self._append_row_group(examples[offset : offset + _ROW_GROUP_ROWS])
            self._check_budget()

    def _append_row_group(self, examples: tuple[DatasetExample, ...]) -> None:
        if not examples:
            return
        rows = [flatten_example(item) for item in examples]
        columns = tuple(rows[0])
        if any(tuple(row) != columns for row in rows):
            raise DatasetArtifactError("dataset_feature_schema_mixed")
        if self._columns is None:
            self._columns = columns
            self._schema = _arrow_schema(rows[0])
            self._parquet_writer = pq.ParquetWriter(
                self._parquet_path,
                self._schema,
                compression="zstd",
            )
        elif columns != self._columns:
            raise DatasetArtifactError("dataset_feature_schema_mixed")
        assert self._schema is not None
        assert self._parquet_writer is not None
        self._parquet_writer.write_table(pa.Table.from_pylist(rows, schema=self._schema))
        for item, row in zip(examples, rows, strict=True):
            feature_version = item.feature.feature_set_version
            if self._feature_version is None:
                self._feature_version = feature_version
            elif feature_version != self._feature_version:
                raise DatasetArtifactError("dataset_feature_schema_mixed")
            self._row_digest.update(_json_bytes(row) + b"\n")
            self._row_count += 1
            self._decision_times.append(item.feature.as_of)
            self._variant_counts[str(item.variant_kind)] += 1
            self._gap_counts[str(item.feature.gap_profile)] += 1
            self._joint_counts[
                ";".join(
                    (
                        f"horizon={item.targets.horizon_minutes}",
                        f"quality={item.feature.quality_tier}",
                        f"gap={item.feature.gap_profile}",
                        f"variant={item.variant_kind}",
                    )
                )
            ] += 1
            if item.missingness_scenario_id is not None:
                self._scenario_ids.add(item.missingness_scenario_id)
            self._instruments.add(_instrument_name(item))

    def _append_omissions(self, omissions: tuple[OmittedExample, ...]) -> None:
        for index, item in enumerate(omissions, start=1):
            encoded = _json_bytes(item.model_dump(mode="json")) + b"\n"
            self._omissions_stream.write(encoded)
            self._omission_digest.update(encoded)
            self._omitted_count += 1
            if index % _ROW_GROUP_ROWS == 0:
                self._omissions_stream.flush()
                self._check_budget()
        self._omissions_stream.flush()
        self._check_budget()

    def _check_budget(self) -> None:
        if self.bytes_written > self.budget.max_dataset_bytes:
            raise DatasetArtifactError("dataset_size_budget_exceeded")

    def _fail(self, error: Exception) -> NoReturn:
        available = self._disk_usage(self.output_root).free
        self.abort()
        if isinstance(error, OSError) and (
            error.errno == errno.ENOSPC or getattr(error, "winerror", None) == 112
        ):
            # The failed compressed write has unknown length: report a lower
            # bound, not an invented exact estimate of the missing bytes.
            raise DatasetDiskSpaceError(available + 1, available) from error
        raise error

    def finalize(
        self,
        *,
        coverage: CoverageReport | Mapping[str, object],
        source_manifest_path: Path,
        source_manifest_bytes: bytes | None = None,
    ) -> DatasetArtifact:
        self._ensure_open()
        try:
            self._close_streams()
            if self._row_count == 0 or self._feature_version is None or self._columns is None:
                raise DatasetArtifactError("dataset_has_no_examples")
            self._coverage_path.write_bytes(_json_bytes(_jsonable(coverage)) + b"\n")
            self._source_manifest_path.write_bytes(
                source_manifest_path.read_bytes()
                if source_manifest_bytes is None
                else source_manifest_bytes
            )
            logical_rows = self._row_digest.hexdigest()
            logical_omissions = self._omission_digest.hexdigest()
            label_digest = sha256(_json_bytes(self.labels.model_dump(mode="json"))).hexdigest()
            cost_digest = sha256(_json_bytes(self.costs.model_dump(mode="json"))).hexdigest()
            identity = {
                "source_snapshot_id": self.lineage.source_snapshot_id,
                "code_revision": self.lineage.code_revision,
                "missingness_scenario_set_version": (self.lineage.missingness_scenario_set_version),
                "target_instruments": self.lineage.target_instruments,
                "context_instruments": self.lineage.context_instruments,
                "source_artifact_checksums": self.lineage.source_artifact_checksums,
                "feature_set_version": self._feature_version,
                "label_config": self.labels.model_dump(mode="json"),
                "cost_config": self.costs.model_dump(mode="json"),
                "logical_rows_sha256": logical_rows,
                "logical_omissions_sha256": logical_omissions,
            }
            dataset_id = sha256(_json_bytes(identity)).hexdigest()[:24]
            target = self.output_root / dataset_id
            if target.exists():
                raise DatasetArtifactError("dataset_artifact_exists")
            available_after = self._disk_usage(self.output_root).free
            component_sizes = self._component_sizes()
            manifest = DatasetManifest(
                schema_version=4,
                dataset_id=dataset_id,
                source_snapshot_id=self.lineage.source_snapshot_id,
                code_revision=self.lineage.code_revision,
                missingness_scenario_set_version=(self.lineage.missingness_scenario_set_version),
                feature_set_version=self._feature_version,
                label_set_version=self.labels.version,
                decision_policy_version=self.labels.decision_policy_version,
                cost_model_version=self.costs.version,
                execution_proxy=str(self.labels.execution_proxy),
                horizons_minutes=self.labels.horizons_minutes,
                effective_lookahead_minutes=self.labels.effective_lookahead_minutes,
                row_count=self._row_count,
                omitted_count=self._omitted_count,
                variant_kind_counts=dict(sorted(self._variant_counts.items())),
                gap_profile_counts=dict(sorted(self._gap_counts.items())),
                joint_distribution_counts=dict(sorted(self._joint_counts.items())),
                scenario_ids=tuple(sorted(self._scenario_ids)),
                instruments=tuple(sorted(self._instruments)),
                decision_start=min(self._decision_times),
                decision_end=max(self._decision_times),
                label_config_sha256=label_digest,
                cost_config_sha256=cost_digest,
                logical_rows_sha256=logical_rows,
                logical_omissions_sha256=logical_omissions,
                parquet_sha256=_sha256(self._parquet_path),
                omissions_file_sha256=_sha256(self._omissions_path),
                columns=self._columns,
                dataset_byte_size=0,
                component_byte_sizes=component_sizes,
                coverage_sha256=_sha256(self._coverage_path),
                source_manifest_sha256=_sha256(self._source_manifest_path),
                compression="zstd",
                max_dataset_bytes=self.budget.max_dataset_bytes,
                available_bytes_at_preflight=self._available_at_preflight,
                available_bytes_after_publish=available_after,
                target_instruments=self.lineage.target_instruments,
                context_instruments=self.lineage.context_instruments,
                source_artifact_checksums=self.lineage.source_artifact_checksums,
            )
            manifest = self._write_stable_manifest(manifest)
            if manifest.dataset_byte_size is None:
                raise AssertionError("streaming_manifest_size_missing")
            if manifest.dataset_byte_size > self.budget.max_dataset_bytes:
                raise DatasetArtifactError("dataset_size_budget_exceeded")
            replace(self.staging, target)
            self._closed = True
            return DatasetArtifact(
                root=target,
                parquet_path=target / "dataset.parquet",
                omissions_path=target / "omissions.jsonl",
                manifest_path=target / "manifest.json",
                manifest=manifest,
                coverage_path=target / "coverage.json",
                source_manifest_path=target / "source-manifest.json",
            )
        except Exception as error:
            self._fail(error)

    def _component_sizes(self) -> dict[str, int]:
        return {
            path.name: path.stat().st_size
            for path in (
                self._parquet_path,
                self._omissions_path,
                self._coverage_path,
                self._source_manifest_path,
            )
        }

    def _write_stable_manifest(self, manifest: DatasetManifest) -> DatasetManifest:
        current = manifest
        for _ in range(10):
            self._manifest_path.write_bytes(_json_bytes(current.model_dump(mode="json")) + b"\n")
            manifest_size = self._manifest_path.stat().st_size
            components = {**self._component_sizes(), "manifest.json": manifest_size}
            total = sum(components.values())
            updated = current.model_copy(
                update={
                    "dataset_byte_size": total,
                    "component_byte_sizes": components,
                }
            )
            if updated == current:
                return current
            current = updated
        raise DatasetArtifactError("dataset_manifest_size_unstable")

    def abort(self) -> None:
        if self._closed:
            return
        try:
            self._close_streams()
        except OSError:
            pass
        finally:
            shutil.rmtree(self.staging, ignore_errors=True)
            self._closed = True

    def _close_streams(self) -> None:
        if self._parquet_writer is not None:
            writer = self._parquet_writer
            self._parquet_writer = None
            try:
                writer.close()
            finally:
                self._omissions_stream.close()
        elif not self._omissions_stream.closed:
            self._omissions_stream.close()

    def _ensure_open(self) -> None:
        if self._closed:
            raise DatasetArtifactError("dataset_write_session_closed")
