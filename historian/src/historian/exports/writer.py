"""Bounded, partitioned Parquet writer for finalized export rows."""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import shutil
import threading
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path, PurePosixPath
from uuid import UUID, uuid4

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from historian.domain.errors import DataInvariantError, ExportStorageUnavailableError
from historian.domain.exports import (
    CandleExportSelection,
    ExportSelection,
    FundingExportSelection,
    OpenInterestExportSelection,
    ResolvedExportSelection,
    StagedArtifact,
    StatisticsExportSelection,
)
from historian.exports.schemas import ExportSchema, ExportSchemaRegistry, membership_time

_LOWER_IDENTITY = re.compile(r"^[a-z0-9_]+$", re.ASCII)
_SYMBOL = re.compile(r"^[A-Z0-9]+$", re.ASCII)


@dataclass(frozen=True, slots=True)
class WriterLimits:
    arrow_batch_rows: int = 10_000
    row_group_rows: int = 50_000
    part_max_rows: int = 250_000
    min_free_bytes: int = 536_870_912
    min_free_ratio: float = 0.05

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or value <= 0
            for value in (self.arrow_batch_rows, self.row_group_rows, self.part_max_rows)
        ):
            raise ValueError("export_writer_limits_invalid")
        if not self.arrow_batch_rows <= self.row_group_rows <= self.part_max_rows:
            raise ValueError("export_writer_limits_not_monotonic")
        if type(self.min_free_bytes) is not int or self.min_free_bytes < 0:
            raise ValueError("export_writer_free_bytes_invalid")
        if not isinstance(self.min_free_ratio, (int, float)) or not 0 <= self.min_free_ratio <= 0.5:
            raise ValueError("export_writer_free_ratio_invalid")


@dataclass(slots=True)
class _Part:
    path: Path
    relative_path: str
    writer: pq.ParquetWriter
    schema: ExportSchema
    partition_values: dict[str, int | str]
    rows: int = 0
    minimum: datetime | None = None
    maximum: datetime | None = None
    buffer: list[dict[str, object]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)
    closed: bool = False


class PartitionedParquetWriter:
    def __init__(
        self,
        export_root: Path,
        schemas: ExportSchemaRegistry,
        limits: WriterLimits,
        *,
        disk_usage: Callable[[Path], shutil._ntuple_diskusage] = shutil.disk_usage,
    ) -> None:
        self._root = export_root
        self._schemas = schemas
        self._limits = limits
        self._disk_usage = disk_usage
        self._artifact_paths: dict[UUID, Path] = {}
        self.peak_buffered_rows = 0
        self.peak_part_rows = 0

    async def write_selection(
        self,
        export_id: UUID,
        selection: ResolvedExportSelection,
        rows: AsyncIterator[object],
    ) -> tuple[StagedArtifact, ...]:
        if not isinstance(export_id, UUID):
            raise DataInvariantError()
        staging = self._root / f"{export_id}.tmp"
        await asyncio.to_thread(staging.mkdir, parents=True, exist_ok=True)
        schema = self._schemas.for_selection(selection.selection)
        artifacts: list[StagedArtifact] = []
        part: _Part | None = None
        counters: dict[tuple[int, int], int] = {}
        previous: datetime | None = None
        try:
            async for row in rows:
                timestamp = membership_time(selection.selection, row)
                if previous is not None and timestamp < previous:
                    raise DataInvariantError({"reason": "export_rows_not_ordered"})
                previous = timestamp
                partition = (timestamp.year, timestamp.month)
                if (
                    part is None
                    or _part_partition(part) != partition
                    or part.rows + len(part.buffer) >= self._limits.part_max_rows
                ):
                    if part is not None:
                        artifacts.append(await self._finish_part(part, selection))
                        part = None
                    index = counters.get(partition, 0)
                    counters[partition] = index + 1
                    part = await self._open_part(
                        staging, selection.selection, schema, partition, index
                    )
                part.buffer.append(self._schemas.encode_row(selection, row))
                self.peak_buffered_rows = max(self.peak_buffered_rows, len(part.buffer))
                self.peak_part_rows = max(self.peak_part_rows, part.rows + len(part.buffer))
                if (
                    len(part.buffer) >= self._limits.arrow_batch_rows
                    or part.rows + len(part.buffer) >= self._limits.part_max_rows
                ):
                    await self._flush(part)
            if part is not None:
                artifacts.append(await self._finish_part(part, selection))
        except BaseException:
            if part is not None:
                await asyncio.to_thread(_close_part, part)
            raise
        return tuple(artifacts)

    async def verify_artifact(self, artifact: StagedArtifact) -> None:
        path = self._artifact_paths.get(artifact.id)
        if path is None:
            raise ExportStorageUnavailableError({"reason": "export_artifact_unknown"})
        await asyncio.to_thread(self._verify_path, path, artifact)

    async def _open_part(
        self,
        staging: Path,
        selection: ExportSelection,
        schema: ExportSchema,
        partition: tuple[int, int],
        index: int,
    ) -> _Part:
        await asyncio.to_thread(self._check_space, staging)
        relative_dir = (
            selection_relative_dir(selection)
            / f"year={partition[0]:04d}"
            / f"month={partition[1]:02d}"
        )
        relative = relative_dir / f"part-{index:05d}.parquet"
        path = staging.joinpath(*relative.parts)
        await asyncio.to_thread(path.parent.mkdir, parents=True, exist_ok=True)
        writer = await asyncio.to_thread(
            pq.ParquetWriter,
            path,
            schema.arrow,
            compression="zstd",
            version="2.6",
            use_dictionary=["exchange", "market_type", "symbol", "source"],
            write_statistics=True,
        )
        values: dict[str, int | str] = {
            "exchange": selection.instrument.exchange,
            "market_type": selection.instrument.market_type.value,
            "symbol": selection.instrument.symbol,
            "year": partition[0],
            "month": partition[1],
        }
        if isinstance(selection, CandleExportSelection):
            values["interval"] = selection.interval_seconds
        elif isinstance(selection, OpenInterestExportSelection):
            values["resolution"] = selection.resolution_seconds
        elif isinstance(selection, StatisticsExportSelection):
            values["duration"] = selection.duration_code.value
        return _Part(path, relative.as_posix(), writer, schema, values)

    async def _flush(self, part: _Part) -> None:
        if not part.buffer:
            return
        await asyncio.to_thread(self._check_space, part.path.parent)
        rows = part.buffer
        part.buffer = []
        table = await asyncio.to_thread(pa.Table.from_pylist, rows, schema=part.schema.arrow)
        await asyncio.to_thread(_write_table, part, table, self._limits.row_group_rows)
        times = [item[part.schema.membership_field] for item in rows]
        if any(not isinstance(value, datetime) for value in times):
            raise DataInvariantError()
        typed_times = [value for value in times if isinstance(value, datetime)]
        part.minimum = min(typed_times) if part.minimum is None else min(part.minimum, *typed_times)
        part.maximum = max(typed_times) if part.maximum is None else max(part.maximum, *typed_times)
        part.rows += len(rows)

    async def _finish_part(self, part: _Part, selection: ResolvedExportSelection) -> StagedArtifact:
        await self._flush(part)
        await asyncio.to_thread(_close_part, part)
        await asyncio.to_thread(_fsync_file, part.path)
        if part.rows <= 0 or part.minimum is None or part.maximum is None:
            raise DataInvariantError()
        artifact = await asyncio.to_thread(self._build_artifact, part, selection.selection)
        self._artifact_paths[artifact.id] = part.path
        return artifact

    def _build_artifact(self, part: _Part, selection: ExportSelection) -> StagedArtifact:
        if part.minimum is None or part.maximum is None:
            raise DataInvariantError()
        parquet = pq.ParquetFile(part.path)
        if not parquet.schema_arrow.equals(part.schema.arrow, check_metadata=True):
            raise ExportStorageUnavailableError({"reason": "export_schema_mismatch"})
        if parquet.metadata.num_rows != part.rows:
            raise ExportStorageUnavailableError({"reason": "export_row_count_mismatch"})
        identifier = uuid4()
        return StagedArtifact(
            id=identifier,
            data_type=selection.data_type,
            relative_path=part.relative_path,
            partition_values=dict(part.partition_values),
            byte_size=part.path.stat().st_size,
            row_count=part.rows,
            min_event_time=part.minimum,
            max_event_time=part.maximum,
            sha256=_sha256(part.path),
            schema_name=part.schema.name,
            schema_version=part.schema.version,
        )

    def _verify_path(self, path: Path, artifact: StagedArtifact) -> None:
        if path.is_symlink() or not path.is_file():
            raise ExportStorageUnavailableError({"reason": "export_artifact_invalid"})
        if path.stat().st_size != artifact.byte_size or _sha256(path) != artifact.sha256:
            raise ExportStorageUnavailableError({"reason": "export_artifact_hash_mismatch"})
        parquet = pq.ParquetFile(path)
        if parquet.metadata.num_rows != artifact.row_count:
            raise ExportStorageUnavailableError({"reason": "export_row_count_mismatch"})

    def _check_space(self, path: Path) -> None:
        usage = self._disk_usage(path)
        floor = max(self._limits.min_free_bytes, int(usage.total * self._limits.min_free_ratio))
        if usage.free < floor:
            raise ExportStorageUnavailableError({"reason": "export_disk_pressure"})


def selection_relative_dir(selection: ExportSelection) -> PurePosixPath:
    key = selection.instrument
    _safe_component(key.exchange, _LOWER_IDENTITY)
    _safe_component(key.market_type.value, _LOWER_IDENTITY)
    _safe_component(key.symbol, _SYMBOL)
    base = (
        PurePosixPath(selection.data_type.value)
        / f"exchange={key.exchange}"
        / f"market_type={key.market_type.value}"
        / f"symbol={key.symbol}"
    )
    if isinstance(selection, CandleExportSelection):
        return base / f"interval={selection.interval_seconds}"
    if isinstance(selection, FundingExportSelection):
        return base
    if isinstance(selection, OpenInterestExportSelection):
        return base / f"resolution={selection.resolution_seconds}"
    if isinstance(selection, StatisticsExportSelection):
        return base / f"duration={selection.duration_code.value}"
    raise DataInvariantError()


def _safe_component(value: str, pattern: re.Pattern[str]) -> None:
    if not isinstance(value, str) or pattern.fullmatch(value) is None:
        raise ExportStorageUnavailableError({"reason": "export_path_invalid"})
    if any(item in value for item in ("/", "\\", "..", "\x00", ":")):
        raise ExportStorageUnavailableError({"reason": "export_path_invalid"})


def _part_partition(part: _Part) -> tuple[int, int]:
    return int(part.partition_values["year"]), int(part.partition_values["month"])


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def _fsync_file(path: Path) -> None:
    with path.open("rb+") as handle:
        os.fsync(handle.fileno())


def _write_table(part: _Part, table: pa.Table, row_group_rows: int) -> None:
    with part.lock:
        if part.closed:
            raise ExportStorageUnavailableError({"reason": "export_writer_closed"})
        part.writer.write_table(table, row_group_rows)


def _close_part(part: _Part) -> None:
    with part.lock:
        if part.closed:
            return
        part.writer.close()
        part.closed = True
