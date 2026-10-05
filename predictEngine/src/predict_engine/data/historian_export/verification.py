from __future__ import annotations

import json
import stat
from hashlib import sha256
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from pydantic import ValidationError

from predict_engine.data.contracts import DataKind
from predict_engine.data.errors import SourceContractError
from predict_engine.data.historian_export.contracts import (
    ArtifactDocument,
    HistorianExportManifest,
    HistorianExportSpec,
    HistorianSelection,
    SchemaDocument,
    VerifiedArtifact,
    VerifiedHistorianExport,
    selection_key,
)

_DATA_KINDS = {
    "candles": DataKind.CANDLE,
    "funding": DataKind.FUNDING,
    "open_interest": DataKind.OPEN_INTEREST,
    "market_statistics": DataKind.MARKET_STATISTICS,
}
_SUPPORTED_SELECTIONS: dict[str, dict[str, set[object]]] = {
    "candles": {"interval_seconds": {60}},
    "funding": {},
    "open_interest": {"resolution_seconds": {60, 300}},
    "market_statistics": {
        "duration_code": {"PT1M"},
        "feature_schema_version": {1},
    },
}


def _canonical_json_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _stream_sha256(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _raw_selection_identity(selection: dict[str, Any]) -> str:
    return _canonical_json_bytes(selection).decode("utf-8")


def _validate_raw_selections(document: Any) -> None:
    if not isinstance(document, dict):
        raise SourceContractError("historian_manifest_invalid")
    request = document.get("request")
    if not isinstance(request, dict):
        raise SourceContractError("historian_manifest_invalid")
    selections = request.get("selections")
    if not isinstance(selections, list):
        raise SourceContractError("historian_manifest_invalid")

    identities: set[str] = set()
    for value in selections:
        if not isinstance(value, dict):
            raise SourceContractError("historian_selection_unsupported")
        data_type = value.get("data_type")
        if not isinstance(data_type, str):
            raise SourceContractError("historian_selection_unsupported")
        constraints = _SUPPORTED_SELECTIONS.get(data_type)
        if constraints is None:
            raise SourceContractError("historian_selection_unsupported")
        if any(value.get(field) not in accepted for field, accepted in constraints.items()):
            raise SourceContractError("historian_selection_unsupported")
        identity = _raw_selection_identity(value)
        if identity in identities:
            raise SourceContractError("historian_selection_duplicate")
        identities.add(identity)


def _safe_artifact_path(root: Path, relative_path: str) -> Path:
    pure = PurePosixPath(relative_path)
    if (
        not relative_path
        or "\\" in relative_path
        or PureWindowsPath(relative_path).is_absolute()
        or pure.is_absolute()
        or any(part in {"", ".", ".."} for part in pure.parts)
    ):
        raise SourceContractError("historian_artifact_path_invalid")

    candidate = root.joinpath(*pure.parts)
    current = root
    for part in pure.parts:
        current = current / part
        if current.is_symlink():
            raise SourceContractError("historian_artifact_path_invalid")
    resolved = candidate.resolve(strict=False)
    if not resolved.is_relative_to(root):
        raise SourceContractError("historian_artifact_path_invalid")
    return resolved


def _expected_metadata(schema: SchemaDocument) -> dict[bytes, bytes]:
    return {
        b"historian.schema": schema.name.encode(),
        b"historian.schema_version": str(schema.version).encode(),
        b"historian.membership_field": schema.membership_field.encode(),
        b"historian.timezone": b"UTC",
        b"historian.decimal_encoding": b"arrow_decimal",
    }


def _schema_matches(actual: pa.Schema, expected: SchemaDocument) -> bool:
    actual_fields = tuple(
        (field.name, str(field.type), field.nullable)
        for field in actual
    )
    expected_fields = tuple(
        (field.name, field.arrow_type, field.nullable)
        for field in expected.fields
    )
    return actual_fields == expected_fields and actual.metadata == _expected_metadata(expected)


def _artifact_selection_map(
    manifest: HistorianExportManifest,
) -> dict[object, HistorianSelection]:
    requested = {selection_key(selection) for selection in manifest.request.selections}
    summarized = [selection_key(summary.selection) for summary in manifest.selections]
    if len(summarized) != len(requested) or set(summarized) != requested:
        raise SourceContractError("historian_selection_summary_mismatch")
    linked: dict[object, HistorianSelection] = {}
    for summary in manifest.selections:
        for artifact_id in summary.artifact_ids:
            if artifact_id in linked:
                raise SourceContractError("historian_artifact_duplicate")
            linked[artifact_id] = summary.selection
    artifact_ids = {artifact.id for artifact in manifest.artifacts}
    if set(linked) != artifact_ids:
        raise SourceContractError("historian_artifact_reference_mismatch")
    return linked


def _verify_artifact(
    root: Path,
    artifact: ArtifactDocument,
    schema: SchemaDocument,
    selection: HistorianSelection,
) -> VerifiedArtifact:
    path = _safe_artifact_path(root, artifact.relative_path)
    try:
        path_stat = path.stat()
    except FileNotFoundError as error:
        raise SourceContractError("historian_artifact_missing") from error
    if not stat.S_ISREG(path_stat.st_mode):
        raise SourceContractError("historian_artifact_path_invalid")
    if _stream_sha256(path) != artifact.sha256:
        raise SourceContractError("historian_artifact_checksum_mismatch")
    if path_stat.st_size != artifact.byte_size:
        raise SourceContractError("historian_artifact_byte_size_mismatch")
    if artifact.data_type != selection.data_type:
        raise SourceContractError("historian_artifact_selection_mismatch")

    try:
        parquet = pq.ParquetFile(path)
        actual_schema = parquet.schema_arrow
        row_count = parquet.metadata.num_rows
    except Exception as error:
        raise SourceContractError("historian_artifact_parquet_invalid") from error
    if row_count != artifact.row_count:
        raise SourceContractError("historian_artifact_row_count_mismatch")
    if not _schema_matches(actual_schema, schema):
        raise SourceContractError("historian_artifact_schema_mismatch")

    return VerifiedArtifact(
        artifact_id=artifact.id,
        data_type=_DATA_KINDS[artifact.data_type],
        path=path,
        byte_size=artifact.byte_size,
        row_count=artifact.row_count,
        sha256=artifact.sha256,
        selection_key=selection_key(selection),
        min_event_time=artifact.min_event_time,
        max_event_time=artifact.max_event_time,
    )


class HistorianExportVerifier:
    def verify(self, spec: HistorianExportSpec) -> VerifiedHistorianExport:
        supplied_root = spec.root
        if supplied_root.is_symlink():
            raise SourceContractError("historian_export_root_invalid")
        try:
            root = supplied_root.resolve(strict=True)
        except (FileNotFoundError, OSError) as error:
            raise SourceContractError("historian_export_root_invalid") from error
        if not root.is_dir():
            raise SourceContractError("historian_export_root_invalid")

        manifest_path = root / "manifest.json"
        if manifest_path.is_symlink():
            raise SourceContractError("historian_manifest_path_invalid")
        try:
            manifest_bytes = manifest_path.read_bytes()
        except FileNotFoundError as error:
            raise SourceContractError("historian_manifest_missing") from error
        try:
            raw_manifest = json.loads(manifest_bytes)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise SourceContractError("historian_manifest_invalid") from error
        if _canonical_json_bytes(raw_manifest) != manifest_bytes:
            raise SourceContractError("historian_manifest_noncanonical")
        _validate_raw_selections(raw_manifest)

        try:
            manifest = HistorianExportManifest.model_validate(raw_manifest)
        except ValidationError as error:
            raise SourceContractError("historian_manifest_invalid") from error
        if manifest.request.lifecycle != manifest.lifecycle:
            raise SourceContractError("historian_lifecycle_mismatch")

        schema_by_name: dict[str, SchemaDocument] = {}
        for schema in manifest.schemas:
            if schema.name in schema_by_name:
                raise SourceContractError("historian_schema_duplicate")
            schema_by_name[schema.name] = schema

        artifact_ids: set[object] = set()
        artifact_paths: set[str] = set()
        for artifact in manifest.artifacts:
            if artifact.id in artifact_ids or artifact.relative_path in artifact_paths:
                raise SourceContractError("historian_artifact_duplicate")
            artifact_ids.add(artifact.id)
            artifact_paths.add(artifact.relative_path)

        linked = _artifact_selection_map(manifest)
        verified: list[VerifiedArtifact] = []
        for artifact in manifest.artifacts:
            artifact_schema = schema_by_name.get(artifact.schema_name)
            if artifact_schema is None or artifact_schema.version != artifact.schema_version:
                raise SourceContractError("historian_artifact_schema_mismatch")
            verified.append(
                _verify_artifact(root, artifact, artifact_schema, linked[artifact.id])
            )

        manifest_sha256 = sha256(manifest_bytes).hexdigest()
        return VerifiedHistorianExport(
            export_id=manifest.export_id,
            root=root,
            manifest_path=manifest_path,
            manifest_sha256=manifest_sha256,
            manifest_bytes=manifest_bytes,
            source_snapshot_id=(
                f"historian-export:{manifest.export_id}:{manifest_sha256}"
            ),
            request_start=manifest.request.start,
            request_end=manifest.request.end,
            source_cutoff=manifest.source_cutoff,
            artifacts=tuple(verified),
            manifest=manifest,
        )
