from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest

from historian.domain.errors import ExportStorageUnavailableError
from historian.domain.exports import (
    ExportLifecycleRequest,
    ExportManifest,
    SoftwareVersions,
    StaticPolicySnapshot,
    TrainingExportRequest,
)
from historian.domain.lifecycle import StaticCutoffSnapshot
from historian.exports.manifest import decode_manifest, encode_manifest
from historian.exports.publication import ExportPublication, resolve_under


def manifest() -> ExportManifest:
    export_id = uuid4()
    request = TrainingExportRequest(
        1, datetime(2024, 1, 1, tzinfo=UTC), datetime(2024, 2, 1, tzinfo=UTC), ()
    )
    return ExportManifest(
        1,
        export_id,
        request,
        datetime(2024, 2, 2, tzinfo=UTC),
        request.end,
        SoftwareVersions("1", "17", "2", "23"),
        (),
        (),
        (),
        (),
        (),
        (),
    )


def test_manifest_codec_is_byte_canonical_and_round_trips() -> None:
    value = manifest()
    encoded = encode_manifest(value)
    assert encoded == encode_manifest(value)
    assert decode_manifest(encoded) == value
    assert b'"version":1' in encoded


def test_manifest_v2_copies_lifecycle_and_round_trips() -> None:
    base = manifest()
    lifecycle = ExportLifecycleRequest(
        "training_full_v1",
        1,
        datetime(2026, 9, 30, 12, 35, tzinfo=UTC),
        datetime(2026, 9, 27, tzinfo=UTC),
        StaticCutoffSnapshot(
            datetime(2026, 9, 30, 12, 35, tzinfo=UTC),
            datetime(2026, 9, 27, tzinfo=UTC),
            (),
        ).by_selection,
        StaticPolicySnapshot(0, 0, 0, 0, 259_200, 864_000),
    )
    request = TrainingExportRequest(
        2,
        base.request.start,
        lifecycle.common_static_end,
        base.request.selections,
        (),
        lifecycle,
    )
    value = ExportManifest(
        2,
        base.export_id,
        request,
        base.snapshot_started_at,
        request.end,
        base.software_versions,
        base.instruments,
        base.schemas,
        base.source_semantics,
        base.splits,
        base.selections,
        base.artifacts,
        lifecycle,
    )

    encoded = encode_manifest(value)

    assert decode_manifest(encoded) == value
    assert b'"profile_name":"training_full_v1"' in encoded


def test_resolve_under_rejects_escape(tmp_path: Path) -> None:
    tmp_path.mkdir(exist_ok=True)
    with pytest.raises(ExportStorageUnavailableError):
        resolve_under(tmp_path, Path("../escape"))


def test_resolve_under_rejects_symlinked_job_directory(tmp_path: Path) -> None:
    target = tmp_path / str(uuid4())
    target.mkdir()
    sentinel = target / "sentinel"
    sentinel.write_text("keep", encoding="utf-8")
    linked_job = tmp_path / str(uuid4())
    linked_job.symlink_to(target, target_is_directory=True)

    with pytest.raises(ExportStorageUnavailableError):
        resolve_under(tmp_path, linked_job.relative_to(tmp_path) / "sentinel")

    assert sentinel.read_text(encoding="utf-8") == "keep"


def test_publication_atomically_moves_staging_and_recovers(tmp_path: Path) -> None:
    value = manifest()
    publication = ExportPublication(tmp_path)
    staging = publication.prepare(value.export_id)
    publication.write_manifest(value)
    assert staging.exists()
    final = publication.publish(value.export_id)
    assert final == tmp_path / str(value.export_id)
    assert publication.recover(value.export_id, value.request) == value
