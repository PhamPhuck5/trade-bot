from __future__ import annotations

import json
from hashlib import sha256
from pathlib import Path
from uuid import UUID

import pyarrow.parquet as pq  # type: ignore[import-untyped]
import pytest

from predict_engine.data import InputSource
from predict_engine.data.errors import SourceContractError
from predict_engine.data.historian_export import (
    HistorianExportSpec,
    HistorianExportVerifier,
)

from ...support.historian_export import read_manifest, write_historian_export, write_manifest


@pytest.mark.parametrize("change", ["wrong_coin", "duplicate_summary", "missing_summary"])
def test_verifier_binds_summary_identities_to_requested_selections(
    tmp_path: Path,
    change: str,
) -> None:
    write_historian_export(tmp_path)
    manifest = read_manifest(tmp_path)
    if change == "wrong_coin":
        manifest["selections"][0]["selection"]["instrument"]["symbol"] = "ETHUSDT"
    elif change == "duplicate_summary":
        manifest["selections"].append(manifest["selections"][0])
    else:
        manifest["selections"].pop()
    write_manifest(tmp_path, manifest)

    with pytest.raises(SourceContractError, match="historian_selection_summary_mismatch"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))


def test_verifier_accepts_complete_v2_export_and_derives_content_identity(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)

    verified = HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))

    manifest_sha = sha256((tmp_path / "manifest.json").read_bytes()).hexdigest()
    assert verified.export_id == UUID(manifest["export_id"])
    assert verified.manifest_sha256 == manifest_sha
    assert verified.source_snapshot_id == f"historian-export:{manifest['export_id']}:{manifest_sha}"
    assert verified.input_source is InputSource.HISTORIAN_EXPORT
    assert len(verified.artifacts) == 4
    assert all(item.path.is_relative_to(tmp_path.resolve()) for item in verified.artifacts)


def test_verifier_rejects_artifact_checksum_mismatch(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    artifact = tmp_path / manifest["artifacts"][0]["relative_path"]
    artifact.write_bytes(artifact.read_bytes() + b"tampered")

    with pytest.raises(SourceContractError, match="historian_artifact_checksum_mismatch"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))


@pytest.mark.parametrize(
    "feed_type", ["agg_trade", "candle", "funding", "open_interest", "market_statistics"]
)
def test_verifier_accepts_historian_public_gap_metadata(tmp_path: Path, feed_type: str) -> None:
    manifest = write_historian_export(tmp_path)
    manifest["selections"][2]["gaps"] = [
        {
            "start": manifest["request"]["start"],
            "end": manifest["request"]["end"],
            "reason": "provider_history_unavailable",
            "gap_id": "249171d3-dffe-471e-b334-e43d73f8c56e",
            "feed_type": feed_type,
            "first_sequence": None,
            "last_sequence": None,
            "status": "detected",
        }
    ]
    write_manifest(tmp_path, manifest)

    verified = HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))

    gap = verified.manifest.selections[2].gaps[0]
    assert gap.reason == "provider_history_unavailable"
    assert gap.feed_type == feed_type
    assert gap.status == "detected"


def test_verifier_still_rejects_unknown_gap_metadata(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    manifest["selections"][2]["gaps"] = [
        {
            "start": manifest["request"]["start"],
            "end": manifest["request"]["end"],
            "reason": "provider_history_unavailable",
            "unknown_metadata": True,
        }
    ]
    write_manifest(tmp_path, manifest)

    with pytest.raises(SourceContractError, match="historian_manifest_invalid"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))


def test_verifier_rejects_unsupported_and_noncanonical_manifest(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path / "version")
    manifest["version"] = 3
    write_manifest(tmp_path / "version", manifest)

    with pytest.raises(SourceContractError, match="historian_manifest_invalid"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path / "version"))

    manifest = write_historian_export(tmp_path / "format")
    (tmp_path / "format" / "manifest.json").write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8",
    )

    with pytest.raises(SourceContractError, match="historian_manifest_noncanonical"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path / "format"))


def test_verifier_rejects_missing_artifact_and_wrong_byte_size(tmp_path: Path) -> None:
    missing_root = tmp_path / "missing"
    manifest = write_historian_export(missing_root)
    (missing_root / manifest["artifacts"][0]["relative_path"]).unlink()

    with pytest.raises(SourceContractError, match="historian_artifact_missing"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=missing_root))

    size_root = tmp_path / "size"
    manifest = write_historian_export(size_root)
    manifest["artifacts"][0]["byte_size"] += 1
    write_manifest(size_root, manifest)

    with pytest.raises(SourceContractError, match="historian_artifact_byte_size_mismatch"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=size_root))


def test_verifier_rejects_path_escape_before_opening_artifact(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    manifest["artifacts"][0]["relative_path"] = "../outside.parquet"
    write_manifest(tmp_path, manifest)

    with pytest.raises(SourceContractError, match="historian_artifact_path_invalid"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))


def test_verifier_rejects_absolute_artifact_path(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    manifest["artifacts"][0]["relative_path"] = str((tmp_path / "outside.parquet").resolve())
    write_manifest(tmp_path, manifest)

    with pytest.raises(SourceContractError, match="historian_artifact_path_invalid"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))


def test_verifier_rejects_symlinked_artifact(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    artifact = tmp_path / manifest["artifacts"][0]["relative_path"]
    outside = tmp_path.parent / f"{tmp_path.name}-outside.parquet"
    outside.write_bytes(artifact.read_bytes())
    artifact.unlink()
    try:
        artifact.symlink_to(outside)
    except OSError:
        pytest.skip("symlink creation is unavailable on this Windows host")

    with pytest.raises(SourceContractError, match="historian_artifact_path_invalid"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))


def test_verifier_rejects_duplicate_artifact_and_selection_identity(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    manifest["artifacts"].append(dict(manifest["artifacts"][0]))
    write_manifest(tmp_path, manifest)

    with pytest.raises(SourceContractError, match="historian_artifact_duplicate"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))

    manifest = write_historian_export(tmp_path / "selection")
    manifest["request"]["selections"].append(dict(manifest["request"]["selections"][0]))
    write_manifest(tmp_path / "selection", manifest)

    with pytest.raises(SourceContractError, match="historian_selection_duplicate"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path / "selection"))


def test_verifier_rejects_wrong_arrow_schema_metadata(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    artifact = tmp_path / manifest["artifacts"][0]["relative_path"]
    table = pq.read_table(artifact)
    wrong = table.replace_schema_metadata(table.schema.metadata | {b"historian.timezone": b"GMT"})
    pq.write_table(wrong, artifact)
    manifest["artifacts"][0]["byte_size"] = artifact.stat().st_size
    manifest["artifacts"][0]["sha256"] = sha256(artifact.read_bytes()).hexdigest()
    write_manifest(tmp_path, manifest)

    with pytest.raises(SourceContractError, match="historian_artifact_schema_mismatch"):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))


@pytest.mark.parametrize(
    ("selection_update", "code"),
    [
        ({"data_type": "agg_trade"}, "historian_selection_unsupported"),
        ({"data_type": "candles", "interval_seconds": 300}, "historian_selection_unsupported"),
        (
            {
                "data_type": "market_statistics",
                "duration_code": "PT5M",
                "feature_schema_version": 1,
            },
            "historian_selection_unsupported",
        ),
    ],
)
def test_verifier_rejects_noncanonical_selection(
    tmp_path: Path,
    selection_update: dict[str, object],
    code: str,
) -> None:
    manifest = write_historian_export(tmp_path)
    manifest["request"]["selections"][0].update(selection_update)
    write_manifest(tmp_path, manifest)

    with pytest.raises(SourceContractError, match=code):
        HistorianExportVerifier().verify(HistorianExportSpec(root=tmp_path))
