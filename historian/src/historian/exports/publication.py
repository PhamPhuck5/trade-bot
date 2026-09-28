"""Crash-safe export directory publication and recovery checks."""

from __future__ import annotations

import hashlib
import os
import stat
from pathlib import Path
from uuid import UUID

from historian.domain.errors import ExportStorageUnavailableError
from historian.domain.exports import ExportManifest, TrainingExportRequest
from historian.exports.manifest import decode_manifest, encode_manifest


class ExportPublication:
    def __init__(self, export_root: Path) -> None:
        self.root = export_root.resolve(strict=False)

    def staging_dir(self, export_id: UUID) -> Path:
        return resolve_under(self.root, Path(f"{export_id}.tmp"))

    def final_dir(self, export_id: UUID) -> Path:
        return resolve_under(self.root, Path(str(export_id)))

    def initialize(self) -> None:
        try:
            self.root.mkdir(parents=True, exist_ok=True)
        except OSError:
            raise ExportStorageUnavailableError({"reason": "export_path_invalid"}) from None
        if is_link_like(self.root) or not self.root.is_dir():
            raise ExportStorageUnavailableError({"reason": "export_path_invalid"})

    def prepare(self, export_id: UUID) -> Path:
        self.initialize()
        staging = self.staging_dir(export_id)
        final = self.final_dir(export_id)
        if staging.exists() or final.exists():
            raise ExportStorageUnavailableError({"reason": "export_path_exists"})
        staging.mkdir()
        return staging

    def write_manifest(self, manifest: ExportManifest) -> Path:
        staging = self.staging_dir(manifest.export_id)
        if not staging.is_dir() or staging.is_symlink():
            raise ExportStorageUnavailableError({"reason": "export_staging_invalid"})
        path = resolve_under(staging, Path("manifest.json"))
        with path.open("xb") as handle:
            handle.write(encode_manifest(manifest))
            handle.flush()
            os.fsync(handle.fileno())
        return path

    def publish(self, export_id: UUID) -> Path:
        staging = self.staging_dir(export_id)
        final = self.final_dir(export_id)
        if not staging.is_dir() or staging.is_symlink() or final.exists():
            raise ExportStorageUnavailableError({"reason": "export_publication_invalid"})
        os.replace(staging, final)
        return final

    def recover(self, export_id: UUID, request: TrainingExportRequest) -> ExportManifest | None:
        final = self.final_dir(export_id)
        if not final.exists():
            return None
        if final.is_symlink() or not final.is_dir():
            raise ExportStorageUnavailableError({"reason": "export_final_invalid"})
        manifest_path = resolve_under(final, Path("manifest.json"))
        try:
            manifest = decode_manifest(manifest_path.read_bytes())
        except (OSError, ValueError):
            raise ExportStorageUnavailableError({"reason": "export_manifest_invalid"}) from None
        if manifest.export_id != export_id or manifest.request != request:
            raise ExportStorageUnavailableError({"reason": "export_manifest_mismatch"})
        for artifact in manifest.artifacts:
            path = resolve_under(final, Path(artifact.relative_path))
            if path.is_symlink() or not path.is_file():
                raise ExportStorageUnavailableError({"reason": "export_artifact_invalid"})
            if path.stat().st_size != artifact.byte_size or _sha256(path) != artifact.sha256:
                raise ExportStorageUnavailableError({"reason": "export_artifact_hash_mismatch"})
        return manifest


def resolve_under(root: Path, relative: Path) -> Path:
    if (
        relative.is_absolute()
        or not relative.parts
        or any(part in {"", ".", ".."} for part in relative.parts)
    ):
        raise ExportStorageUnavailableError({"reason": "export_path_invalid"})
    try:
        resolved_root = root.resolve(strict=True)
        candidate = resolved_root / relative
        current = resolved_root
        for part in relative.parts:
            current /= part
            if is_link_like(current):
                raise ExportStorageUnavailableError({"reason": "export_path_invalid"})
        resolved_candidate = candidate.resolve(strict=False)
    except ExportStorageUnavailableError:
        raise
    except OSError:
        raise ExportStorageUnavailableError({"reason": "export_path_invalid"}) from None
    if resolved_candidate == resolved_root or resolved_root not in resolved_candidate.parents:
        raise ExportStorageUnavailableError({"reason": "export_path_invalid"})
    return candidate


def is_link_like(path: Path) -> bool:
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        raise ExportStorageUnavailableError({"reason": "export_path_invalid"}) from None
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    attributes = getattr(metadata, "st_file_attributes", 0)
    return stat.S_ISLNK(metadata.st_mode) or bool(reparse and attributes & reparse)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()
