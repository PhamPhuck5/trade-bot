from __future__ import annotations

import json
import os
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import mkdtemp
from typing import Any

import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import _sha256
from predict_engine.experiments.contracts import ExperimentError
from predict_engine.experiments.reporting import artifact_checksums, write_json


class Checkpoints:
    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, unit_id: str) -> Path:
        if not unit_id or any(
            c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
            for c in unit_id
        ):
            raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        return self.root / unit_id

    def load(self, unit_id: str) -> dict[str, Any] | None:
        root = self.path(unit_id)
        if not root.exists():
            return None
        if root.is_symlink():
            raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        expected = json.loads((root / "checksums.json").read_bytes())
        actual = artifact_checksums(root)
        if actual != expected or any(p.is_symlink() for p in root.rglob("*")):
            raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        return dict(json.loads((root / "receipt.json").read_bytes()))

    @contextmanager
    def stage(self, unit_id: str) -> Iterator[Path]:
        self.path(unit_id)
        staging = self.root / ".staging"
        staging.mkdir(exist_ok=True)
        root = Path(mkdtemp(prefix=f"{unit_id[:12]}-", dir=staging))
        try:
            yield root
        finally:
            if (
                root.exists()
                and root.resolve().is_relative_to(staging.resolve())
                and not root.is_symlink()
            ):
                shutil.rmtree(root)

    def publish(self, unit_id: str, staged: Path, receipt: dict[str, Any]) -> Path:
        target = self.path(unit_id)
        if target.exists():
            raise ExperimentError("ARTIFACT_ALREADY_EXISTS")
        if not staged.resolve().is_relative_to((self.root / ".staging").resolve()):
            raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        write_json(staged / "receipt.json", receipt)
        write_json(staged / "checksums.json", artifact_checksums(staged))
        # Windows rename is atomic and refuses an existing destination (also on exFAT).
        if os.name == "nt":
            os.rename(staged, target)
        else:
            # Serialize publication via exclusive claim; never replace another artifact.
            claim = self.root / f".{unit_id}.claim"
            with claim.open("xb"):
                pass
            try:
                if target.exists():
                    raise ExperimentError("ARTIFACT_ALREADY_EXISTS")
                os.rename(staged, target)
            finally:
                claim.unlink(missing_ok=True)
        self.load(unit_id)
        return target


def resolve_file(root: Path, relative: str, expected: str) -> Path:
    path = root / relative
    if (
        not path.resolve().is_relative_to(root.resolve())
        or path.is_symlink()
        or not path.is_file()
        or _sha256(path) != expected
    ):
        raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
    return path


def atomic_json(path: Path, value: dict[str, Any]) -> None:
    from tempfile import NamedTemporaryFile

    from predict_engine.datasets.artifacts import _json_bytes

    with NamedTemporaryFile(
        dir=path.parent, prefix=".publication-", suffix=".tmp", delete=False
    ) as stream:
        temporary = Path(stream.name)
        stream.write(_json_bytes(value))
        stream.flush()
        os.fsync(stream.fileno())
    try:
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def completed(root: Path) -> dict[str, Any] | None:
    marker = root / "completion.json"
    if not marker.is_file():
        return None
    receipt = json.loads(marker.read_bytes())
    expected = json.loads((root / "checksums.json").read_bytes())
    actual = artifact_checksums(root)
    actual.pop("completion.json", None)
    if receipt["checksums_sha256"] != _sha256(root / "checksums.json") or actual != expected:
        raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
    return dict(json.loads((root / "summary.json").read_bytes()))


def publish_completion(
    root: Path, summary: dict[str, Any], *, before_commit: Callable[[], None] | None = None
) -> None:
    if completed(root) is not None:
        raise ExperimentError("ARTIFACT_ALREADY_EXISTS")
    atomic_json(root / "summary.json", summary)
    atomic_json(root / "checksums.json", artifact_checksums(root))
    if before_commit is not None:
        before_commit()
    atomic_json(
        root / "completion.json",
        {"checksums_sha256": _sha256(root / "checksums.json"), "state": "COMPLETED"},
    )
    completed(root)


def write_cache(path: Path, table: Any) -> None:
    """Replace a rebuildable cache only after its complete Parquet footer is durable."""
    from tempfile import mkstemp

    handle, name = mkstemp(dir=path.parent, prefix=".cache-", suffix=".tmp")
    os.close(handle)
    temporary = Path(name)
    try:
        pq.write_table(table, temporary, compression="zstd")
        with temporary.open("r+b") as stream:
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
