"""Immutable, globally serialized locked-period claims. No source rows are opened."""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from uuid import uuid4

from predict_engine.validation.contracts import (
    CheckedEvaluation,
    ConsumedScope,
    EvaluationError,
    EvaluationManifest,
    LockedOOSReceipt,
    TemporalSlice,
)


def _bytes(value: Any) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


def _digest(value: Any) -> str:
    return sha256(_bytes(value)).hexdigest()


def _safe(path: Path) -> None:
    if any(
        p.is_symlink() or (hasattr(p, "is_junction") and p.is_junction())
        for p in (path, *path.parents)
    ):
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")


@contextmanager
def _lock(registry: Path) -> Iterator[None]:
    _safe(registry)
    registry.mkdir(parents=True, exist_ok=True)
    path = registry / ".registry.lock"
    token = uuid4().hex.encode("ascii")
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError as exc:
        raise EvaluationError("LOCKED_OOS_ALREADY_CONSUMED") from exc
    # Failure to durably establish ownership intentionally leaves a fail-closed lock.
    with os.fdopen(fd, "wb") as stream:
        stream.write(token)
        stream.flush()
        os.fsync(stream.fileno())
    try:
        yield
    finally:
        # Never remove a lock whose ownership is absent or uncertain.
        _safe(path)
        if path.read_bytes() != token:
            raise EvaluationError("LOCKED_OOS_ALREADY_CONSUMED")
        path.unlink()


def _scopes(manifest: EvaluationManifest) -> tuple[ConsumedScope, ...]:
    if not manifest.source_snapshots:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    return tuple(
        ConsumedScope(
            source=source,
            universe=manifest.universe,
            start=manifest.locked_oos.start,
            end=manifest.locked_oos.end,
        )
        for source in manifest.source_snapshots
    )


def _validate_receipt(receipt: LockedOOSReceipt) -> None:
    value = receipt.model_dump(mode="json")
    identity = {k: v for k, v in value.items() if k != "receipt_id"}
    if receipt.receipt_id != _digest(identity):
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    if any(
        scope.start >= scope.end
        or scope.start != receipt.locked_oos.start
        or scope.end != receipt.locked_oos.end
        or not scope.universe
        or len(set(scope.universe)) != len(scope.universe)
        or scope.source not in receipt.source_checksums
        for scope in receipt.consumed_scopes
    ):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    if {s.source for s in receipt.consumed_scopes} != set(receipt.source_checksums):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")


def _receipts(registry: Path) -> list[LockedOOSReceipt]:
    result = []
    for path in sorted(registry.iterdir()):
        if path.name == ".registry.lock":
            continue
        _safe(path)
        # Orphan staging files imply an interrupted claim; never guess if consumed.
        if not path.is_file() or path.suffix != ".json":
            raise EvaluationError("LOCKED_OOS_ALREADY_CONSUMED")
        try:
            receipt = LockedOOSReceipt.model_validate_json(path.read_bytes())
        except (OSError, ValueError) as exc:
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH") from exc
        _validate_receipt(receipt)
        if path.name != f"{receipt.evaluation_id}.json":
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        result.append(receipt)
    return result


def _matches(manifest: EvaluationManifest, receipt: LockedOOSReceipt) -> bool:
    return (
        receipt.evaluation_id == manifest.evaluation_id
        and receipt.manifest_sha256 == _digest(manifest.model_dump(mode="json"))
        and receipt.locked_oos == manifest.locked_oos
        and receipt.source_checksums == manifest.source_snapshots
        and receipt.consumed_scopes == _scopes(manifest)
    )


def _overlap(manifest: EvaluationManifest, receipt: LockedOOSReceipt) -> bool:
    # Deliberately independent of mutable dataset/source IDs and checksums.
    return any(
        set(scope.universe).intersection(manifest.universe)
        and scope.start < manifest.locked_oos.end
        and manifest.locked_oos.start < scope.end
        for scope in receipt.consumed_scopes
    )


def _publish(path: Path, payload: bytes) -> None:
    with NamedTemporaryFile(dir=path.parent, prefix=".claim-", delete=False) as stream:
        temporary = Path(stream.name)
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    try:
        try:
            os.link(temporary, path)
        except OSError as exc:
            if os.name != "nt" or getattr(exc, "winerror", None) not in (1, 50):
                raise
            # Windows rename is no-overwrite, including exFAT (unlike POSIX rename).
            os.rename(temporary, path)
        # Flush the published inode before permitting row access.
        with path.open("rb+") as stream:
            os.fsync(stream.fileno())
        if os.name != "nt":
            fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        # If publication failed, keep staging bytes: uncertain state fails closed.
        if path.exists():
            temporary.unlink(missing_ok=True)


def unlock(
    manifest: EvaluationManifest,
    registry: Path,
    *,
    current_revision: str,
    environment_checksum: str,
    revision_clean: bool,
) -> LockedOOSReceipt:
    from predict_engine.validation.preflight import verify_frozen

    if not revision_clean or current_revision != manifest.request.code_revision:
        raise EvaluationError("DIRTY_REVISION_NOT_CANONICAL")
    if environment_checksum != manifest.request.environment_checksum:
        raise EvaluationError("ENVIRONMENT_CHECKSUM_MISMATCH")
    verify_frozen(manifest)
    with _lock(registry):
        for receipt in _receipts(registry):
            if _matches(manifest, receipt):
                return receipt
            if _overlap(manifest, receipt):
                raise EvaluationError("LOCKED_OOS_ALREADY_CONSUMED")
        payload = dict(
            evaluation_id=manifest.evaluation_id,
            manifest_sha256=_digest(manifest.model_dump(mode="json")),
            locked_oos=manifest.locked_oos.model_dump(mode="json"),
            source_checksums=[r.model_dump(mode="json") for r in manifest.source_snapshots],
            timestamp=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            prior_state="SEALED/NOT_EVALUATED",
            new_state="CONSUMED",
            consumed_scopes=[s.model_dump(mode="json") for s in _scopes(manifest)],
        )
        receipt = LockedOOSReceipt.model_validate({"receipt_id": _digest(payload), **payload})
        _validate_receipt(receipt)
        _publish(
            registry / f"{manifest.evaluation_id}.json", _bytes(receipt.model_dump(mode="json"))
        )
        return receipt


def authorize_replay(manifest: EvaluationManifest, registry: Path) -> LockedOOSReceipt:
    from predict_engine.validation.preflight import verify_frozen

    verify_frozen(manifest)
    with _lock(registry):
        receipts = _receipts(registry)
        for receipt in receipts:
            if _matches(manifest, receipt):
                return receipt
    raise EvaluationError("LOCKED_OOS_ALREADY_CONSUMED")


def verify_receipt(manifest: EvaluationManifest, receipt: LockedOOSReceipt, registry: Path) -> None:
    _validate_receipt(receipt)
    original = authorize_replay(manifest, registry)
    if original != receipt or not _matches(manifest, receipt):
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")


def check_unconsumed(checked: CheckedEvaluation, registry: Path) -> None:
    """Guard a first-run comparator fit. Does not claim a period or authorize rows.

    Exact replay skips fitting and instead rehydrates freeze_manifest with already
    persisted comparator artifacts, then calls authorize_replay.
    """
    from predict_engine.validation.preflight import preflight

    result = preflight(
        checked.request,
        checked.roots,
        current_revision=checked.request.code_revision,
        environment_checksum=checked.request.environment_checksum,
        revision_clean=True,
    )
    if result.checked is None or result.checked.metadata != checked.metadata:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    interval = TemporalSlice.model_validate(checked.metadata["locked_oos"])
    universe = checked.metadata["universe"]
    if not isinstance(universe, (tuple, list)) or not universe:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    symbols = {str(symbol) for symbol in universe}
    with _lock(registry):
        for receipt in _receipts(registry):
            if any(
                symbols.intersection(scope.universe)
                and scope.start < interval.end
                and interval.start < scope.end
                for scope in receipt.consumed_scopes
            ):
                raise EvaluationError("LOCKED_OOS_ALREADY_CONSUMED")
