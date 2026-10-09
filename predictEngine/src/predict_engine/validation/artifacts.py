from __future__ import annotations

import json
import os
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from tempfile import mkdtemp
from typing import Any
from uuid import uuid4

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.simulation.artifacts import canonical, file_digest, logical_digest
from predict_engine.validation.contracts import (
    EvaluationError,
    EvaluationManifest,
    EvaluationRequest,
    EvaluationResult,
    LockedOOSReceipt,
    PreflightResult,
)
from predict_engine.validation.preflight import _safe

TABLE_NAMES = (
    "oos_predictions",
    "predictive_metrics",
    "event_study_metrics",
    "backtest_ledger",
    "equity_daily",
    "contracted_degradation_comparison",
    "stress_results",
)
CARD_NAMES = (
    "model_card.md",
    "data_card.md",
    "backtest_report.md",
    "cv_reproducibility_note.md",
    "report.html",
)
EXPECTED_FILES = {
    "evaluation_manifest.json",
    "locked_oos_receipt.json",
    "gate_decisions.json",
    "omissions.jsonl",
    "checksums.json",
    *CARD_NAMES,
    *(f"{n}.parquet" for n in TABLE_NAMES),
}


@contextmanager
def reserve_evaluation_destination(
    manifest: EvaluationManifest, output_root: Path
) -> Iterator[None]:
    root = _safe(output_root)
    root.mkdir(parents=True, exist_ok=True)
    destination = _safe(root / manifest.evaluation_id)
    if destination.exists():
        raise EvaluationError("ARTIFACT_ALREADY_EXISTS")
    lock = root / f".{manifest.evaluation_id}.evaluation-lock"
    token = uuid4().hex.encode()
    try:
        with lock.open("xb") as stream:
            stream.write(token)
            stream.flush()
            os.fsync(stream.fileno())
    except FileExistsError as exc:
        raise EvaluationError("ARTIFACT_ALREADY_EXISTS") from exc
    try:
        if destination.exists():
            raise EvaluationError("ARTIFACT_ALREADY_EXISTS")
        yield
    finally:
        if lock.is_file() and lock.read_bytes() == token:
            lock.unlink()


def table_from_rows(rows: list[dict[str, Any]]) -> Any:
    if not rows:
        return pa.table({"status": pa.array([], type=pa.string())})
    names = sorted({k for r in rows for k in r})
    return pa.table({k: [r.get(k) for r in rows] for k in names})


def _publish(stage: Path, destination: Path) -> Path:
    if destination.exists():
        raise EvaluationError("ARTIFACT_ALREADY_EXISTS")
    for path in stage.iterdir():
        with path.open("rb+") as stream:
            os.fsync(stream.fileno())
    # Windows directory rename is atomic and refuses an existing destination.
    # POSIX creates an exclusive sibling claim to serialize our publishers.
    claim = destination.with_name(f".{destination.name}.publish-lock")
    try:
        with claim.open("xb"):
            pass
    except FileExistsError as exc:
        raise EvaluationError("ARTIFACT_ALREADY_EXISTS") from exc
    try:
        if destination.exists():
            raise EvaluationError("ARTIFACT_ALREADY_EXISTS")
        os.rename(stage, destination)
    finally:
        claim.unlink(missing_ok=True)
    return destination


def write_evaluation(result: EvaluationResult, output_root: Path) -> Path:
    from predict_engine.validation.lifecycle import _matches, _validate_receipt

    _validate_receipt(result.receipt)
    if not _matches(result.manifest, result.receipt):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    output_root = _safe(output_root)
    output_root.mkdir(parents=True, exist_ok=True)
    destination = output_root / result.manifest.evaluation_id
    if destination.exists():
        raise EvaluationError("ARTIFACT_ALREADY_EXISTS")
    if set(result.tables) != set(TABLE_NAMES):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    stage = Path(mkdtemp(prefix=".evaluation-", dir=output_root))
    try:
        (stage / "evaluation_manifest.json").write_bytes(
            canonical(result.manifest.model_dump(mode="json"))
        )
        (stage / "locked_oos_receipt.json").write_bytes(
            canonical(result.receipt.model_dump(mode="json"))
        )
        decision_payload = dict(
            result.model_dump(mode="json", exclude={"manifest", "receipt", "tables", "omissions"})
        )
        (stage / "gate_decisions.json").write_bytes(canonical(decision_payload))
        (stage / "omissions.jsonl").write_bytes(
            b"".join(canonical(dict(r)) + b"\n" for r in result.omissions)
        )
        logical = {}
        for name in TABLE_NAMES:
            table = result.tables[name]
            metadata = {
                b"evaluation_id": result.manifest.evaluation_id.encode(),
                b"schema_version": b"1",
                b"table_name": name.encode(),
            }
            table = table.replace_schema_metadata(metadata)
            pq.write_table(table, stage / f"{name}.parquet", compression="zstd", version="2.6")
            logical[name] = logical_digest(table.to_pylist())
        from predict_engine.validation.reporting import render_reports

        for name, content in render_reports(stage, result.manifest).items():
            (stage / name).write_text(content, encoding="utf-8", newline="\n")
        payload = dict(
            schema_version=1,
            evaluation_id=result.manifest.evaluation_id,
            files={p.name: file_digest(p) for p in stage.iterdir()},
            logical_tables=logical,
        )
        (stage / "checksums.json").write_bytes(canonical(payload))
        load_evaluation(stage)
        return _publish(stage, destination)
    finally:
        if stage.exists() and stage.resolve().is_relative_to(output_root.resolve()):
            shutil.rmtree(stage)


def load_evaluation(root: Path) -> EvaluationResult:
    try:
        root = _safe(root)
        if {p.name for p in root.iterdir()} != EXPECTED_FILES:
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        checksum = json.loads(_safe(root / "checksums.json").read_bytes())
        if (
            set(checksum["files"]) != EXPECTED_FILES - {"checksums.json"}
            or checksum["schema_version"] != 1
        ):
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        for name, digest in checksum["files"].items():
            if file_digest(_safe(root / name)) != digest:
                raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        manifest = EvaluationManifest.from_payload(
            json.loads((root / "evaluation_manifest.json").read_bytes())
        )
        receipt = LockedOOSReceipt.model_validate_json(
            (root / "locked_oos_receipt.json").read_bytes()
        )
        from predict_engine.validation.lifecycle import _matches, _validate_receipt

        _validate_receipt(receipt)
        if not _matches(manifest, receipt):
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        if (
            checksum["evaluation_id"] != manifest.evaluation_id
            or receipt.evaluation_id != manifest.evaluation_id
        ):
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        tables = {}
        for name in TABLE_NAMES:
            table = pq.ParquetFile(root / f"{name}.parquet").read(use_threads=False)
            if (
                table.schema.metadata
                != {
                    b"evaluation_id": manifest.evaluation_id.encode(),
                    b"schema_version": b"1",
                    b"table_name": name.encode(),
                }
                or logical_digest(table.to_pylist()) != checksum["logical_tables"][name]
            ):
                raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
            tables[name] = table
        payload = json.loads((root / "gate_decisions.json").read_bytes())
        omissions = tuple(
            json.loads(line)
            for line in (root / "omissions.jsonl").read_text(encoding="utf-8").splitlines()
        )
        result = EvaluationResult(
            manifest=manifest, receipt=receipt, tables=tables, omissions=omissions, **payload
        )
        if result.original_receipt_id != receipt.receipt_id:
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        return result
    except (KeyError, ValueError, OSError, TypeError) as exc:
        if isinstance(exc, EvaluationError):
            raise
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH") from exc


def write_preflight_receipt(
    result: PreflightResult, request: EvaluationRequest, output_root: Path
) -> Path:
    payload = result.model_dump(mode="json", exclude={"checked"}) | {
        "request": request.model_dump(mode="json"),
        "oos_rows_read": 0,
        "comparator_fits": 0,
        "receipts_consumed": 0,
    }
    identity = sha256(canonical(payload)).hexdigest()
    output_root = _safe(output_root)
    output_root.mkdir(parents=True, exist_ok=True)
    destination = output_root / f"preflight-{identity}"
    if destination.exists():
        raise EvaluationError("ARTIFACT_ALREADY_EXISTS")
    stage = Path(mkdtemp(prefix=".preflight-", dir=output_root))
    try:
        (stage / "preflight.json").write_bytes(canonical(payload))
        (stage / "report.md").write_text(
            f"# Phase 6 preflight\n\nStatus: {result.status}\n\nOOS: SEALED/NOT_EVALUATED\n\n"
            + "\n".join(f"- {i.code}: {i.detail}" for i in result.issues),
            encoding="utf-8",
        )
        return _publish(stage, destination)
    finally:
        if stage.exists() and stage.resolve().is_relative_to(output_root.resolve()):
            shutil.rmtree(stage)
