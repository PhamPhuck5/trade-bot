from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.simulation.contracts import DevelopmentFold, InputLineage, SimulationError
from predict_engine.simulation.ledger import LedgerRow

EXPECTED_EIGHT_FILES = {
    "strategy_policy_manifest.json",
    "policy_candidate_metrics.parquet",
    "event_study_metrics.parquet",
    "development_ledger.parquet",
    "development_equity.parquet",
    "accounting_reconciliation.json",
    "omissions.jsonl",
    "checksums.json",
}


def canonical(value: Any) -> bytes:
    def default(item: Any) -> Any:
        if isinstance(item, datetime):
            return item.isoformat()
        raise TypeError(f"unsupported canonical type: {type(item)}")

    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
            default=default,
        ).encode("utf-8")
    except (ValueError, OverflowError) as exc:
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED") from exc


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def file_digest(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def logical_digest(rows: Iterable[dict[str, Any]]) -> str:
    hasher = hashlib.sha256(b"[")
    first = True
    for row in rows:
        hasher.update((b"" if first else b",") + canonical(row))
        first = False
    hasher.update(b"]")
    return hasher.hexdigest()


def validate_lineage(lineage: dict[str, Any]) -> None:
    """Only opaque metadata; transport instructions have no place in an artifact."""
    forbidden = {
        "url",
        "uri",
        "query",
        "cursor",
        "retry",
        "credentials",
        "password",
        "token",
        "archive",
    }

    def check(value: Any) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                if any(part in forbidden for part in str(key).lower().split("_")):
                    raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                check(item)
        elif isinstance(value, (tuple, list)):
            for item in value:
                check(item)
        elif isinstance(value, str) and ("://" in value or "\\" in value or "/" in value):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")

    check(lineage)
    canonical(lineage)


def schema_for(kind: str) -> pa.Schema:
    timestamp = pa.timestamp("us", tz="UTC")
    list_string = pa.list_(pa.field("element", pa.string()))
    if kind == "candidates":
        fields = [
            ("threshold", pa.float64()),
            ("primary_score", pa.float64()),
            ("max_drawdown", pa.float64()),
            ("turnover", pa.float64()),
            ("supported", pa.bool_()),
            ("economic_complete", pa.bool_()),
            ("paired_support", pa.bool_()),
            ("failures", list_string),
            ("canonical_config", pa.string()),
            ("folds_json", pa.string()),
            ("paths_json", pa.string()),
        ]
    elif kind == "equity":
        fields = [
            ("threshold", pa.float64()),
            ("fold_id", pa.string()),
            ("path_id", pa.string()),
            ("event_time", timestamp),
            ("equity", pa.float64()),
            ("known_equity", pa.float64()),
            ("pre_funding_equity", pa.float64()),
            ("economic_complete", pa.bool_()),
            ("market_pnl", pa.float64()),
            ("cost", pa.float64()),
            ("funding_pnl", pa.float64()),
            ("net_pnl", pa.float64()),
            ("reason", pa.string()),
        ]
    elif kind == "ledger":
        fields = [
            ("threshold", pa.float64()),
            ("fold_id", pa.string()),
            ("path_id", pa.string()),
            ("horizon_minutes", pa.int64()),
            ("instrument", pa.string()),
            ("event_time", timestamp),
            ("q_before", pa.float64()),
            ("q_after", pa.float64()),
            ("cause", pa.string()),
            ("role", pa.string()),
            ("condition", list_string),
            ("warnings", list_string),
            ("execution_price", pa.float64()),
            ("turnover", pa.float64()),
            ("cost", pa.float64()),
            ("market_pnl", pa.float64()),
            ("funding_pnl", pa.float64()),
            ("net_pnl", pa.float64()),
            ("expiry", timestamp),
            ("reasons", list_string),
            ("economic_complete", pa.bool_()),
            ("evidence_context", list_string),
            ("affected_start", timestamp),
            ("affected_end", timestamp),
        ]
    elif kind == "events":
        fields = [
            ("threshold", pa.float64()),
            ("fold_id", pa.string()),
            ("path_id", pa.string()),
            ("horizon_minutes", pa.int64()),
            ("instrument", pa.string()),
            ("decision_time", timestamp),
            ("entry_time", timestamp),
            ("exit_time", timestamp),
            ("role", pa.string()),
            ("condition", list_string),
            ("warnings", list_string),
            ("quality_tier", pa.string()),
            ("gap_profile", pa.string()),
            ("market_bucket", pa.string()),
            ("score_bucket", pa.string()),
            ("intent", pa.int64()),
            ("gross_return", pa.float64()),
            ("cost", pa.float64()),
            ("funding_return", pa.float64()),
            ("net_return", pa.float64()),
            ("hit_outside_costs", pa.bool_()),
            ("reasons", list_string),
        ]
    else:
        raise ValueError(kind)
    return pa.schema(fields, metadata={b"schema_version": b"1", b"kind": kind.encode()})


def write_policy_artifact(
    output_root: Path,
    manifest: dict[str, Any],
    tables: dict[str, tuple[str, Iterable[dict[str, Any]]]],
    reconciliation: dict[str, Any],
    omissions: Iterable[dict[str, Any]],
) -> Path:
    output_root.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".simulation.", dir=output_root))
    try:
        logical = {}
        for name, (kind, rows) in tables.items():
            hasher = hashlib.sha256(b"[")
            first = True
            batch = []
            with pq.ParquetWriter(stage / name, schema_for(kind)) as writer:
                for row in rows:
                    hasher.update((b"" if first else b",") + canonical(row))
                    first = False
                    batch.append(row)
                    if len(batch) == 4096:
                        writer.write_table(pa.Table.from_pylist(batch, schema=schema_for(kind)))
                        batch.clear()
                if batch:
                    writer.write_table(pa.Table.from_pylist(batch, schema=schema_for(kind)))
            hasher.update(b"]")
            logical[name] = hasher.hexdigest()
        (stage / "accounting_reconciliation.json").write_bytes(canonical(reconciliation))
        logical["accounting_reconciliation.json"] = digest(canonical(reconciliation))
        hasher = hashlib.sha256(b"[")
        first = True
        with (stage / "omissions.jsonl").open("wb") as stream:
            for row in omissions:
                data = canonical(row)
                stream.write(data + b"\n")
                hasher.update((b"" if first else b",") + data)
                first = False
        hasher.update(b"]")
        logical["omissions.jsonl"] = hasher.hexdigest()
        base = {
            **manifest,
            "logical_output_sha256": logical,
            "output_checksums": {p.name: file_digest(p) for p in stage.iterdir()},
            "schemas": {name: str(schema_for(kind)) for name, (kind, _) in tables.items()},
        }
        content_id = digest(canonical(base))
        final = output_root / content_id
        if final.exists() or final.is_symlink():
            raise SimulationError("ARTIFACT_ALREADY_EXISTS")
        (stage / "strategy_policy_manifest.json").write_bytes(
            canonical({**base, "content_id": content_id})
        )
        checksums = {p.name: file_digest(p) for p in stage.iterdir()}
        (stage / "checksums.json").write_bytes(canonical(checksums))
        try:
            os.rename(stage, final)
        except FileExistsError as exc:
            raise SimulationError("ARTIFACT_ALREADY_EXISTS") from exc
    finally:
        if stage.exists():
            shutil.rmtree(stage)
    return final


def load_policy_artifact(root: Path) -> dict[str, Any]:
    if root.is_symlink() or not root.is_dir():
        raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
    if set(p.name for p in root.iterdir()) != EXPECTED_EIGHT_FILES:
        raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
    if any(
        p.is_symlink() or not p.is_file() or p.resolve().parent != root.resolve()
        for p in root.iterdir()
    ):
        raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
    try:
        checksums = json.loads((root / "checksums.json").read_bytes())
        if set(checksums) != EXPECTED_EIGHT_FILES - {"checksums.json"}:
            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        for name, expected in checksums.items():
            if file_digest(root / name) != expected:
                raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        manifest: dict[str, Any] = json.loads((root / "strategy_policy_manifest.json").read_bytes())
        if manifest["locked_oos_state"] != "SEALED/NOT_EVALUATED":
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        validate_lineage(manifest["lineage"])
        for source in manifest["input_lineage"]:
            if source.get("oos_status") != "SEALED/NOT_EVALUATED":
                raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
            InputLineage.model_validate(source)
        boundaries = {}
        for fold_data in manifest["folds"]:
            fold = DevelopmentFold.model_validate(
                {k: v for k, v in fold_data.items() if k != "path_id"}
            )
            if fold.validation_end >= fold.sealed_start:
                raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
            boundaries[(fold.fold_id, fold_data["path_id"])] = fold.sealed_start
        base = {k: v for k, v in manifest.items() if k != "content_id"}
        if digest(canonical(base)) != manifest["content_id"] or root.name != manifest["content_id"]:
            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        kinds = {
            "policy_candidate_metrics.parquet": "candidates",
            "development_ledger.parquet": "ledger",
            "development_equity.parquet": "equity",
            "event_study_metrics.parquet": "events",
        }
        for name, kind in kinds.items():
            parquet = pq.ParquetFile(root / name)
            if not parquet.schema_arrow.equals(schema_for(kind), check_metadata=True):
                raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")

            def checked_rows(parquet: Any = parquet, kind: str = kind) -> Iterable[dict[str, Any]]:
                for batch in parquet.iter_batches(batch_size=4096, use_threads=False):
                    for row in batch.to_pylist():
                        if kind != "candidates":
                            boundary = boundaries[(row["fold_id"], row["path_id"])]
                            if any(
                                isinstance(value, datetime) and value >= boundary
                                for value in row.values()
                            ):
                                raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
                        yield row

            rows = checked_rows()
            if logical_digest(rows) != manifest["logical_output_sha256"][name]:
                raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        name = "accounting_reconciliation.json"
        value = json.loads((root / name).read_bytes())
        if digest(canonical(value)) != manifest["logical_output_sha256"][name]:
            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        with (root / "omissions.jsonl").open(encoding="utf-8") as stream:

            def checked_omissions() -> Iterable[dict[str, Any]]:
                for line in stream:
                    raw = json.loads(line)
                    threshold = raw["threshold"]
                    if isinstance(threshold, bool) or threshold not in manifest["candidate_grid"]:
                        raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
                    row = LedgerRow.model_validate(
                        {k: v for k, v in raw.items() if k != "threshold"}
                    )
                    boundary = boundaries[(row.fold_id, row.path_id)]
                    if any(
                        stamp is not None and stamp >= boundary
                        for stamp in (
                            row.event_time,
                            row.expiry,
                            row.affected_start,
                            row.affected_end,
                        )
                    ):
                        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
                    yield raw

            if (
                logical_digest(checked_omissions())
                != manifest["logical_output_sha256"]["omissions.jsonl"]
            ):
                raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        expected_outputs = EXPECTED_EIGHT_FILES - {
            "checksums.json",
            "strategy_policy_manifest.json",
        }
        if set(manifest["output_checksums"]) != expected_outputs:
            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        if any(checksums[name] != manifest["output_checksums"][name] for name in expected_outputs):
            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        return manifest
    except (KeyError, TypeError, ValueError, OSError) as exc:
        if isinstance(exc, SimulationError):
            raise
        raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH") from exc
