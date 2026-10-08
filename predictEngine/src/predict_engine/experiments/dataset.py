from __future__ import annotations

from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.dataset as ds  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import DatasetManifest, _sha256
from predict_engine.experiments.contracts import DatasetRef, ExperimentConfig, ExperimentError

PACKAGE = (
    "dataset.parquet",
    "manifest.json",
    "omissions.jsonl",
    "coverage.json",
    "source-manifest.json",
)
KEY_COLUMNS = (
    "base_example_id",
    "feature_variant_id",
    "exchange",
    "market_type",
    "symbol",
    "decision_time",
    "horizon_minutes",
    "label_end_time",
    "execution_proxy",
    "feature_set_version",
    "variant_kind",
    "missingness_scenario_id",
)


def verify_dataset(root: Path) -> DatasetRef:
    root = root.resolve()
    if set(p.name for p in root.iterdir()) != set(PACKAGE):
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    if any((root / name).is_symlink() for name in PACKAGE):
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    try:
        manifest = DatasetManifest.model_validate_json((root / "manifest.json").read_bytes())
    except ValueError as error:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH") from error
    if manifest.schema_version != 4:
        raise ExperimentError("UNSUPPORTED_DATASET_SCHEMA")
    hashes = {
        "dataset.parquet": manifest.parquet_sha256,
        "omissions.jsonl": manifest.omissions_file_sha256,
        "coverage.json": manifest.coverage_sha256,
        "source-manifest.json": manifest.source_manifest_sha256,
    }
    for name, expected in hashes.items():
        if not expected or _sha256(root / name) != expected:
            raise ExperimentError("DATASET_CHECKSUM_MISMATCH")
    sizes = {name: (root / name).stat().st_size for name in PACKAGE}
    if sizes != manifest.component_byte_sizes or sum(sizes.values()) != manifest.dataset_byte_size:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    if sum(sizes.values()) > (manifest.max_dataset_bytes or 0):
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    parquet = pq.ParquetFile(root / "dataset.parquet")
    schema = parquet.schema_arrow
    if tuple(schema.names) != manifest.columns:
        raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
    if parquet.metadata.num_rows != manifest.row_count:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    for field in schema:
        name, kind = field.name, field.type
        if name in ("decision_time", "anchor_time", "label_end_time"):
            valid = pa.types.is_timestamp(kind) and kind.tz == "UTC" and kind.unit == "us"
        elif name.startswith("m__"):
            valid = pa.types.is_boolean(kind)
        elif name.startswith(("f__", "a__", "c__", "fc__")) or name in (
            "target_forward_return",
            "target_realized_risk",
            "direction_threshold_return",
        ):
            valid = pa.types.is_float64(kind)
        elif name == "horizon_minutes":
            valid = pa.types.is_int32(kind)
        else:
            valid = pa.types.is_string(kind)
        if not valid:
            raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
    if not set(KEY_COLUMNS).issubset(schema.names):
        raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
    if manifest.effective_lookahead_minutes != max(manifest.horizons_minutes) + 1:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    return DatasetRef(root, manifest)


def verify_config(ref: DatasetRef, config: ExperimentConfig) -> None:
    from predict_engine.datasets.artifacts import _json_bytes

    cost_hash = sha256(_json_bytes(config.costs.model_dump(mode="json"))).hexdigest()
    if config.dataset_id != ref.manifest.dataset_id or cost_hash != ref.manifest.cost_config_sha256:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    end = ref.manifest.decision_end + timedelta(minutes=1)
    if not ref.manifest.decision_start < config.folds.locked_oos_start < end:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    if config.folds.locked_oos_end != end:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    for contract in config.contracts:
        if contract.feature_version != ref.manifest.feature_set_version:
            raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
        if contract.horizon_minutes not in ref.manifest.horizons_minutes:
            raise ExperimentError("DATASET_MANIFEST_MISMATCH")
        if not set(contract.assessor_columns + contract.predictor_columns).issubset(
            ref.manifest.columns
        ):
            raise ExperimentError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")


class DevelopmentReader:
    def __init__(self, ref: DatasetRef, locked_oos_start: datetime) -> None:
        self.ref = ref
        self.locked_oos_start = locked_oos_start

    def scan(self, start: datetime, end: datetime, columns: tuple[str, ...]) -> Any:
        if end > self.locked_oos_start or start >= self.locked_oos_start:
            raise ExperimentError("LOCKED_OOS_ACCESS_DENIED")
        if start >= end or start.tzinfo is None or end.tzinfo is None:
            raise ExperimentError("FOLD_LEAKAGE_DETECTED")
        required = tuple(dict.fromkeys((*columns, *KEY_COLUMNS)))
        dataset = ds.dataset(self.ref.root / "dataset.parquet", format="parquet")
        predicate = (ds.field("decision_time") >= start) & (ds.field("decision_time") < end)
        table = dataset.to_table(columns=list(required), filter=predicate, use_threads=False)
        seen: set[tuple[str, str]] = set()
        manifest = self.ref.manifest
        for batch in table.select(KEY_COLUMNS).to_batches(max_chunksize=4096):
            for row in batch.to_pylist():
                key = row["base_example_id"], row["feature_variant_id"]
                if key in seen:
                    raise ExperimentError("FOLD_LEAKAGE_DETECTED")
                seen.add(key)
                time, horizon = row["decision_time"], row["horizon_minutes"]
                instrument = f"{row['exchange']}:{row['market_type']}:{row['symbol']}"
                if (
                    time is None
                    or horizon not in manifest.horizons_minutes
                    or row["label_end_time"] != time + timedelta(minutes=horizon + 1)
                    or time.second != 0
                    or time.microsecond != 0
                    or row["execution_proxy"] != manifest.execution_proxy
                    or row["feature_set_version"] != manifest.feature_set_version
                    or instrument not in manifest.instruments
                ):
                    raise ExperimentError("DATASET_MANIFEST_MISMATCH")
                if row["variant_kind"] not in ("original", "natural_gap", "simulated_gap") or (
                    (row["variant_kind"] == "simulated_gap")
                    != (row["missingness_scenario_id"] is not None)
                ):
                    raise ExperimentError("DATASET_MANIFEST_MISMATCH")
        return table.select(columns)
