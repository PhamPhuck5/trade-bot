from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from json import dumps
from math import isnan
from os import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from pydantic import Field

from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.datasets.contracts import DatasetBuildResult, DatasetExample
from predict_engine.labels.contracts import CostModelConfig, LabelConfig


class DatasetArtifactError(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class DatasetLineage(FrozenModel):
    source_snapshot_id: str = Field(min_length=1)
    code_revision: str = Field(min_length=1)
    missingness_scenario_set_version: str = Field(
        default="gap_scenarios_v1",
        min_length=1,
    )
    target_instruments: tuple[str, ...] = ()
    context_instruments: tuple[str, ...] = ()
    source_artifact_checksums: dict[str, str] = Field(default_factory=dict)


class DatasetManifest(FrozenModel):
    schema_version: int = 3
    dataset_id: str
    source_snapshot_id: str
    code_revision: str
    missingness_scenario_set_version: str
    feature_set_version: str
    label_set_version: str
    decision_policy_version: str
    cost_model_version: str
    execution_proxy: str
    horizons_minutes: tuple[int, ...]
    effective_lookahead_minutes: int
    row_count: int
    omitted_count: int
    variant_kind_counts: dict[str, int]
    gap_profile_counts: dict[str, int]
    joint_distribution_counts: dict[str, int]
    scenario_ids: tuple[str, ...]
    instruments: tuple[str, ...]
    decision_start: UtcDateTime
    decision_end: UtcDateTime
    label_config_sha256: str
    cost_config_sha256: str
    logical_rows_sha256: str
    logical_omissions_sha256: str
    parquet_sha256: str
    omissions_file_sha256: str
    columns: tuple[str, ...]
    dataset_byte_size: int | None = None
    component_byte_sizes: dict[str, int] = Field(default_factory=dict)
    coverage_sha256: str | None = None
    source_manifest_sha256: str | None = None
    compression: str | None = None
    max_dataset_bytes: int | None = None
    available_bytes_at_preflight: int | None = None
    available_bytes_after_publish: int | None = None
    target_instruments: tuple[str, ...] = ()
    context_instruments: tuple[str, ...] = ()
    source_artifact_checksums: dict[str, str] = Field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class DatasetArtifact:
    root: Path
    parquet_path: Path
    omissions_path: Path
    manifest_path: Path
    manifest: DatasetManifest
    coverage_path: Path | None = None
    source_manifest_path: Path | None = None


def _canonical(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: _canonical(value[key]) for key in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    return value


def _json_bytes(value: Any) -> bytes:
    return dumps(
        _canonical(value),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _sha256(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _instrument_name(example: DatasetExample) -> str:
    item = example.feature.instrument
    return f"{item.exchange}:{item.market_type}:{item.symbol}"


def flatten_example(example: DatasetExample) -> dict[str, Any]:
    feature = example.feature
    target = example.targets
    row: dict[str, Any] = {
        "base_example_id": example.base_example_id,
        "feature_variant_id": example.feature_variant_id,
        "variant_kind": str(example.variant_kind),
        "missingness_scenario_id": example.missingness_scenario_id,
        "exchange": feature.instrument.exchange,
        "market_type": str(feature.instrument.market_type),
        "symbol": feature.instrument.symbol,
        "decision_time": feature.as_of,
        "horizon_minutes": target.horizon_minutes,
        "feature_set_version": feature.feature_set_version,
        "quality_tier": str(feature.quality_tier),
        "gap_profile": str(feature.gap_profile),
        "quality_reasons": dumps(
            list(feature.quality_reasons),
            separators=(",", ":"),
        ),
        "anchor_time": feature.anchor_time,
        "target_direction": str(target.direction),
        "target_forward_return": target.forward_return,
        "target_realized_risk": target.realized_risk,
        "direction_threshold_return": target.direction_threshold_return,
        "entry_price": str(target.entry_price),
        "exit_price": str(target.exit_price),
        "label_end_time": target.label_end_time,
        "execution_proxy": str(target.proxy),
    }
    for name in sorted(feature.values):
        value = feature.values[name]
        row[f"f__{name}"] = None if isnan(value) else value
        row[f"m__{name}"] = feature.missing[name]
        row[f"a__{name}"] = feature.ages_seconds[name]
        row[f"c__{name}"] = feature.feature_coverage[name]
        row[f"sq__{name}"] = str(feature.feature_source_quality[name])
    for family in sorted(feature.family_coverage, key=str):
        row[f"fc__{family}"] = feature.family_coverage[family]
    return row


def _arrow_schema(row: dict[str, Any]) -> pa.Schema:
    timestamp_columns = {"anchor_time", "decision_time", "label_end_time"}
    integer_columns = {"horizon_minutes"}
    float_columns = {
        "target_forward_return",
        "target_realized_risk",
        "direction_threshold_return",
    }
    fields: list[pa.Field] = []
    for name in row:
        if name in timestamp_columns:
            data_type = pa.timestamp("us", tz="UTC")
        elif name in integer_columns:
            data_type = pa.int32()
        elif name in float_columns or name.startswith(("f__", "a__", "c__", "fc__")):
            data_type = pa.float64()
        elif name.startswith("m__"):
            data_type = pa.bool_()
        else:
            data_type = pa.string()
        fields.append(pa.field(name, data_type, nullable=True))
    return pa.schema(fields)


class DatasetWriter:
    def write(
        self,
        result: DatasetBuildResult,
        output_root: Path,
        labels: LabelConfig,
        costs: CostModelConfig,
        lineage: DatasetLineage,
    ) -> DatasetArtifact:
        if not result.examples:
            raise DatasetArtifactError("dataset_has_no_examples")
        if result.label_config != labels:
            raise DatasetArtifactError("dataset_label_config_mismatch")
        if result.cost_config != costs:
            raise DatasetArtifactError("dataset_cost_config_mismatch")
        feature_versions = {
            item.feature.feature_set_version for item in result.examples
        }
        feature_columns = {item.feature.columns for item in result.examples}
        if len(feature_versions) != 1 or len(feature_columns) != 1:
            raise DatasetArtifactError("dataset_feature_schema_mixed")
        rows = [flatten_example(item) for item in result.examples]
        if any(tuple(row) != tuple(rows[0]) for row in rows[1:]):
            raise DatasetArtifactError("dataset_feature_schema_mixed")
        logical_digest = sha256(_json_bytes(rows)).hexdigest()
        omission_rows = [item.model_dump(mode="json") for item in result.omissions]
        omissions_digest = sha256(_json_bytes(omission_rows)).hexdigest()
        label_config_digest = sha256(
            _json_bytes(labels.model_dump(mode="json"))
        ).hexdigest()
        cost_config_digest = sha256(
            _json_bytes(costs.model_dump(mode="json"))
        ).hexdigest()
        identity = {
            "source_snapshot_id": lineage.source_snapshot_id,
            "code_revision": lineage.code_revision,
            "missingness_scenario_set_version": (
                lineage.missingness_scenario_set_version
            ),
            "feature_set_version": next(iter(feature_versions)),
            "label_config": labels.model_dump(mode="json"),
            "cost_config": costs.model_dump(mode="json"),
            "logical_rows_sha256": logical_digest,
            "logical_omissions_sha256": omissions_digest,
        }
        dataset_id = sha256(_json_bytes(identity)).hexdigest()[:24]
        output_root.mkdir(parents=True, exist_ok=True)
        target = output_root / dataset_id
        if target.exists():
            raise DatasetArtifactError("dataset_artifact_exists")
        with TemporaryDirectory(dir=output_root) as temporary:
            staging = Path(temporary) / dataset_id
            staging.mkdir()
            parquet_path = staging / "dataset.parquet"
            omissions_path = staging / "omissions.jsonl"
            manifest_path = staging / "manifest.json"
            table = pa.Table.from_pylist(rows, schema=_arrow_schema(rows[0]))
            pq.write_table(table, parquet_path, compression="zstd")
            omissions_path.write_bytes(
                b"".join(_json_bytes(item) + b"\n" for item in omission_rows)
            )
            decision_times = [item.feature.as_of for item in result.examples]
            manifest = DatasetManifest(
                dataset_id=dataset_id,
                source_snapshot_id=lineage.source_snapshot_id,
                code_revision=lineage.code_revision,
                missingness_scenario_set_version=(
                    lineage.missingness_scenario_set_version
                ),
                feature_set_version=next(iter(feature_versions)),
                label_set_version=labels.version,
                decision_policy_version=labels.decision_policy_version,
                cost_model_version=costs.version,
                execution_proxy=str(labels.execution_proxy),
                horizons_minutes=labels.horizons_minutes,
                effective_lookahead_minutes=(
                    labels.effective_lookahead_minutes
                ),
                row_count=len(rows),
                omitted_count=len(result.omissions),
                variant_kind_counts=dict(
                    sorted(
                        Counter(
                            str(item.variant_kind) for item in result.examples
                        ).items()
                    )
                ),
                gap_profile_counts=dict(
                    sorted(
                        Counter(
                            str(item.feature.gap_profile)
                            for item in result.examples
                        ).items()
                    )
                ),
                joint_distribution_counts=dict(
                    sorted(
                        Counter(
                            ";".join(
                                (
                                    f"horizon={item.targets.horizon_minutes}",
                                    f"quality={item.feature.quality_tier}",
                                    f"gap={item.feature.gap_profile}",
                                    f"variant={item.variant_kind}",
                                )
                            )
                            for item in result.examples
                        ).items()
                    )
                ),
                scenario_ids=tuple(
                    sorted(
                        {
                            item.missingness_scenario_id
                            for item in result.examples
                            if item.missingness_scenario_id is not None
                        }
                    )
                ),
                instruments=tuple(
                    sorted({_instrument_name(item) for item in result.examples})
                ),
                decision_start=min(decision_times),
                decision_end=max(decision_times),
                label_config_sha256=label_config_digest,
                cost_config_sha256=cost_config_digest,
                logical_rows_sha256=logical_digest,
                logical_omissions_sha256=omissions_digest,
                parquet_sha256=_sha256(parquet_path),
                omissions_file_sha256=_sha256(omissions_path),
                columns=tuple(rows[0]),
            )
            manifest_path.write_bytes(
                _json_bytes(manifest.model_dump(mode="json")) + b"\n"
            )
            replace(staging, target)
        return DatasetArtifact(
            root=target,
            parquet_path=target / "dataset.parquet",
            omissions_path=target / "omissions.jsonl",
            manifest_path=target / "manifest.json",
            manifest=manifest,
        )
