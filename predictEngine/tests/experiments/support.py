import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import pyarrow as pa
import pyarrow.parquet as pq

from predict_engine.datasets.artifacts import _arrow_schema, _json_bytes
from predict_engine.labels.contracts import CostModelConfig, LabelConfig

CORE = (
    "return_1m",
    "return_5m",
    "return_15m",
    "return_60m",
    "vol_5m",
    "vol_15m",
    "vol_60m",
    "range_1m",
    "log_quote_volume_1m",
    "volume_ratio_5m",
    "vwap_distance_1m",
    "imbalance_1m",
    "imbalance_5m",
    "imbalance_15m",
)
ROBUST = (
    "vol_5m",
    "vol_15m",
    "vol_60m",
    "range_1m",
    "log_quote_volume_1m",
    "volume_ratio_5m",
    "imbalance_1m",
    "imbalance_5m",
)
START = datetime(2026, 1, 1, 1, tzinfo=UTC)


def row_at(time, **changes):
    horizon = changes.get("horizon_minutes", 5)
    identity = json.dumps(
        ["binance", "usd_m_perpetual", "BTCUSDT", time.isoformat(), horizon, "label_v1"],
        separators=(",", ":"),
    )
    row = {
        "base_example_id": sha256(identity.encode()).hexdigest(),
        "feature_variant_id": f"v-{time.isoformat()}",
        "variant_kind": "natural_gap",
        "missingness_scenario_id": None,
        "exchange": "binance",
        "market_type": "usd_m_perpetual",
        "symbol": "BTCUSDT",
        "decision_time": time,
        "horizon_minutes": horizon,
        "feature_set_version": "market_v1",
        "quality_tier": "minimal",
        "gap_profile": "multi_family_gap",
        "quality_reasons": "[]",
        "anchor_time": time,
        "target_direction": "up",
        "target_forward_return": 0.003,
        "target_realized_risk": 0.002,
        "direction_threshold_return": 0.0015,
        "entry_price": "100",
        "exit_price": "100.3",
        "label_end_time": time + timedelta(minutes=horizon + 1),
        "execution_proxy": "next_minute_vwap_v1",
    }
    for index, name in enumerate(CORE):
        row.update(
            {
                f"f__{name}": 0.01 + index * 0.01,
                f"m__{name}": False,
                f"a__{name}": 60.0,
                f"c__{name}": 1.0,
                f"sq__{name}": "verified",
            }
        )
    row.update(changes)
    return row


def write_dataset(root, rows):
    root.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=_arrow_schema(rows[0]))
    pq.write_table(table, root / "dataset.parquet", compression="zstd", row_group_size=10)
    (root / "omissions.jsonl").write_bytes(b"")
    (root / "coverage.json").write_bytes(b"{}")
    (root / "source-manifest.json").write_bytes(b'{"schema_version":2,"export_id":"fixture"}')

    def digest(name):
        return sha256((root / name).read_bytes()).hexdigest()

    horizons = sorted({r["horizon_minutes"] for r in rows})
    labels = LabelConfig(horizons_minutes=tuple(horizons))
    costs = CostModelConfig()
    manifest = {
        "schema_version": 4,
        "dataset_id": "test-dataset",
        "source_snapshot_id": "fixture",
        "code_revision": "producer-revision",
        "missingness_scenario_set_version": "gap_scenarios_v1",
        "feature_set_version": "market_v1",
        "label_set_version": "label_v1",
        "decision_policy_version": "feature_as_of_v1",
        "cost_model_version": "research_cost_v1",
        "execution_proxy": "next_minute_vwap_v1",
        "horizons_minutes": horizons,
        "effective_lookahead_minutes": max(horizons) + 1,
        "row_count": len(rows),
        "omitted_count": 0,
        "variant_kind_counts": {"natural_gap": len(rows)},
        "gap_profile_counts": {},
        "joint_distribution_counts": {},
        "scenario_ids": [],
        "instruments": ["binance:usd_m_perpetual:BTCUSDT"],
        "target_instruments": ["binance:usd_m_perpetual:BTCUSDT"],
        "context_instruments": [],
        "decision_start": min(r["decision_time"] for r in rows).isoformat(),
        "decision_end": max(r["decision_time"] for r in rows).isoformat(),
        "label_config_sha256": sha256(_json_bytes(labels.model_dump(mode="json"))).hexdigest(),
        "cost_config_sha256": sha256(_json_bytes(costs.model_dump(mode="json"))).hexdigest(),
        "logical_rows_sha256": "fixture",
        "logical_omissions_sha256": digest("omissions.jsonl"),
        "parquet_sha256": digest("dataset.parquet"),
        "omissions_file_sha256": digest("omissions.jsonl"),
        "coverage_sha256": digest("coverage.json"),
        "source_manifest_sha256": digest("source-manifest.json"),
        "columns": table.column_names,
        "compression": "zstd",
        "max_dataset_bytes": 26843545600,
        "component_byte_sizes": {},
        "dataset_byte_size": 0,
    }
    for _ in range(12):
        (root / "manifest.json").write_bytes(_json_bytes(manifest))
        sizes = {p.name: p.stat().st_size for p in root.iterdir()}
        if sizes == manifest["component_byte_sizes"]:
            break
        manifest["component_byte_sizes"] = sizes
        manifest["dataset_byte_size"] = sum(sizes.values())
    return root


def config_for(root, config_data):
    from predict_engine.experiments.contracts import ExperimentConfig

    assert (root / "manifest.json").is_file()
    return ExperimentConfig.model_validate(config_data)
