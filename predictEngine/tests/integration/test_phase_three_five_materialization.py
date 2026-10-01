from __future__ import annotations

import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.data import DataKind
from predict_engine.datasets.preparation import DatasetPreparationService
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.features.contracts import GapProfile
from predict_engine.features.missingness import MissingnessScenario
from tests.support.historian_export import NOW, write_historian_export, write_manifest


def _time(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _multi_month_export(root: Path) -> tuple[datetime, datetime]:
    manifest = write_historian_export(root)
    start = datetime(2026, 9, 30, 22, 58, tzinfo=UTC)
    end = start + timedelta(minutes=185)
    gap_start = start + timedelta(minutes=10)
    gap_end = gap_start + timedelta(minutes=5)
    artifact_document = manifest["artifacts"][0]
    artifact = root / artifact_document["relative_path"]
    schema = pq.read_table(artifact).schema
    template = pq.read_table(artifact).to_pylist()[0]
    rows = []
    for index in range(185):
        open_time = start + timedelta(minutes=index)
        if gap_start <= open_time < gap_end:
            continue
        value = Decimal(100 + index)
        row = dict(template)
        row.update(
            {
                "open_time": open_time,
                "close_time": open_time + timedelta(minutes=1),
                "open": value,
                "high": value + 1,
                "low": value - 1,
                "close": value,
                "base_volume": Decimal("10"),
                "quote_volume": value * 10,
                "trade_count": 10,
                "taker_buy_base_volume": Decimal("6"),
                "taker_buy_quote_volume": value * 6,
                "received_time": open_time + timedelta(minutes=1),
            }
        )
        rows.append(row)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), artifact, compression="zstd")
    artifact_document.update(
        {
            "byte_size": artifact.stat().st_size,
            "row_count": len(rows),
            "min_event_time": _time(start),
            "max_event_time": _time(end - timedelta(minutes=1)),
            "sha256": sha256(artifact.read_bytes()).hexdigest(),
        }
    )
    candle_summary = manifest["selections"][0]
    candle_summary.update(
        {
            "row_count": len(rows),
            "min_event_time": _time(start),
            "max_event_time": _time(end - timedelta(minutes=1)),
            "gaps": [
                {
                    "start": _time(gap_start),
                    "end": _time(gap_end),
                    "reason": "fixture_natural_gap",
                    "gap_id": "fixture-gap-5m",
                }
            ],
        }
    )
    lifecycle = manifest["lifecycle"]
    lifecycle["evaluation_time"] = _time(end)
    lifecycle["common_static_end"] = _time(end)
    for cutoff in lifecycle["selection_static_cutoffs"]:
        cutoff["static_end"] = _time(end)
    manifest["request"]["start"] = _time(start)
    manifest["request"]["end"] = _time(end)
    manifest["request"]["lifecycle"] = deepcopy(lifecycle)
    manifest["snapshot_started_at"] = _time(end)
    manifest["source_cutoff"] = _time(end)
    for symbol, onboard in (("ETHUSDT", start), ("SOLUSDT", start + timedelta(minutes=30))):
        instrument = deepcopy(manifest["instruments"][0])
        instrument["symbol"] = symbol
        instrument["exchange_symbol"] = symbol
        instrument["base_asset"] = symbol.removesuffix("USDT")
        instrument["onboard_time"] = _time(onboard)
        manifest["instruments"].append(instrument)
    write_manifest(root, manifest)
    return start, end


def test_phase_three_five_materialization_is_deterministic_and_auditable(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    start, end = _multi_month_export(source)
    scenario = MissingnessScenario(
        scenario_id="funding_outage_v1",
        expected_gap_profile=GapProfile.MULTI_FAMILY_GAP,
        start=NOW,
        end=end,
        data_types=frozenset({DataKind.FUNDING}),
        symbols=frozenset({"BTCUSDT"}),
    )
    base = DatasetPreparationConfig.canonical().model_copy(
        update={
            "scenarios": (scenario,),
            "max_dataset_bytes": 50_000_000,
        }
    )
    small = base.model_copy(update={"source_batch_rows": 7})
    large = base.model_copy(update={"source_batch_rows": 100_000})
    service = DatasetPreparationService()

    first = service.prepare(
        source,
        tmp_path / "small",
        small,
        code_revision="phase-3.5-integration",
    )
    second = service.prepare(
        source,
        tmp_path / "large",
        large,
        code_revision="phase-3.5-integration",
    )

    assert first.dataset_id == second.dataset_id
    assert first.row_count == second.row_count
    assert first.omitted_count == second.omitted_count
    assert first.dataset_byte_size <= base.max_dataset_bytes
    manifest = json.loads((first.dataset_path / "manifest.json").read_text(encoding="utf-8"))
    coverage = json.loads((first.dataset_path / "coverage.json").read_text(encoding="utf-8"))
    source_copy = (first.dataset_path / "source-manifest.json").read_bytes()
    table = pq.read_table(first.dataset_path / "dataset.parquet")

    assert set(table.column("horizon_minutes").to_pylist()) == {5, 15, 60}
    assert "interval_seconds" not in table.column_names
    assert manifest["target_instruments"] == ["binance:usd_m_perpetual:BTCUSDT"]
    assert manifest["context_instruments"] == [
        "binance:usd_m_perpetual:ETHUSDT",
        "binance:usd_m_perpetual:SOLUSDT",
    ]
    assert manifest["source_manifest_sha256"] == sha256(source_copy).hexdigest()
    assert manifest["logical_rows_sha256"] == json.loads(
        (second.dataset_path / "manifest.json").read_text(encoding="utf-8")
    )["logical_rows_sha256"]
    assert coverage["candidate_decision_count"] > 0
    assert coverage["omission_reason_counts"] == {}
    candle = next(item for item in coverage["selections"] if item["data_type"] == "candles")
    assert candle["anomaly_segment_count"] == 1
    sol = next(item for item in coverage["instruments"] if item["symbol"] == "SOLUSDT")
    assert sol["pre_onboard_seconds"] == 1800
    assert start.month != (start + timedelta(hours=2)).month
    serialized = json.dumps(manifest, sort_keys=True)
    assert "primary" not in serialized
    assert "fallback" not in serialized
    assert "model_input_contract" not in serialized

    rows = table.to_pylist()
    grouped: dict[str, list[dict[str, object]]] = {}
    for row in rows:
        grouped.setdefault(row["base_example_id"], []).append(row)
    assert any(len(items) == 2 for items in grouped.values())
    assert all(
        len(
            {
                (
                    item["target_direction"],
                    item["target_forward_return"],
                    item["target_realized_risk"],
                )
                for item in items
            }
        )
        == 1
        for items in grouped.values()
    )
