from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

NOW = datetime(2026, 9, 27, tzinfo=UTC)
END = NOW + timedelta(minutes=1)
_TEXT = pa.string()
_TIME = pa.timestamp("us", tz="UTC")
_DECIMAL = pa.decimal128(38, 18)
_RATE = pa.decimal128(30, 18)


def canonical_json_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def read_manifest(root: Path) -> dict[str, Any]:
    return json.loads((root / "manifest.json").read_text(encoding="utf-8"))


def write_manifest(root: Path, manifest: dict[str, Any]) -> None:
    (root / "manifest.json").write_bytes(canonical_json_bytes(manifest))


def write_historian_export(root: Path) -> dict[str, Any]:
    root.mkdir(parents=True, exist_ok=True)
    export_id = UUID("11111111-1111-1111-1111-111111111111")
    instrument = _instrument()
    definitions = (
        (
            "candles",
            "candles.v1",
            "open_time",
            {"data_type": "candles", "instrument": _key(), "interval_seconds": 60},
            _schema(
                "candles.v1",
                "open_time",
                (
                    ("exchange", _TEXT, False),
                    ("market_type", _TEXT, False),
                    ("symbol", _TEXT, False),
                    ("interval_seconds", pa.int32(), False),
                    ("open_time", _TIME, False),
                    ("close_time", _TIME, False),
                    ("open", _DECIMAL, False),
                    ("high", _DECIMAL, False),
                    ("low", _DECIMAL, False),
                    ("close", _DECIMAL, False),
                    ("base_volume", _DECIMAL, False),
                    ("quote_volume", _DECIMAL, True),
                    ("trade_count", pa.int64(), True),
                    ("taker_buy_base_volume", _DECIMAL, True),
                    ("taker_buy_quote_volume", _DECIMAL, True),
                    ("is_closed", pa.bool_(), False),
                    ("source", _TEXT, False),
                    ("received_time", _TIME, False),
                ),
            ),
            {
                "exchange": "binance",
                "market_type": "usd_m_perpetual",
                "symbol": "BTCUSDT",
                "interval_seconds": 60,
                "open_time": NOW,
                "close_time": END,
                "open": Decimal("100"),
                "high": Decimal("102"),
                "low": Decimal("99"),
                "close": Decimal("101"),
                "base_volume": Decimal("10"),
                "quote_volume": Decimal("1005"),
                "trade_count": 5,
                "taker_buy_base_volume": Decimal("6"),
                "taker_buy_quote_volume": Decimal("603"),
                "is_closed": True,
                "source": "binance_archive",
                "received_time": END,
            },
        ),
        (
            "funding",
            "funding.v1",
            "funding_time",
            {"data_type": "funding", "instrument": _key()},
            _schema(
                "funding.v1",
                "funding_time",
                (
                    ("exchange", _TEXT, False),
                    ("market_type", _TEXT, False),
                    ("symbol", _TEXT, False),
                    ("funding_time", _TIME, False),
                    ("funding_rate", _RATE, False),
                    ("mark_price", _DECIMAL, True),
                    ("index_price", _DECIMAL, True),
                    ("funding_interval_minutes", pa.int32(), True),
                    ("source", _TEXT, False),
                    ("received_time", _TIME, False),
                ),
            ),
            {
                "exchange": "binance",
                "market_type": "usd_m_perpetual",
                "symbol": "BTCUSDT",
                "funding_time": NOW,
                "funding_rate": Decimal("0.0001"),
                "mark_price": Decimal("101"),
                "index_price": Decimal("100.9"),
                "funding_interval_minutes": 480,
                "source": "binance_rest",
                "received_time": END,
            },
        ),
        (
            "open_interest",
            "open_interest.v1",
            "sample_time",
            {
                "data_type": "open_interest",
                "instrument": _key(),
                "resolution_seconds": 60,
            },
            _schema(
                "open_interest.v1",
                "sample_time",
                (
                    ("exchange", _TEXT, False),
                    ("market_type", _TEXT, False),
                    ("symbol", _TEXT, False),
                    ("resolution_seconds", pa.int32(), False),
                    ("sample_time", _TIME, False),
                    ("open_interest", _DECIMAL, False),
                    ("open_interest_value", _DECIMAL, True),
                    ("source", _TEXT, False),
                    ("received_time", _TIME, False),
                ),
            ),
            {
                "exchange": "binance",
                "market_type": "usd_m_perpetual",
                "symbol": "BTCUSDT",
                "resolution_seconds": 60,
                "sample_time": NOW,
                "open_interest": Decimal("50"),
                "open_interest_value": Decimal("5050"),
                "source": "binance_rest",
                "received_time": END,
            },
        ),
        (
            "market_statistics",
            "market_statistics.v1",
            "start_time",
            {
                "data_type": "market_statistics",
                "instrument": _key(),
                "duration_code": "PT1M",
                "feature_schema_version": 1,
            },
            _schema(
                "market_statistics.v1",
                "start_time",
                (
                    ("exchange", _TEXT, False),
                    ("market_type", _TEXT, False),
                    ("symbol", _TEXT, False),
                    ("duration_code", _TEXT, False),
                    ("start_time", _TIME, False),
                    ("end_time", _TIME, False),
                    ("feature_schema_version", pa.int32(), False),
                    ("source_cutoff", _TIME, False),
                    ("computed_at", _TIME, False),
                    ("is_final", pa.bool_(), False),
                    ("features_json", _TEXT, False),
                    ("coverage_json", _TEXT, False),
                ),
            ),
            {
                "exchange": "binance",
                "market_type": "usd_m_perpetual",
                "symbol": "BTCUSDT",
                "duration_code": "PT1M",
                "start_time": NOW,
                "end_time": END,
                "feature_schema_version": 1,
                "source_cutoff": END,
                "computed_at": END,
                "is_final": True,
                "features_json": "{}",
                "coverage_json": "{}",
            },
        ),
    )
    artifacts: list[dict[str, Any]] = []
    selections: list[dict[str, Any]] = []
    schemas: list[dict[str, Any]] = []
    semantics: list[dict[str, Any]] = []
    cutoffs: list[dict[str, Any]] = []
    for index, (data_type, schema_name, membership, selection, schema, row) in enumerate(
        definitions
    ):
        artifact_id = uuid4()
        relative_path = f"{data_type}/part-{index:05d}.parquet"
        path = root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([row], schema=schema), path, compression="zstd")
        artifacts.append(
            {
                "id": str(artifact_id),
                "data_type": data_type,
                "relative_path": relative_path,
                "partition_values": {},
                "byte_size": path.stat().st_size,
                "row_count": 1,
                "min_event_time": _time(NOW),
                "max_event_time": _time(NOW),
                "sha256": sha256(path.read_bytes()).hexdigest(),
                "schema_name": schema_name,
                "schema_version": 1,
            }
        )
        selections.append(
            {
                "selection": selection,
                "row_count": 1,
                "min_event_time": _time(NOW),
                "max_event_time": _time(NOW),
                "gaps": [],
                "artifact_ids": [str(artifact_id)],
            }
        )
        semantics.append(
            {
                "selection": selection,
                "membership_field": membership,
                "source": "authoritative",
                "finality": "final",
                "fallback": False,
                "interpolation": False,
            }
        )
        cutoffs.append(
            {
                "selection_key": f"selection-{index}",
                "static_end": _time(END),
                "constrains_common_end": data_type in {"candles", "market_statistics"},
                "state": "static",
            }
        )
        schemas.append(_manifest_schema(schema_name, membership, schema))

    lifecycle = {
        "profile_name": "training_full_v1",
        "profile_version": 1,
        "evaluation_time": _time(END),
        "common_static_end": _time(END),
        "selection_static_cutoffs": cutoffs,
        "static_policy": {
            "candle_delay_seconds": 0,
            "funding_delay_seconds": 0,
            "open_interest_delay_seconds": 0,
            "statistics_delay_seconds": 0,
            "daily_archive_grace_seconds": 259200,
            "monthly_archive_grace_seconds": 864000,
        },
    }
    request = {
        "version": 2,
        "start": _time(NOW),
        "end": _time(END),
        "selections": [item[3] for item in definitions],
        "splits": [],
        "lifecycle": lifecycle,
    }
    manifest = {
        "version": 2,
        "export_id": str(export_id),
        "request": request,
        "snapshot_started_at": _time(END),
        "source_cutoff": _time(END),
        "software_versions": {
            "historian": "0.1.0",
            "postgresql": "17",
            "timescaledb": "2",
            "pyarrow": "21",
        },
        "instruments": [instrument],
        "schemas": schemas,
        "source_semantics": semantics,
        "splits": [],
        "selections": selections,
        "artifacts": artifacts,
        "lifecycle": lifecycle,
    }
    write_manifest(root, manifest)
    return manifest


def _schema(
    name: str,
    membership: str,
    fields: tuple[tuple[str, pa.DataType, bool], ...],
) -> pa.Schema:
    metadata = {
        b"historian.schema": name.encode(),
        b"historian.schema_version": b"1",
        b"historian.membership_field": membership.encode(),
        b"historian.timezone": b"UTC",
        b"historian.decimal_encoding": b"arrow_decimal",
    }
    return pa.schema(
        [
            pa.field(field_name, data_type, nullable=nullable)
            for field_name, data_type, nullable in fields
        ],
        metadata=metadata,
    )


def _manifest_schema(name: str, membership: str, schema: pa.Schema) -> dict[str, Any]:
    return {
        "name": name,
        "version": 1,
        "membership_field": membership,
        "fields": [
            {"name": field.name, "arrow_type": str(field.type), "nullable": field.nullable}
            for field in schema
        ],
    }


def _key() -> dict[str, str]:
    return {
        "exchange": "binance",
        "market_type": "usd_m_perpetual",
        "symbol": "BTCUSDT",
    }


def _instrument() -> dict[str, Any]:
    return {
        **_key(),
        "exchange_symbol": "BTCUSDT",
        "base_asset": "BTC",
        "quote_asset": "USDT",
        "margin_asset": "USDT",
        "contract_type": "perpetual",
        "contract_size": None,
        "status": "trading",
        "price_precision": 2,
        "quantity_precision": 3,
        "tick_size": "0.10",
        "step_size": "0.001",
        "min_qty": "0.001",
        "max_qty": "1000",
        "min_notional": "5",
        "funding_interval_minutes": 480,
        "onboard_time": _time(NOW - timedelta(days=365)),
        "delivery_time": None,
        "metadata_observed_at": _time(NOW),
    }


def _time(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")
