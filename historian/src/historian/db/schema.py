"""Startup verification for the migration-owned database contract."""

from __future__ import annotations

import asyncpg


class SchemaVerificationError(RuntimeError):
    """Raised when the live database does not match required structural invariants."""


_REQUIRED_COLUMNS: dict[str, frozenset[str]] = {
    "schema_migrations": frozenset({"version", "name", "sha256", "applied_at"}),
    "instruments": frozenset(
        {
            "id",
            "exchange",
            "market_type",
            "symbol",
            "exchange_symbol",
            "base_asset",
            "quote_asset",
            "margin_asset",
            "contract_type",
            "contract_size",
            "status",
            "price_precision",
            "quantity_precision",
            "tick_size",
            "step_size",
            "min_qty",
            "max_qty",
            "min_notional",
            "funding_interval_minutes",
            "onboard_time",
            "delivery_time",
            "metadata",
            "created_at",
        }
    ),
    "instrument_metadata_observations": frozenset(
        {
            "id",
            "instrument_id",
            "observed_at",
            "content_hash",
            "status",
            "price_precision",
            "quantity_precision",
            "tick_size",
            "step_size",
            "min_qty",
            "max_qty",
            "min_notional",
            "contract_size",
            "funding_interval_minutes",
            "metadata",
            "ingested_at",
        }
    ),
    "collector_checkpoints": frozenset(
        {
            "stream_key",
            "instrument_id",
            "feed_type",
            "last_event_time",
            "last_native_sequence",
            "checkpoint",
            "updated_at",
        }
    ),
    "ingestion_gaps": frozenset(
        {
            "id",
            "stream_key",
            "instrument_id",
            "feed_type",
            "gap_start",
            "gap_end",
            "first_sequence",
            "last_sequence",
            "status",
            "reason",
            "attempt_count",
            "next_attempt_at",
            "last_error",
            "created_at",
            "updated_at",
            "resolved_at",
        }
    ),
    "archive_imports": frozenset(
        {
            "id",
            "instrument_id",
            "data_type",
            "resolution",
            "period_kind",
            "period_start",
            "period_end",
            "source_url",
            "content_length",
            "expected_sha256",
            "actual_sha256",
            "status",
            "row_count",
            "min_event_time",
            "max_event_time",
            "first_native_sequence",
            "last_native_sequence",
            "processed_through",
            "attempt_count",
            "next_attempt_at",
            "last_error",
            "created_at",
            "updated_at",
            "completed_at",
        }
    ),
    "statistics_retention_state": frozenset(
        {"instrument_id", "duration_code", "feature_schema_version", "eol_through", "updated_at"}
    ),
    "raw_trade_retention_state": frozenset({"instrument_id", "retained_from", "updated_at"}),
    "dataset_exports": frozenset(
        {
            "id",
            "status",
            "request",
            "progress",
            "manifest",
            "snapshot_started_at",
            "source_cutoff",
            "claimed_at",
            "heartbeat_at",
            "attempt_count",
            "next_attempt_at",
            "last_error",
            "created_at",
            "updated_at",
            "completed_at",
            "deleted_at",
        }
    ),
    "dataset_artifacts": frozenset(
        {
            "id",
            "export_id",
            "data_type",
            "relative_path",
            "partition_values",
            "byte_size",
            "row_count",
            "min_event_time",
            "max_event_time",
            "sha256",
            "created_at",
            "deleted_at",
        }
    ),
    "market_trades": frozenset(
        {
            "instrument_id",
            "event_time",
            "native_aggregate_id",
            "first_native_trade_id",
            "last_native_trade_id",
            "price",
            "quantity",
            "quote_quantity",
            "buyer_is_maker",
            "source",
            "received_time",
            "ingested_time",
        }
    ),
    "market_candles": frozenset(
        {
            "instrument_id",
            "interval_seconds",
            "open_time",
            "close_time",
            "open",
            "high",
            "low",
            "close",
            "base_volume",
            "quote_volume",
            "trade_count",
            "taker_buy_base_volume",
            "taker_buy_quote_volume",
            "is_closed",
            "source",
            "source_priority",
            "received_time",
            "ingested_time",
        }
    ),
    "funding_rates": frozenset(
        {
            "instrument_id",
            "funding_time",
            "funding_rate",
            "mark_price",
            "index_price",
            "funding_interval_minutes",
            "source",
            "received_time",
            "ingested_time",
        }
    ),
    "open_interest": frozenset(
        {
            "instrument_id",
            "resolution_seconds",
            "sample_time",
            "open_interest",
            "open_interest_value",
            "source",
            "source_priority",
            "received_time",
            "ingested_time",
        }
    ),
    "market_statistics": frozenset(
        {
            "instrument_id",
            "duration_code",
            "start_time",
            "end_time",
            "feature_schema_version",
            "source_cutoff",
            "computed_at",
            "is_final",
            "features",
            "coverage",
        }
    ),
}

_REQUIRED_INDEXES = frozenset(
    {
        "ix_trades_series",
        "ix_candles_series",
        "ix_funding_series",
        "ix_oi_series",
        "ix_statistics_series",
        "ix_statistics_recompute",
        "ix_statistics_eol",
    }
)
_HYPERTABLES = frozenset(
    {"market_trades", "market_candles", "funding_rates", "open_interest", "market_statistics"}
)


async def verify_schema(connection: asyncpg.Connection) -> None:
    extensions = {
        row["extname"]
        for row in await connection.fetch(
            "SELECT extname FROM pg_extension WHERE extname IN ('timescaledb','pgcrypto')"
        )
    }
    if extensions != {"timescaledb", "pgcrypto"}:
        raise SchemaVerificationError("required database extensions are missing")

    rows = await connection.fetch(
        "SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='public'"
    )
    actual: dict[str, set[str]] = {}
    for row in rows:
        actual.setdefault(row["table_name"], set()).add(row["column_name"])
    for table, columns in _REQUIRED_COLUMNS.items():
        if actual.get(table) != set(columns):
            raise SchemaVerificationError(f"table contract mismatch: {table}")

    forbidden = {"instrument_versions", "latest_market_state"} & set(actual)
    forbidden.update(name for name in actual if name.startswith("trade_rollup_"))
    if forbidden:
        raise SchemaVerificationError("forbidden legacy schema objects are present")

    hypertables = {
        row["hypertable_name"]
        for row in await connection.fetch(
            "SELECT hypertable_name FROM timescaledb_information.hypertables "
            "WHERE hypertable_schema='public'"
        )
    }
    if hypertables != _HYPERTABLES:
        raise SchemaVerificationError("hypertable contract mismatch")

    indexes = {
        row["indexname"]
        for row in await connection.fetch(
            "SELECT indexname FROM pg_indexes WHERE schemaname='public'"
        )
    }
    if not _REQUIRED_INDEXES <= indexes:
        raise SchemaVerificationError("required query indexes are missing")

    continuous_aggregates = await connection.fetchval(
        "SELECT count(*) FROM timescaledb_information.continuous_aggregates "
        "WHERE view_schema='public'"
    )
    if continuous_aggregates:
        raise SchemaVerificationError("continuous aggregates are forbidden in the MVP schema")
