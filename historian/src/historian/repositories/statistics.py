"""Sibling-preserving persistence for statistics feature namespaces."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Literal, Protocol, cast

import asyncpg

from historian.domain.statistics import (
    Bucket,
    DurationCode,
    TradeCoverage,
    TradeFeatures,
    TradeNamespaceWrite,
    bucket_for,
)


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class StatisticsRepository:
    def __init__(
        self,
        pool: ConnectionPool | None = None,
        *,
        required_namespaces: frozenset[str] = frozenset({"trades"}),
    ) -> None:
        self._pool = pool
        self._required_namespaces = required_namespaces

    async def replace_trades_namespace(
        self,
        connection: asyncpg.Connection,
        write: TradeNamespaceWrite,
        *,
        required_namespaces: frozenset[str],
    ) -> None:
        _validate_write(write, required_namespaces)
        features_json = _json_document(_dataclass_document(write.features))
        coverage_item = _dataclass_document(write.coverage)
        coverage_item["source_cutoff"] = _encode_utc(write.source_cutoff)
        coverage_json = _json_document(coverage_item)

        await connection.execute(
            """
            INSERT INTO market_statistics(
                instrument_id,duration_code,start_time,end_time,
                feature_schema_version,source_cutoff,features,coverage
            ) VALUES($1,$2,$3,$4,$5,$6,'{}'::jsonb,'{}'::jsonb)
            ON CONFLICT (instrument_id,duration_code,start_time,feature_schema_version)
            DO NOTHING
            """,
            write.instrument_id,
            write.bucket.duration.value,
            write.bucket.start,
            write.bucket.end,
            write.feature_schema_version,
            write.source_cutoff,
        )
        row = await connection.fetchrow(
            """
            SELECT end_time,features::text AS features,coverage::text AS coverage
            FROM market_statistics
            WHERE instrument_id=$1 AND duration_code=$2 AND start_time=$3
              AND feature_schema_version=$4
            FOR UPDATE
            """,
            write.instrument_id,
            write.bucket.duration.value,
            write.bucket.start,
            write.feature_schema_version,
        )
        if row is None or row["end_time"] != write.bucket.end:
            raise ValueError("statistics_bucket_conflict")
        coverage_document = _load_document(row["coverage"])
        coverage_document["trades"] = coverage_item
        cutoffs = tuple(
            _parse_utc(item["source_cutoff"])
            for item in coverage_document.values()
            if isinstance(item, Mapping) and item.get("source_cutoff") is not None
        )
        if not cutoffs:
            raise ValueError("statistics_coverage_source_cutoff_missing")
        source_cutoff = max(cutoffs)
        is_final = all(
            _namespace_is_terminal(coverage_document.get(name)) for name in required_namespaces
        )
        await connection.execute(
            """
            UPDATE market_statistics
            SET features=jsonb_set(features,'{trades}',$5::jsonb,true),
                coverage=jsonb_set(coverage,'{trades}',$6::jsonb,true),
                source_cutoff=$7,
                computed_at=clock_timestamp(),
                is_final=$8
            WHERE instrument_id=$1 AND duration_code=$2 AND start_time=$3
              AND feature_schema_version=$4
            """,
            write.instrument_id,
            write.bucket.duration.value,
            write.bucket.start,
            write.feature_schema_version,
            features_json,
            coverage_json,
            source_cutoff,
            is_final,
        )

    async def load_children(
        self,
        connection: asyncpg.Connection,
        *,
        instrument_id: int,
        child_duration: DurationCode,
        start: datetime,
        end: datetime,
        feature_schema_version: int,
    ) -> Sequence[TradeNamespaceWrite]:
        _require_positive_int(instrument_id, "invalid_instrument_id")
        _require_positive_int(feature_schema_version, "invalid_feature_schema_version")
        _require_utc(start)
        _require_utc(end)
        if not isinstance(child_duration, DurationCode) or start >= end:
            raise ValueError("invalid_statistics_child_range")
        rows = await connection.fetch(
            """
            SELECT start_time,end_time,features->'trades' AS features,
                   coverage->'trades' AS coverage
            FROM market_statistics
            WHERE instrument_id=$1 AND duration_code=$2
              AND start_time >= $3 AND end_time <= $4
              AND feature_schema_version=$5
              AND features ? 'trades' AND coverage ? 'trades'
            ORDER BY start_time
            """,
            instrument_id,
            child_duration.value,
            start,
            end,
            feature_schema_version,
        )
        return tuple(
            _trade_write_from_row(
                row,
                instrument_id=instrument_id,
                duration=child_duration,
                feature_schema_version=feature_schema_version,
            )
            for row in rows
        )

    async def delete_eol_batch(
        self,
        *,
        instrument_id: int,
        duration: DurationCode,
        feature_schema_version: int,
        cutoff: datetime,
        limit: int,
    ) -> int:
        raise NotImplementedError("statistics_eol_is_implemented_in_phase_6_task_7")

    async def get_eol_through(
        self,
        instrument_id: int,
        duration: DurationCode,
        feature_schema_version: int,
    ) -> datetime | None:
        pool = self._require_pool()
        async with pool.acquire() as connection:
            return cast(
                datetime | None,
                await connection.fetchval(
                    "SELECT eol_through FROM statistics_retention_state "
                    "WHERE instrument_id=$1 AND duration_code=$2 "
                    "AND feature_schema_version=$3",
                    instrument_id,
                    duration.value,
                    feature_schema_version,
                ),
            )

    async def all_required_namespaces_present(
        self,
        instrument_id: int,
        duration: DurationCode,
        start: datetime,
        end: datetime,
        feature_schema_version: int,
    ) -> bool:
        pool = self._require_pool()
        async with pool.acquire() as connection:
            rows = await connection.fetch(
                """
                SELECT start_time,end_time,coverage::text AS coverage
                FROM market_statistics
                WHERE instrument_id=$1 AND duration_code=$2
                  AND start_time >= $3 AND end_time <= $4
                  AND feature_schema_version=$5
                ORDER BY start_time
                """,
                instrument_id,
                duration.value,
                start,
                end,
                feature_schema_version,
            )
        cursor = start
        for row in rows:
            if row["start_time"] != cursor:
                return False
            coverage = _load_document(row["coverage"])
            if not all(name in coverage for name in self._required_namespaces):
                return False
            cursor = row["end_time"]
        return cursor == end

    async def lower_eol_boundary_atomically(
        self,
        instrument_id: int,
        duration: DurationCode,
        feature_schema_version: int,
        retained_from: datetime,
    ) -> None:
        pool = self._require_pool()
        async with pool.acquire() as connection, connection.transaction():
            await connection.execute(
                """
                INSERT INTO statistics_retention_state(
                    instrument_id,duration_code,feature_schema_version,eol_through
                ) VALUES($1,$2,$3,$4)
                ON CONFLICT (instrument_id,duration_code,feature_schema_version)
                DO UPDATE SET eol_through=LEAST(
                    statistics_retention_state.eol_through,EXCLUDED.eol_through
                ),updated_at=clock_timestamp()
                """,
                instrument_id,
                duration.value,
                feature_schema_version,
                retained_from,
            )

    def _require_pool(self) -> ConnectionPool:
        if self._pool is None:
            raise RuntimeError("statistics_repository_pool_required")
        return self._pool


def _validate_write(write: TradeNamespaceWrite, required_namespaces: frozenset[str]) -> None:
    if not isinstance(write, TradeNamespaceWrite):
        raise ValueError("invalid_trade_namespace_write")
    _require_positive_int(write.instrument_id, "invalid_instrument_id")
    _require_positive_int(write.feature_schema_version, "invalid_feature_schema_version")
    if not required_namespaces or not all(
        isinstance(name, str) and name for name in required_namespaces
    ):
        raise ValueError("invalid_required_namespaces")
    _require_utc(write.bucket.start)
    _require_utc(write.bucket.end)
    _require_utc(write.source_cutoff)
    if bucket_for(write.bucket.duration, write.bucket.start) != write.bucket:
        raise ValueError("bucket_must_be_aligned")
    if not write.bucket.start <= write.source_cutoff <= write.bucket.end:
        raise ValueError("source_cutoff_outside_bucket")
    for value in (write.coverage.first_event_time, write.coverage.last_event_time):
        if value is not None:
            _require_utc(value)


def _require_utc(value: datetime) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise ValueError("timestamp_must_be_utc")


def _require_positive_int(value: int, code: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(code)


def _encode_utc(value: datetime) -> str:
    _require_utc(value)
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _parse_utc(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("invalid_statistics_source_cutoff")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("invalid_statistics_source_cutoff") from error
    _require_utc(parsed)
    return parsed


def _decimal_string(value: Decimal) -> str:
    if not value.is_finite():
        raise ValueError("statistics_decimal_must_be_finite")
    plain = format(value, "f")
    if "." in plain:
        plain = plain.rstrip("0").rstrip(".")
    return "0" if plain in {"", "-0"} else plain


def _canonical_value(value: object) -> object:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, Decimal):
        return _decimal_string(value)
    if isinstance(value, datetime):
        return _encode_utc(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, tuple):
        return [_canonical_value(item) for item in value]
    raise ValueError("invalid_statistics_json_value")


def _dataclass_document(value: TradeFeatures | TradeCoverage) -> dict[str, object]:
    return {field.name: _canonical_value(getattr(value, field.name)) for field in fields(value)}


def _json_document(value: Mapping[str, object]) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _load_document(value: object) -> dict[str, object]:
    parsed = json.loads(value) if isinstance(value, str) else value
    if not isinstance(parsed, dict) or not all(isinstance(key, str) for key in parsed):
        raise ValueError("invalid_statistics_document")
    return cast(dict[str, object], parsed)


def _namespace_is_terminal(value: object) -> bool:
    return isinstance(value, Mapping) and value.get("terminal") is True


def _trade_write_from_row(
    row: asyncpg.Record,
    *,
    instrument_id: int,
    duration: DurationCode,
    feature_schema_version: int,
) -> TradeNamespaceWrite:
    features = _load_document(row["features"])
    coverage = _load_document(row["coverage"])
    return TradeNamespaceWrite(
        instrument_id=instrument_id,
        bucket=Bucket(duration, row["start_time"], row["end_time"]),
        feature_schema_version=feature_schema_version,
        source_cutoff=_parse_utc(coverage["source_cutoff"]),
        features=TradeFeatures(
            open=_optional_decimal(features["open"]),
            high=_optional_decimal(features["high"]),
            low=_optional_decimal(features["low"]),
            close=_optional_decimal(features["close"]),
            vwap=_optional_decimal(features["vwap"]),
            base_volume=_decimal(features["base_volume"]),
            quote_volume=_decimal(features["quote_volume"]),
            taker_buy_base_volume=_decimal(features["taker_buy_base_volume"]),
            taker_sell_base_volume=_decimal(features["taker_sell_base_volume"]),
            aggregate_event_count=cast(int, features["aggregate_event_count"]),
            underlying_trade_count=cast(int | None, features["underlying_trade_count"]),
            first_sequence=cast(int | None, features["first_sequence"]),
            last_sequence=cast(int | None, features["last_sequence"]),
            min_quantity=_optional_decimal(features["min_quantity"]),
            max_quantity=_optional_decimal(features["max_quantity"]),
            mean_quantity=_optional_decimal(features["mean_quantity"]),
            min_notional=_optional_decimal(features["min_notional"]),
            max_notional=_optional_decimal(features["max_notional"]),
            mean_notional=_optional_decimal(features["mean_notional"]),
        ),
        coverage=TradeCoverage(
            state=cast(Literal["provisional", "verified"], coverage["state"]),
            terminal=cast(bool, coverage["terminal"]),
            complete=cast(bool, coverage["complete"]),
            source=cast(Literal["live_recent", "binance_archive"], coverage["source"]),
            source_checksum=cast(str | None, coverage["source_checksum"]),
            archive_import_ids=tuple(cast(list[str], coverage["archive_import_ids"])),
            first_event_time=(
                None
                if coverage["first_event_time"] is None
                else _parse_utc(coverage["first_event_time"])
            ),
            last_event_time=(
                None
                if coverage["last_event_time"] is None
                else _parse_utc(coverage["last_event_time"])
            ),
            known_gap_ids=tuple(cast(list[str], coverage["known_gap_ids"])),
        ),
    )


def _decimal(value: object) -> Decimal:
    if not isinstance(value, str):
        raise ValueError("invalid_statistics_decimal")
    return Decimal(value)


def _optional_decimal(value: object) -> Decimal | None:
    return None if value is None else _decimal(value)
