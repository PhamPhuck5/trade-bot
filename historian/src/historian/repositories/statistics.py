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
    DIRECT_PARENTS,
    Bucket,
    CandleFeatures,
    DurationCode,
    FundingFeatures,
    NamespaceWrite,
    OpenInterestFeatures,
    TradeCoverage,
    TradeFeatures,
    TradeNamespaceWrite,
    bucket_for,
)
from historian.statistics.coverage import (
    decode_coverage,
    decode_feature_value,
    encode_coverage,
    encode_feature_value,
)


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class StatisticsRepository:
    def __init__(
        self,
        pool: ConnectionPool | None = None,
        *,
        required_namespaces: frozenset[str] = frozenset({"trades"}),
        required_parent_durations: frozenset[DurationCode] = frozenset(DurationCode),
        bootstrap_start: datetime | None = None,
    ) -> None:
        self._pool = pool
        self._required_namespaces = required_namespaces
        self._required_parent_durations = required_parent_durations
        self._bootstrap_start = bootstrap_start

    async def replace_trades_namespace(
        self,
        connection: asyncpg.Connection,
        write: TradeNamespaceWrite,
        *,
        required_namespaces: frozenset[str],
    ) -> None:
        _validate_write(write, required_namespaces)
        features_item = _dataclass_document(write.features)
        coverage_item = _dataclass_document(write.coverage)
        coverage_item["source_cutoff"] = _encode_utc(write.source_cutoff)

        await self._replace_namespace_documents(
            connection,
            instrument_id=write.instrument_id,
            namespace="trades",
            bucket=write.bucket,
            feature_schema_version=write.feature_schema_version,
            source_cutoff=write.source_cutoff,
            features_item=features_item,
            coverage_item=coverage_item,
            required_namespaces=required_namespaces,
        )

    async def replace_trades_namespaces(
        self,
        connection: asyncpg.Connection,
        writes: Sequence[TradeNamespaceWrite],
        *,
        required_namespaces: frozenset[str],
    ) -> None:
        """Persist a bounded trade batch without losing existing sibling namespaces."""

        rows: list[tuple[object, ...]] = []
        for write in writes:
            _validate_write(write, required_namespaces)
            coverage_item = _dataclass_document(write.coverage)
            coverage_item["source_cutoff"] = _encode_utc(write.source_cutoff)
            rows.append(
                _namespace_batch_row(
                    write,
                    namespace="trades",
                    features_item=_dataclass_document(write.features),
                    coverage_item=coverage_item,
                    required_namespaces=required_namespaces,
                )
            )
        await self._replace_namespace_document_batch(connection, rows)

    async def replace_namespace(
        self,
        connection: asyncpg.Connection,
        write: NamespaceWrite,
        *,
        required_namespaces: frozenset[str],
    ) -> None:
        _validate_namespace_write(write, required_namespaces)
        coverage_item = encode_coverage(write.coverage)
        coverage_item["source_cutoff"] = _encode_utc(write.source_cutoff)
        await self._replace_namespace_documents(
            connection,
            instrument_id=write.instrument_id,
            namespace=write.namespace,
            bucket=write.bucket,
            feature_schema_version=write.feature_schema_version,
            source_cutoff=write.source_cutoff,
            features_item=encode_feature_value(write.features),
            coverage_item=coverage_item,
            required_namespaces=required_namespaces,
        )

    async def replace_namespaces(
        self,
        connection: asyncpg.Connection,
        writes: Sequence[NamespaceWrite],
        *,
        required_namespaces: frozenset[str],
    ) -> None:
        """Persist a bounded generic-namespace batch atomically per statistics row."""

        grouped: dict[
            tuple[int, DurationCode, datetime, int],
            tuple[NamespaceWrite, dict[str, object], dict[str, object]],
        ] = {}
        for write in writes:
            _validate_namespace_write(write, required_namespaces)
            coverage_item = encode_coverage(write.coverage)
            coverage_item["source_cutoff"] = _encode_utc(write.source_cutoff)
            key = (
                write.instrument_id,
                write.bucket.duration,
                write.bucket.start,
                write.feature_schema_version,
            )
            current = grouped.get(key)
            if current is None:
                grouped[key] = (
                    write,
                    {write.namespace: encode_feature_value(write.features)},
                    {write.namespace: coverage_item},
                )
                continue
            representative, features_document, coverage_document = current
            if representative.bucket.end != write.bucket.end:
                raise ValueError("statistics_bucket_conflict")
            features_document[write.namespace] = encode_feature_value(write.features)
            coverage_document[write.namespace] = coverage_item
            if write.source_cutoff > representative.source_cutoff:
                representative = write
            grouped[key] = representative, features_document, coverage_document
        required = sorted(required_namespaces)
        rows = [
            (
                representative.instrument_id,
                representative.bucket.duration.value,
                representative.bucket.start,
                representative.bucket.end,
                representative.feature_schema_version,
                representative.source_cutoff,
                _json_document(features_document),
                _json_document(coverage_document),
                required,
            )
            for representative, features_document, coverage_document in grouped.values()
        ]
        await self._replace_namespace_document_batch(connection, rows)

    @staticmethod
    async def _replace_namespace_document_batch(
        connection: asyncpg.Connection,
        rows: Sequence[tuple[object, ...]],
    ) -> None:
        if not rows:
            return
        await connection.executemany(
            """
            INSERT INTO market_statistics(
                instrument_id,duration_code,start_time,end_time,
                feature_schema_version,source_cutoff,features,coverage,is_final
            ) VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8::jsonb,
                (SELECT bool_and(COALESCE(
                    (($8::jsonb -> required.name) ->> 'terminal')::boolean,
                    false
                )) FROM unnest($9::text[]) AS required(name))
            )
            ON CONFLICT (instrument_id,duration_code,start_time,feature_schema_version)
            DO UPDATE SET
                features=market_statistics.features || EXCLUDED.features,
                coverage=market_statistics.coverage || EXCLUDED.coverage,
                source_cutoff=(
                    SELECT max((item.value ->> 'source_cutoff')::timestamptz)
                    FROM jsonb_each(market_statistics.coverage || EXCLUDED.coverage) AS item
                ),
                computed_at=clock_timestamp(),
                is_final=(SELECT bool_and(COALESCE(
                    (((market_statistics.coverage || EXCLUDED.coverage) -> required.name)
                        ->> 'terminal')::boolean,
                    false
                )) FROM unnest($9::text[]) AS required(name))
            WHERE NOT (
                EXCLUDED.coverage ? 'trades'
                AND market_statistics.features ? 'trades'
                AND market_statistics.coverage->'trades'->>'source_checksum'
                    = EXCLUDED.coverage->'trades'->>'source_checksum'
                AND market_statistics.coverage->'trades'->>'terminal' = 'true'
            )
            """,
            rows,
        )

    async def _replace_namespace_documents(
        self,
        connection: asyncpg.Connection,
        *,
        instrument_id: int,
        namespace: str,
        bucket: Bucket,
        feature_schema_version: int,
        source_cutoff: datetime,
        features_item: Mapping[str, object],
        coverage_item: Mapping[str, object],
        required_namespaces: frozenset[str],
    ) -> None:

        await connection.execute(
            """
            INSERT INTO market_statistics(
                instrument_id,duration_code,start_time,end_time,
                feature_schema_version,source_cutoff,features,coverage
            ) VALUES($1,$2,$3,$4,$5,$6,'{}'::jsonb,'{}'::jsonb)
            ON CONFLICT (instrument_id,duration_code,start_time,feature_schema_version)
            DO NOTHING
            """,
            instrument_id,
            bucket.duration.value,
            bucket.start,
            bucket.end,
            feature_schema_version,
            source_cutoff,
        )
        row = await connection.fetchrow(
            """
            SELECT end_time,features::text AS features,coverage::text AS coverage
            FROM market_statistics
            WHERE instrument_id=$1 AND duration_code=$2 AND start_time=$3
              AND feature_schema_version=$4
            FOR UPDATE
            """,
            instrument_id,
            bucket.duration.value,
            bucket.start,
            feature_schema_version,
        )
        if row is None or row["end_time"] != bucket.end:
            raise ValueError("statistics_bucket_conflict")
        features_document = _load_document(row["features"])
        coverage_document = _load_document(row["coverage"])
        features_document[namespace] = dict(features_item)
        coverage_document[namespace] = dict(coverage_item)
        row_source_cutoff = _max_coverage_source_cutoff(coverage_document)
        is_final = all(
            _namespace_is_terminal(coverage_document.get(name)) for name in required_namespaces
        )
        await connection.execute(
            """
            UPDATE market_statistics
            SET features=$5::jsonb,
                coverage=$6::jsonb,
                source_cutoff=$7,
                computed_at=clock_timestamp(),
                is_final=$8
            WHERE instrument_id=$1 AND duration_code=$2 AND start_time=$3
              AND feature_schema_version=$4
            """,
            instrument_id,
            bucket.duration.value,
            bucket.start,
            feature_schema_version,
            _json_document(features_document),
            _json_document(coverage_document),
            row_source_cutoff,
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

    async def load_namespace_children(
        self,
        connection: asyncpg.Connection,
        *,
        namespace: Literal["candles", "funding", "open_interest"],
        instrument_id: int,
        child_duration: DurationCode,
        start: datetime,
        end: datetime,
        feature_schema_version: int,
    ) -> Sequence[NamespaceWrite]:
        _validate_child_query(
            namespace=namespace,
            instrument_id=instrument_id,
            child_duration=child_duration,
            start=start,
            end=end,
            feature_schema_version=feature_schema_version,
        )
        rows = await connection.fetch(
            """
            SELECT start_time,end_time,features->$2 AS features,
                   coverage->$2 AS coverage
            FROM market_statistics
            WHERE instrument_id=$1 AND duration_code=$3
              AND start_time >= $4 AND end_time <= $5
              AND feature_schema_version=$6
              AND features ? $2 AND coverage ? $2
            ORDER BY start_time
            """,
            instrument_id,
            namespace,
            child_duration.value,
            start,
            end,
            feature_schema_version,
        )
        return tuple(
            _namespace_write_from_row(
                row,
                namespace=namespace,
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
        _require_positive_int(instrument_id, "invalid_instrument_id")
        _require_positive_int(feature_schema_version, "invalid_feature_schema_version")
        _require_positive_int(limit, "invalid_statistics_delete_limit")
        _require_utc(cutoff)
        if not isinstance(duration, DurationCode) or limit > 5000:
            raise ValueError("invalid_statistics_delete_limit")
        pool = self._require_pool()
        async with pool.acquire() as connection, connection.transaction():
            # Serialize state creation and repair registration, including absent ledger rows.
            await connection.execute("LOCK TABLE archive_imports IN SHARE MODE")
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                f"historian:statistics-eol:{instrument_id}:{duration.value}:{feature_schema_version}",
            )
            expected = await connection.fetchval(
                "SELECT eol_through FROM statistics_retention_state WHERE instrument_id=$1 "
                "AND duration_code=$2 AND feature_schema_version=$3 FOR UPDATE",
                instrument_id,
                duration.value,
                feature_schema_version,
            )
            if expected is None:
                onboard = await connection.fetchval(
                    "SELECT onboard_time FROM instruments WHERE id=$1 FOR SHARE",
                    instrument_id,
                )
                if onboard is None:
                    onboard = await connection.fetchval(
                        "SELECT min(period_start) FROM archive_imports WHERE instrument_id=$1 "
                        "AND data_type='aggTrades' AND status='completed' "
                        "AND expected_sha256=actual_sha256 AND actual_sha256 IS NOT NULL",
                        instrument_id,
                    )
                if onboard is None:
                    return 0
                origin = max(onboard, self._bootstrap_start) if self._bootstrap_start else onboard
                first = bucket_for(duration, origin)
                expected = first.start if first.start == origin else first.end
            rows = await connection.fetch(
                "SELECT start_time,end_time FROM market_statistics WHERE instrument_id=$1 "
                "AND duration_code=$2 AND feature_schema_version=$3 AND is_final "
                "AND end_time <= $4 AND start_time >= $5 ORDER BY start_time "
                "LIMIT $6 FOR UPDATE SKIP LOCKED",
                instrument_id,
                duration.value,
                feature_schema_version,
                cutoff,
                expected,
                limit,
            )
            prefix = []
            start = expected
            for row in rows:
                bucket = bucket_for(duration, expected)
                if row["start_time"] != expected or row["end_time"] != bucket.end:
                    break
                prefix.append(row)
                expected = row["end_time"]
            if not prefix:
                return 0
            # Raw rows still require minute summaries; repairs may modify any namespace.
            if duration is DurationCode.PT1M and await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM market_trades WHERE instrument_id=$1 "
                "AND event_time >= $2 AND event_time < $3)",
                instrument_id,
                start,
                expected,
            ):
                return 0
            if await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM archive_imports WHERE instrument_id=$1 "
                "AND period_start < $3 AND period_end > $2 AND (status IN "
                "('pending','downloading','verified','processing','stale') OR "
                "(status='failed' AND next_attempt_at IS NOT NULL)))",
                instrument_id,
                start,
                expected,
            ):
                return 0
            for parent_duration in DIRECT_PARENTS.get(duration, ()):
                if parent_duration not in self._required_parent_durations:
                    continue
                parent = bucket_for(parent_duration, start)
                while parent.start < expected:
                    row = await connection.fetchrow(
                        "SELECT end_time,is_final,features::text AS features,"
                        "coverage::text AS coverage "
                        "FROM market_statistics WHERE instrument_id=$1 AND duration_code=$2 "
                        "AND start_time=$3 AND feature_schema_version=$4 FOR SHARE",
                        instrument_id,
                        parent_duration.value,
                        parent.start,
                        feature_schema_version,
                    )
                    if row is None or row["end_time"] != parent.end or not row["is_final"]:
                        return 0
                    coverage = _load_document(row["coverage"])
                    features = _load_document(row["features"])
                    if not all(
                        name in features
                        and _namespace_is_terminal(coverage.get(name))
                        and isinstance(coverage[name], Mapping)
                        and cast(Mapping[str, object], coverage[name]).get("complete") is True
                        for name in self._required_namespaces
                    ):
                        return 0
                    parent = bucket_for(parent_duration, parent.end)
            await connection.execute(
                "DELETE FROM market_statistics WHERE instrument_id=$1 AND duration_code=$2 "
                "AND feature_schema_version=$3 AND start_time >= $4 AND end_time <= $5",
                instrument_id,
                duration.value,
                feature_schema_version,
                start,
                expected,
            )
            await connection.execute(
                "INSERT INTO statistics_retention_state(instrument_id,duration_code,"
                "feature_schema_version,eol_through) VALUES($1,$2,$3,$4) "
                "ON CONFLICT(instrument_id,duration_code,feature_schema_version) DO UPDATE "
                "SET eol_through=EXCLUDED.eol_through,updated_at=clock_timestamp()",
                instrument_id,
                duration.value,
                feature_schema_version,
                expected,
            )
            return len(prefix)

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
                SELECT start_time,end_time,features::text AS features,coverage::text AS coverage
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
            features = _load_document(row["features"])
            if not all(name in coverage and name in features for name in self._required_namespaces):
                return False
            cursor = row["end_time"]
        return cursor == end

    async def lower_eol_boundary_atomically(
        self,
        instrument_id: int,
        duration: DurationCode,
        feature_schema_version: int,
        retained_from: datetime,
    ) -> bool:
        pool = self._require_pool()
        async with pool.acquire() as connection, connection.transaction():
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                f"historian:statistics-eol:{instrument_id}:{duration.value}:{feature_schema_version}",
            )
            old = await connection.fetchval(
                "SELECT eol_through FROM statistics_retention_state WHERE instrument_id=$1 "
                "AND duration_code=$2 AND feature_schema_version=$3 FOR UPDATE",
                instrument_id,
                duration.value,
                feature_schema_version,
            )
            if old is None or retained_from >= old:
                return False
            rows = await connection.fetch(
                "SELECT start_time,end_time,features::text AS features,coverage::text AS coverage "
                "FROM market_statistics WHERE instrument_id=$1 AND duration_code=$2 "
                "AND feature_schema_version=$3 AND start_time >= $4 AND end_time <= $5 "
                "ORDER BY start_time FOR SHARE",
                instrument_id,
                duration.value,
                feature_schema_version,
                retained_from,
                old,
            )
            cursor = retained_from
            for row in rows:
                if (
                    row["start_time"] != cursor
                    or row["end_time"] != bucket_for(duration, cursor).end
                ):
                    return False
                features = _load_document(row["features"])
                coverage = _load_document(row["coverage"])
                if not all(
                    name in features and name in coverage for name in self._required_namespaces
                ):
                    return False
                cursor = row["end_time"]
            if cursor != old:
                return False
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
            return True

    def _require_pool(self) -> ConnectionPool:
        if self._pool is None:
            raise RuntimeError("statistics_repository_pool_required")
        return self._pool


def _namespace_batch_row(
    write: TradeNamespaceWrite | NamespaceWrite,
    *,
    namespace: str,
    features_item: Mapping[str, object],
    coverage_item: Mapping[str, object],
    required_namespaces: frozenset[str],
) -> tuple[object, ...]:
    return (
        write.instrument_id,
        write.bucket.duration.value,
        write.bucket.start,
        write.bucket.end,
        write.feature_schema_version,
        write.source_cutoff,
        _json_document({namespace: dict(features_item)}),
        _json_document({namespace: dict(coverage_item)}),
        sorted(required_namespaces),
    )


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


def _validate_namespace_write(write: NamespaceWrite, required_namespaces: frozenset[str]) -> None:
    if not isinstance(write, NamespaceWrite):
        raise ValueError("invalid_namespace_write")
    _require_positive_int(write.instrument_id, "invalid_instrument_id")
    _require_positive_int(write.feature_schema_version, "invalid_feature_schema_version")
    _validate_required_namespaces(required_namespaces)
    _require_utc(write.bucket.start)
    _require_utc(write.bucket.end)
    _require_utc(write.source_cutoff)
    if bucket_for(write.bucket.duration, write.bucket.start) != write.bucket:
        raise ValueError("bucket_must_be_aligned")
    expected_type = {
        "candles": CandleFeatures,
        "funding": FundingFeatures,
        "open_interest": OpenInterestFeatures,
    }.get(write.namespace)
    if expected_type is None or not isinstance(write.features, expected_type):
        raise ValueError("statistics_namespace_feature_mismatch")
    encode_coverage(write.coverage)
    encode_feature_value(write.features)


def _validate_required_namespaces(required_namespaces: frozenset[str]) -> None:
    if (
        not isinstance(required_namespaces, frozenset)
        or not required_namespaces
        or not all(isinstance(name, str) and name for name in required_namespaces)
    ):
        raise ValueError("invalid_required_namespaces")


def _validate_child_query(
    *,
    namespace: object,
    instrument_id: int,
    child_duration: DurationCode,
    start: datetime,
    end: datetime,
    feature_schema_version: int,
) -> None:
    if namespace not in {"candles", "funding", "open_interest"}:
        raise ValueError("invalid_statistics_namespace")
    _require_positive_int(instrument_id, "invalid_instrument_id")
    _require_positive_int(feature_schema_version, "invalid_feature_schema_version")
    _require_utc(start)
    _require_utc(end)
    if not isinstance(child_duration, DurationCode) or start >= end:
        raise ValueError("invalid_statistics_child_range")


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


def _max_coverage_source_cutoff(coverage: Mapping[str, object]) -> datetime:
    cutoffs = []
    for item in coverage.values():
        if not isinstance(item, Mapping) or item.get("source_cutoff") is None:
            raise ValueError("statistics_coverage_source_cutoff_missing")
        cutoffs.append(_parse_utc(item["source_cutoff"]))
    if not cutoffs:
        raise ValueError("statistics_coverage_source_cutoff_missing")
    return max(cutoffs)


def _namespace_write_from_row(
    row: asyncpg.Record,
    *,
    namespace: Literal["candles", "funding", "open_interest"],
    instrument_id: int,
    duration: DurationCode,
    feature_schema_version: int,
) -> NamespaceWrite:
    features = _load_document(row["features"])
    coverage_document = _load_document(row["coverage"])
    source_cutoff = _parse_utc(coverage_document.pop("source_cutoff", None))
    return NamespaceWrite(
        instrument_id=instrument_id,
        namespace=namespace,
        bucket=Bucket(duration, row["start_time"], row["end_time"]),
        feature_schema_version=feature_schema_version,
        source_cutoff=source_cutoff,
        features=decode_feature_value(namespace, features),
        coverage=decode_coverage(coverage_document),
    )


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
