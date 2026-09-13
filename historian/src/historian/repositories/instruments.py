"""Transactional current instrument metadata and append-only observations."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Protocol, cast

import asyncpg

from historian.domain.market import InstrumentSnapshot, MarketType


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class MetadataRepositoryError(RuntimeError):
    """A stable repository error which does not expose SQL or stored content."""


class MetadataConflictError(MetadataRepositoryError):
    """The same observation instant was assigned different normalized content."""


@dataclass(frozen=True, slots=True)
class MetadataApplyResult:
    instrument_id: int
    inserted_observation: bool
    metadata_hash: str


@dataclass(frozen=True, slots=True)
class CurrentInstrument:
    instrument_id: int
    snapshot: InstrumentSnapshot


@dataclass(frozen=True, slots=True)
class _NewestObservation:
    observed_at: datetime
    metadata_hash: str


class MetadataRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    async def apply(
        self, snapshot: InstrumentSnapshot, observed_at: datetime
    ) -> MetadataApplyResult:
        observed_at = _require_utc(observed_at)
        digest = canonical_metadata_hash(snapshot)
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                await connection.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    natural_instrument_key(snapshot),
                )
                instrument_id = await self._find_instrument_id(connection, snapshot)
                current_exists = instrument_id is not None
                if instrument_id is not None:
                    if not await self._identity_matches(connection, instrument_id, snapshot):
                        raise MetadataConflictError("metadata_identity_conflict")
                    existing_hash = await self._load_hash_at(connection, instrument_id, observed_at)
                    if existing_hash is not None:
                        if existing_hash != digest:
                            raise MetadataConflictError("metadata_observation_conflict")
                        return MetadataApplyResult(instrument_id, False, digest)
                else:
                    instrument_id = await self._upsert_current(connection, snapshot)

                newest = await self._load_newest_for_update(connection, instrument_id)
                if newest is not None and observed_at < newest.observed_at:
                    raise MetadataConflictError("metadata_observation_regression")
                if current_exists:
                    await self._upsert_current(connection, snapshot)
                if newest is not None and newest.metadata_hash == digest:
                    return MetadataApplyResult(instrument_id, False, digest)
                await self._append_observation(
                    connection, instrument_id, observed_at, digest, snapshot
                )
                return MetadataApplyResult(instrument_id, True, digest)
        except MetadataRepositoryError:
            raise
        except (
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            RuntimeError,
            OSError,
            TypeError,
            ValueError,
        ) as error:
            raise MetadataRepositoryError("metadata_persistence_error") from error

    async def as_known_at(self, instrument_id: int, at: datetime) -> InstrumentSnapshot | None:
        at = _require_utc(at)
        if (
            isinstance(instrument_id, bool)
            or not isinstance(instrument_id, int)
            or instrument_id <= 0
        ):
            raise MetadataRepositoryError("invalid_instrument_id")
        try:
            async with self._pool.acquire() as connection:
                row = await connection.fetchrow(
                    """
                    SELECT i.exchange, i.market_type, i.symbol, i.exchange_symbol,
                           i.base_asset, i.quote_asset, i.margin_asset, i.contract_type,
                           o.contract_size, o.status, o.price_precision,
                           o.quantity_precision, o.tick_size, o.step_size, o.min_qty,
                           o.max_qty, o.min_notional, o.funding_interval_minutes,
                           i.onboard_time, i.delivery_time, o.metadata::text AS metadata
                    FROM instruments AS i
                    JOIN LATERAL (
                        SELECT *
                        FROM instrument_metadata_observations
                        WHERE instrument_id=i.id AND observed_at <= $2
                        ORDER BY observed_at DESC, id DESC
                        LIMIT 1
                    ) AS o ON true
                    WHERE i.id=$1
                    """,
                    instrument_id,
                    at,
                )
        except (
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            RuntimeError,
            OSError,
        ) as error:
            raise MetadataRepositoryError("metadata_persistence_error") from error
        return None if row is None else _snapshot_from_row(row)

    async def load_current(self, exchange: str) -> tuple[InstrumentSnapshot, ...]:
        return tuple(item.snapshot for item in await self.load_current_with_ids(exchange))

    async def load_current_with_ids(self, exchange: str) -> tuple[CurrentInstrument, ...]:
        normalized_exchange = exchange.strip().lower() if isinstance(exchange, str) else ""
        if not normalized_exchange:
            raise MetadataRepositoryError("invalid_exchange")
        try:
            async with self._pool.acquire() as connection:
                rows = await connection.fetch(
                    """
                    SELECT id, exchange, market_type, symbol, exchange_symbol, base_asset,
                           quote_asset, margin_asset, contract_type, contract_size,
                           status, price_precision, quantity_precision, tick_size,
                           step_size, min_qty, max_qty, min_notional,
                           funding_interval_minutes, onboard_time, delivery_time,
                           metadata::text AS metadata
                    FROM instruments
                    WHERE exchange=$1
                    ORDER BY market_type, symbol
                    """,
                    normalized_exchange,
                )
        except (
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            RuntimeError,
            OSError,
        ) as error:
            raise MetadataRepositoryError("metadata_persistence_error") from error
        return tuple(CurrentInstrument(row["id"], _snapshot_from_row(row)) for row in rows)

    @staticmethod
    async def _find_instrument_id(
        connection: asyncpg.Connection, snapshot: InstrumentSnapshot
    ) -> int | None:
        return cast(
            int | None,
            await connection.fetchval(
                """
                SELECT id
                FROM instruments
                WHERE exchange=$1 AND market_type=$2 AND exchange_symbol=$3
                """,
                snapshot.exchange,
                snapshot.market_type.value,
                snapshot.exchange_symbol,
            ),
        )

    @staticmethod
    async def _identity_matches(
        connection: asyncpg.Connection,
        instrument_id: int,
        snapshot: InstrumentSnapshot,
    ) -> bool:
        row = await connection.fetchrow(
            """
            SELECT symbol, base_asset, quote_asset, margin_asset, contract_type,
                   onboard_time, delivery_time
            FROM instruments
            WHERE id=$1
            FOR UPDATE
            """,
            instrument_id,
        )
        if row is None:
            raise MetadataRepositoryError("metadata_persistence_error")
        return tuple(row.values()) == (
            snapshot.symbol,
            snapshot.base_asset,
            snapshot.quote_asset,
            snapshot.margin_asset,
            snapshot.contract_type,
            snapshot.onboard_time,
            snapshot.delivery_time,
        )

    @staticmethod
    async def _load_hash_at(
        connection: asyncpg.Connection, instrument_id: int, observed_at: datetime
    ) -> str | None:
        return cast(
            str | None,
            await connection.fetchval(
                """
                SELECT content_hash
                FROM instrument_metadata_observations
                WHERE instrument_id=$1 AND observed_at=$2
                FOR UPDATE
                """,
                instrument_id,
                observed_at,
            ),
        )

    @staticmethod
    async def _upsert_current(connection: asyncpg.Connection, snapshot: InstrumentSnapshot) -> int:
        return cast(
            int,
            await connection.fetchval(
                """
                INSERT INTO instruments(
                    exchange, market_type, symbol, exchange_symbol, base_asset,
                    quote_asset, margin_asset, contract_type, contract_size, status,
                    price_precision, quantity_precision, tick_size, step_size, min_qty,
                    max_qty, min_notional, funding_interval_minutes, onboard_time,
                    delivery_time, metadata
                ) VALUES(
                    $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,
                    $18,$19,$20,$21::jsonb
                )
                ON CONFLICT (exchange,market_type,exchange_symbol) DO UPDATE SET
                    symbol=EXCLUDED.symbol,
                    base_asset=EXCLUDED.base_asset,
                    quote_asset=EXCLUDED.quote_asset,
                    margin_asset=EXCLUDED.margin_asset,
                    contract_type=EXCLUDED.contract_type,
                    contract_size=EXCLUDED.contract_size,
                    status=EXCLUDED.status,
                    price_precision=EXCLUDED.price_precision,
                    quantity_precision=EXCLUDED.quantity_precision,
                    tick_size=EXCLUDED.tick_size,
                    step_size=EXCLUDED.step_size,
                    min_qty=EXCLUDED.min_qty,
                    max_qty=EXCLUDED.max_qty,
                    min_notional=EXCLUDED.min_notional,
                    funding_interval_minutes=EXCLUDED.funding_interval_minutes,
                    onboard_time=EXCLUDED.onboard_time,
                    delivery_time=EXCLUDED.delivery_time,
                    metadata=EXCLUDED.metadata
                RETURNING id
                """,
                snapshot.exchange,
                snapshot.market_type.value,
                snapshot.symbol,
                snapshot.exchange_symbol,
                snapshot.base_asset,
                snapshot.quote_asset,
                snapshot.margin_asset,
                snapshot.contract_type,
                snapshot.contract_size,
                snapshot.status,
                snapshot.price_precision,
                snapshot.quantity_precision,
                snapshot.tick_size,
                snapshot.step_size,
                snapshot.min_qty,
                snapshot.max_qty,
                snapshot.min_notional,
                snapshot.funding_interval_minutes,
                snapshot.onboard_time,
                snapshot.delivery_time,
                _metadata_json(snapshot.metadata),
            ),
        )

    @staticmethod
    async def _load_newest_for_update(
        connection: asyncpg.Connection, instrument_id: int
    ) -> _NewestObservation | None:
        row = await connection.fetchrow(
            """
            SELECT observed_at, content_hash
            FROM instrument_metadata_observations
            WHERE instrument_id=$1
            ORDER BY observed_at DESC, id DESC
            LIMIT 1
            FOR UPDATE
            """,
            instrument_id,
        )
        if row is None:
            return None
        return _NewestObservation(row["observed_at"], row["content_hash"])

    @staticmethod
    async def _append_observation(
        connection: asyncpg.Connection,
        instrument_id: int,
        observed_at: datetime,
        digest: str,
        snapshot: InstrumentSnapshot,
    ) -> None:
        await connection.execute(
            """
            INSERT INTO instrument_metadata_observations(
                instrument_id, observed_at, content_hash, status, price_precision,
                quantity_precision, tick_size, step_size, min_qty, max_qty,
                min_notional, contract_size, funding_interval_minutes, metadata
            ) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb)
            """,
            instrument_id,
            observed_at,
            digest,
            snapshot.status,
            snapshot.price_precision,
            snapshot.quantity_precision,
            snapshot.tick_size,
            snapshot.step_size,
            snapshot.min_qty,
            snapshot.max_qty,
            snapshot.min_notional,
            snapshot.contract_size,
            snapshot.funding_interval_minutes,
            _metadata_json(snapshot.metadata),
        )


def natural_instrument_key(snapshot: InstrumentSnapshot) -> str:
    """Return an unambiguous stable key for transaction-level serialization."""
    return json.dumps(
        [snapshot.exchange, snapshot.market_type.value, snapshot.exchange_symbol],
        ensure_ascii=True,
        separators=(",", ":"),
    )


def canonical_metadata_hash(snapshot: InstrumentSnapshot) -> str:
    """Hash only fields represented by the append-only observation table."""
    content = {
        "contract_size": snapshot.contract_size,
        "funding_interval_minutes": snapshot.funding_interval_minutes,
        "max_qty": snapshot.max_qty,
        "metadata": snapshot.metadata,
        "min_notional": snapshot.min_notional,
        "min_qty": snapshot.min_qty,
        "price_precision": snapshot.price_precision,
        "quantity_precision": snapshot.quantity_precision,
        "status": snapshot.status,
        "step_size": snapshot.step_size,
        "tick_size": snapshot.tick_size,
    }
    encoded = json.dumps(
        _canonical_json(content),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _canonical_json(value: object) -> object:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise MetadataRepositoryError("invalid_metadata_content")
        plain = format(value, "f")
        if "." in plain:
            plain = plain.rstrip("0").rstrip(".")
        return "0" if plain in {"", "-0"} else plain
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise MetadataRepositoryError("invalid_metadata_content")
        return {key: _canonical_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_canonical_json(item) for item in value]
    raise MetadataRepositoryError("invalid_metadata_content")


def _metadata_json(metadata: Mapping[str, object]) -> str:
    return json.dumps(
        _canonical_json(metadata),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _require_utc(value: datetime) -> datetime:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise MetadataRepositoryError("invalid_metadata_time")
    return value


def _snapshot_from_row(row: asyncpg.Record) -> InstrumentSnapshot:
    raw_metadata = row["metadata"]
    try:
        metadata = json.loads(raw_metadata)
    except (TypeError, json.JSONDecodeError) as error:
        raise MetadataRepositoryError("invalid_stored_metadata") from error
    if not isinstance(metadata, dict):
        raise MetadataRepositoryError("invalid_stored_metadata")
    try:
        market_type = MarketType(row["market_type"])
    except ValueError as error:
        raise MetadataRepositoryError("invalid_stored_market_type") from error
    return InstrumentSnapshot(
        exchange=row["exchange"],
        market_type=market_type,
        symbol=row["symbol"],
        exchange_symbol=row["exchange_symbol"],
        base_asset=row["base_asset"],
        quote_asset=row["quote_asset"],
        margin_asset=row["margin_asset"],
        contract_type=row["contract_type"],
        contract_size=row["contract_size"],
        status=row["status"],
        price_precision=row["price_precision"],
        quantity_precision=row["quantity_precision"],
        tick_size=row["tick_size"],
        step_size=row["step_size"],
        min_qty=row["min_qty"],
        max_qty=row["max_qty"],
        min_notional=row["min_notional"],
        funding_interval_minutes=row["funding_interval_minutes"],
        onboard_time=row["onboard_time"],
        delivery_time=row["delivery_time"],
        metadata=metadata,
    )
