"""Authoritative one-minute candle persistence."""

from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import cast

import asyncpg

from historian.domain.market import Candle, MarketRecord
from historian.exchanges.errors import SourceContractError
from historian.repositories.checkpoints import CheckpointToken, ConnectionPool

_COLUMNS = (
    "instrument_id,interval_seconds,open_time,close_time,open,high,low,close,"
    "base_volume,quote_volume,trade_count,taker_buy_base_volume,"
    "taker_buy_quote_volume,is_closed,source,source_priority,received_time"
)
_WRITE_BATCH_SIZE = 1000
_SOURCE_PRIORITIES = {
    "derived_trade": 5,
    "exchange_ws": 10,
    "exchange_rest": 20,
    "exchange_archive": 20,
}


def _values(candle: Candle) -> tuple[object, ...]:
    return tuple(getattr(candle, field) for field in candle.__dataclass_fields__)


def _economic(candle: Candle) -> tuple[object, ...]:
    values = _values(candle)
    return values[3:14]


def _identity(candle: Candle) -> tuple[int, int, datetime]:
    return candle.instrument_id, candle.interval_seconds, candle.open_time


def _require_utc(value: datetime) -> bool:
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() == timedelta(0)
    )


def _validate(records: Sequence[MarketRecord]) -> tuple[Candle, ...]:
    if not all(isinstance(record, Candle) for record in records):
        raise SourceContractError("writer_record_type_mismatch")
    candles = cast(tuple[Candle, ...], tuple(records))
    for candle in candles:
        if (
            isinstance(candle.instrument_id, bool)
            or candle.instrument_id <= 0
            or candle.interval_seconds != 60
            or _SOURCE_PRIORITIES.get(candle.source) != candle.source_priority
            or not _require_utc(candle.open_time)
            or not _require_utc(candle.close_time)
            or not _require_utc(candle.received_time)
            or candle.close_time < candle.open_time
        ):
            raise SourceContractError("candle_record_invalid")
    return candles


def _choose(current: Candle | None, incoming: Candle) -> Candle | None:
    if current is None:
        return incoming
    if _economic(current) == _economic(incoming):
        return None
    if current.is_closed and not incoming.is_closed:
        return None
    if incoming.source_priority < current.source_priority:
        return None
    if incoming.source_priority > current.source_priority:
        return incoming
    if incoming.received_time < current.received_time:
        return None
    if incoming.received_time == current.received_time:
        raise SourceContractError("candle_identity_conflict")
    return incoming


class CandleBatchWriter:
    """Reconcile candles without allowing authority or finality to regress."""

    async def write(self, connection: asyncpg.Connection, records: Sequence[MarketRecord]) -> int:
        candles = _validate(records)
        candidates: dict[tuple[int, int, datetime], Candle] = {}
        for candle in candles:
            identity = _identity(candle)
            if identity not in candidates:
                candidates[identity] = candle
                continue
            selected = _choose(candidates[identity], candle)
            if selected is not None:
                candidates[identity] = selected

        changed = 0
        ordered = sorted(candidates.items())
        for offset in range(0, len(ordered), _WRITE_BATCH_SIZE):
            batch = ordered[offset : offset + _WRITE_BATCH_SIZE]
            identities = [identity for identity, _ in batch]
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(value,0)) "
                "FROM unnest($1::text[]) AS identity(value) ORDER BY value",
                [
                    f"candle:{identity[0]}:{identity[1]}:{identity[2].isoformat()}"
                    for identity in identities
                ],
            )
            rows = await connection.fetch(
                f"SELECT {_COLUMNS} FROM market_candles "
                "WHERE (instrument_id,interval_seconds,open_time) IN ("
                "SELECT * FROM unnest($1::bigint[],$2::integer[],$3::timestamptz[])) "
                "FOR UPDATE",
                [identity[0] for identity in identities],
                [identity[1] for identity in identities],
                [identity[2] for identity in identities],
            )
            existing = {_identity(Candle(*row)): Candle(*row) for row in rows}
            replacements = [
                replacement
                for identity, incoming in batch
                if (replacement := _choose(existing.get(identity), incoming)) is not None
            ]
            if not replacements:
                continue
            columns = tuple(zip(*(_values(candle) for candle in replacements), strict=True))
            status = await connection.execute(
                """
                INSERT INTO market_candles(
                    instrument_id,interval_seconds,open_time,close_time,
                    open,high,low,close,base_volume,quote_volume,trade_count,
                    taker_buy_base_volume,taker_buy_quote_volume,is_closed,
                    source,source_priority,received_time
                )
                SELECT * FROM unnest(
                    $1::bigint[],$2::integer[],$3::timestamptz[],$4::timestamptz[],
                    $5::numeric[],$6::numeric[],$7::numeric[],$8::numeric[],
                    $9::numeric[],$10::numeric[],$11::bigint[],$12::numeric[],
                    $13::numeric[],$14::boolean[],$15::text[],$16::smallint[],
                    $17::timestamptz[]
                )
                ON CONFLICT (instrument_id,interval_seconds,open_time) DO UPDATE SET
                    close_time=EXCLUDED.close_time,open=EXCLUDED.open,high=EXCLUDED.high,
                    low=EXCLUDED.low,close=EXCLUDED.close,base_volume=EXCLUDED.base_volume,
                    quote_volume=EXCLUDED.quote_volume,trade_count=EXCLUDED.trade_count,
                    taker_buy_base_volume=EXCLUDED.taker_buy_base_volume,
                    taker_buy_quote_volume=EXCLUDED.taker_buy_quote_volume,
                    is_closed=EXCLUDED.is_closed,source=EXCLUDED.source,
                    source_priority=EXCLUDED.source_priority,received_time=EXCLUDED.received_time
                WHERE NOT (market_candles.is_closed AND NOT EXCLUDED.is_closed)
                  AND (EXCLUDED.source_priority > market_candles.source_priority OR
                       (EXCLUDED.source_priority = market_candles.source_priority AND
                        EXCLUDED.received_time > market_candles.received_time))
                """,
                *columns,
            )
            changed += int(status.rsplit(" ", 1)[-1])
        return changed


class CandleRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self.pool = pool

    async def get_checkpoint(self, stream_key: str) -> CheckpointToken | None:
        async with self.pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT last_event_time,last_native_sequence,checkpoint::text AS checkpoint "
                "FROM collector_checkpoints WHERE stream_key=$1",
                stream_key,
            )
        if row is None or row["last_event_time"] is None:
            return None
        import json

        payload = json.loads(row["checkpoint"])
        if not isinstance(payload, dict):
            raise SourceContractError("checkpoint_payload_invalid")
        return CheckpointToken(row["last_event_time"], row["last_native_sequence"], payload)

    async def read_closed_range(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        *,
        interval_seconds: int = 60,
    ) -> tuple[Candle, ...]:
        async with self.pool.acquire() as connection:
            rows = await connection.fetch(
                f"SELECT {_COLUMNS} FROM market_candles WHERE instrument_id=$1 "
                "AND interval_seconds=$2 AND open_time >= $3 AND open_time < $4 "
                "AND is_closed ORDER BY open_time",
                instrument_id,
                interval_seconds,
                start,
                end,
            )
        return tuple(Candle(*row) for row in rows)

    async def latest_closed_before(self, instrument_id: int, before: datetime) -> Candle | None:
        async with self.pool.acquire() as connection:
            row = await connection.fetchrow(
                f"SELECT {_COLUMNS} FROM market_candles WHERE instrument_id=$1 "
                "AND interval_seconds=60 AND open_time < $2 AND is_closed "
                "ORDER BY open_time DESC LIMIT 1",
                instrument_id,
                before,
            )
        return None if row is None else Candle(*row)
