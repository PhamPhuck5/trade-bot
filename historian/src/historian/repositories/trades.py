"""Immutable hot aggregate-trade persistence and authoritative raw boundary."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import cast

import asyncpg

from historian.domain.market import AggTrade, MarketRecord
from historian.exchanges.errors import SourceContractError
from historian.repositories.checkpoints import CheckpointToken, ConnectionPool


def _trade_db_tuple(trade: AggTrade) -> tuple[object, ...]:
    return (
        trade.instrument_id,
        trade.event_time,
        trade.native_aggregate_id,
        trade.first_native_trade_id,
        trade.last_native_trade_id,
        trade.price,
        trade.quantity,
        trade.quote_quantity,
        trade.buyer_is_maker,
        trade.source,
        trade.received_time,
    )


def _require_only_agg_trades(records: Sequence[MarketRecord]) -> tuple[AggTrade, ...]:
    if not all(isinstance(record, AggTrade) for record in records):
        raise SourceContractError("agg_trade_record_required")
    return cast(tuple[AggTrade, ...], tuple(records))


async def _reject_conflicting_existing_identities(
    connection: asyncpg.Connection, trades: tuple[AggTrade, ...]
) -> None:
    seen: dict[tuple[object, ...], tuple[object, ...]] = {}
    # Sorted identity locks also protect writers belonging to different stream keys.
    for trade in sorted(
        trades, key=lambda t: (t.instrument_id, t.event_time, t.native_aggregate_id)
    ):
        values = _trade_db_tuple(trade)
        identity, economic = values[:3], values[3:9]
        if identity in seen and seen[identity] != economic:
            raise SourceContractError("agg_trade_identity_conflict")
        seen[identity] = economic
        await connection.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
            f"agg_trade:{trade.instrument_id}:{trade.event_time.isoformat()}:{trade.native_aggregate_id}",
        )
        row = await connection.fetchrow(
            "SELECT first_native_trade_id,last_native_trade_id,price,quantity,"
            "quote_quantity,buyer_is_maker FROM market_trades "
            "WHERE instrument_id=$1 AND event_time=$2 AND native_aggregate_id=$3",
            *identity,
        )
        if row is not None and tuple(row) != economic:
            raise SourceContractError("agg_trade_identity_conflict")


class TradeBatchWriter:
    async def write(self, connection: asyncpg.Connection, records: Sequence[MarketRecord]) -> int:
        trades = _require_only_agg_trades(records)
        await _reject_conflicting_existing_identities(connection, trades)
        inserted = 0
        for trade in trades:
            status = await connection.execute(
                "INSERT INTO market_trades(instrument_id,event_time,native_aggregate_id,"
                "first_native_trade_id,last_native_trade_id,price,quantity,quote_quantity,"
                "buyer_is_maker,source,received_time) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) "
                "ON CONFLICT(instrument_id,event_time,native_aggregate_id) DO NOTHING",
                *_trade_db_tuple(trade),
            )
            inserted += status == "INSERT 0 1"
        return inserted


@dataclass(frozen=True, slots=True)
class RawTradeRetentionState:
    instrument_id: int
    retained_from: datetime
    updated_at: datetime


class TradeRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self.pool = pool

    async def get_checkpoint(self, stream_key: str) -> CheckpointToken | None:
        async with self.pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT last_event_time,last_native_sequence FROM collector_checkpoints "
                "WHERE stream_key=$1",
                stream_key,
            )
        if row is None or row["last_event_time"] is None:
            return None
        return CheckpointToken(row["last_event_time"], row["last_native_sequence"], {})

    async def get_retained_from(self, instrument_id: int) -> datetime | None:
        async with self.pool.acquire() as connection:
            return cast(
                datetime | None,
                await connection.fetchval(
                    "SELECT retained_from FROM raw_trade_retention_state WHERE instrument_id=$1",
                    instrument_id,
                ),
            )

    async def get_retention_state(self, instrument_id: int) -> RawTradeRetentionState | None:
        async with self.pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT retained_from,updated_at FROM raw_trade_retention_state "
                "WHERE instrument_id=$1",
                instrument_id,
            )
        return (
            None
            if row is None
            else RawTradeRetentionState(instrument_id, row["retained_from"], row["updated_at"])
        )

    async def initialize_retained_from(
        self, connection: asyncpg.Connection, instrument_id: int, retained_from: datetime
    ) -> bool:
        status = await connection.execute(
            "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) VALUES($1,$2) "
            "ON CONFLICT(instrument_id) DO NOTHING",
            instrument_id,
            retained_from,
        )
        return bool(status == "INSERT 0 1")

    async def oldest_complete_day_before(
        self, cutoff: datetime
    ) -> tuple[datetime, datetime] | None:
        async with self.pool.acquire() as connection:
            start = await connection.fetchval(
                "SELECT date_trunc('day',min(event_time) AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' "
                "FROM market_trades WHERE event_time < $1",
                cutoff,
            )
        if start is None or start + timedelta(days=1) > cutoff:
            return None
        return start, start + timedelta(days=1)

    async def read_range(
        self, instrument_id: int, start: datetime, end: datetime
    ) -> tuple[AggTrade, ...]:
        async with self.pool.acquire() as connection:
            return await self.read_range_on(connection, instrument_id, start, end)

    async def read_range_on(
        self, connection: asyncpg.Connection, instrument_id: int, start: datetime, end: datetime
    ) -> tuple[AggTrade, ...]:
        rows = await connection.fetch(
            "SELECT instrument_id,event_time,native_aggregate_id,"
            "first_native_trade_id,last_native_trade_id,"
            "price,quantity,quote_quantity,buyer_is_maker,source,received_time "
            "FROM market_trades WHERE instrument_id=$1 AND event_time >= $2 AND event_time < $3 "
            "ORDER BY event_time,native_aggregate_id",
            instrument_id,
            start,
            end,
        )
        return tuple(AggTrade(*row) for row in rows)
