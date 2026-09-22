"""Settled funding persistence with immutable identity semantics."""

from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import cast

import asyncpg

from historian.domain.market import FundingSettlement, MarketRecord
from historian.exchanges.errors import SourceContractError
from historian.repositories.checkpoints import CheckpointToken, ConnectionPool

_COLUMNS = (
    "instrument_id,funding_time,funding_rate,mark_price,index_price,"
    "funding_interval_minutes,source,received_time"
)


def funding_values_compatible(old: FundingSettlement, new: FundingSettlement) -> bool:
    if old.funding_rate != new.funding_rate:
        return False
    for left, right in (
        (old.mark_price, new.mark_price),
        (old.index_price, new.index_price),
        (old.funding_interval_minutes, new.funding_interval_minutes),
    ):
        if left is not None and right is not None and left != right:
            return False
    return True


def _validate(records: Sequence[MarketRecord]) -> tuple[FundingSettlement, ...]:
    if not all(isinstance(record, FundingSettlement) for record in records):
        raise SourceContractError("writer_record_type_mismatch")
    settlements = cast(tuple[FundingSettlement, ...], tuple(records))
    for item in settlements:
        if (
            isinstance(item.instrument_id, bool)
            or item.instrument_id <= 0
            or item.source != "funding_rate_rest"
            or not _utc(item.funding_time)
            or not _utc(item.received_time)
        ):
            raise SourceContractError("funding_record_invalid")
    return settlements


def _utc(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() == timedelta(0)


def _merge(old: FundingSettlement, new: FundingSettlement) -> FundingSettlement | None:
    if not funding_values_compatible(old, new):
        raise SourceContractError("funding_identity_conflict")
    mark = old.mark_price if old.mark_price is not None else new.mark_price
    index = old.index_price if old.index_price is not None else new.index_price
    interval = (
        old.funding_interval_minutes
        if old.funding_interval_minutes is not None
        else new.funding_interval_minutes
    )
    if (mark, index, interval) == (
        old.mark_price,
        old.index_price,
        old.funding_interval_minutes,
    ):
        return None
    return FundingSettlement(
        old.instrument_id,
        old.funding_time,
        old.funding_rate,
        mark,
        index,
        interval,
        "funding_rate_rest",
        max(old.received_time, new.received_time),
    )


class FundingBatchWriter:
    async def write(self, connection: asyncpg.Connection, records: Sequence[MarketRecord]) -> int:
        settlements = _validate(records)
        changed = 0
        for incoming in settlements:
            identity = f"funding:{incoming.instrument_id}:{incoming.funding_time.isoformat()}"
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", identity
            )
            row = await connection.fetchrow(
                f"SELECT {_COLUMNS} FROM funding_rates "
                "WHERE instrument_id=$1 AND funding_time=$2 FOR UPDATE",
                incoming.instrument_id,
                incoming.funding_time,
            )
            selected = incoming if row is None else _merge(FundingSettlement(*row), incoming)
            if selected is None:
                continue
            status = await connection.execute(
                """
                INSERT INTO funding_rates(
                    instrument_id,funding_time,funding_rate,mark_price,index_price,
                    funding_interval_minutes,source,received_time
                ) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
                ON CONFLICT(instrument_id,funding_time) DO UPDATE SET
                    mark_price=EXCLUDED.mark_price,index_price=EXCLUDED.index_price,
                    funding_interval_minutes=EXCLUDED.funding_interval_minutes,
                    received_time=EXCLUDED.received_time
                """,
                *tuple(getattr(selected, name) for name in selected.__dataclass_fields__),
            )
            changed += int(status.rsplit(" ", 1)[-1])
        return changed


class FundingRepository:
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

    async def read_range(
        self, instrument_id: int, start: datetime, end: datetime
    ) -> tuple[FundingSettlement, ...]:
        async with self.pool.acquire() as connection:
            rows = await connection.fetch(
                f"SELECT {_COLUMNS} FROM funding_rates WHERE instrument_id=$1 "
                "AND funding_time >= $2 AND funding_time < $3 ORDER BY funding_time",
                instrument_id,
                start,
                end,
            )
        return tuple(FundingSettlement(*row) for row in rows)

    async def latest_before(self, instrument_id: int, before: datetime) -> FundingSettlement | None:
        async with self.pool.acquire() as connection:
            row = await connection.fetchrow(
                f"SELECT {_COLUMNS} FROM funding_rates WHERE instrument_id=$1 "
                "AND funding_time < $2 ORDER BY funding_time DESC LIMIT 1",
                instrument_id,
                before,
            )
        return None if row is None else FundingSettlement(*row)
