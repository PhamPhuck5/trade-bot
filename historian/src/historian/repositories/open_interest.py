"""Native current and historical open-interest persistence."""

from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import cast

import asyncpg

from historian.domain.market import MarketRecord, OpenInterestSample
from historian.exchanges.errors import SourceContractError
from historian.repositories.checkpoints import CheckpointToken, ConnectionPool

_COLUMNS = (
    "instrument_id,resolution_seconds,sample_time,open_interest,"
    "open_interest_value,source,source_priority,received_time"
)
_SOURCE_PRIORITIES = {"current_poll": 10, "historical_rest": 20}


def _validate(records: Sequence[MarketRecord]) -> tuple[OpenInterestSample, ...]:
    if not all(isinstance(record, OpenInterestSample) for record in records):
        raise SourceContractError("writer_record_type_mismatch")
    samples = cast(tuple[OpenInterestSample, ...], tuple(records))
    for item in samples:
        if (
            isinstance(item.instrument_id, bool)
            or item.instrument_id <= 0
            or isinstance(item.resolution_seconds, bool)
            or item.resolution_seconds <= 0
            or _SOURCE_PRIORITIES.get(item.source) != item.source_priority
            or not _utc(item.sample_time)
            or not _utc(item.received_time)
        ):
            raise SourceContractError("open_interest_record_invalid")
    return samples


def _utc(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() == timedelta(0)


def _economic(item: OpenInterestSample) -> tuple[object, ...]:
    return item.open_interest, item.open_interest_value


def _choose(old: OpenInterestSample | None, new: OpenInterestSample) -> OpenInterestSample | None:
    if old is None:
        return new
    if new.source_priority < old.source_priority:
        return None
    if new.source_priority > old.source_priority:
        return new
    if _economic(old) == _economic(new):
        return new if new.received_time > old.received_time else None
    if new.received_time < old.received_time:
        return None
    if new.received_time == old.received_time:
        raise SourceContractError("open_interest_identity_conflict")
    return new


class OpenInterestBatchWriter:
    async def write(self, connection: asyncpg.Connection, records: Sequence[MarketRecord]) -> int:
        samples = _validate(records)
        changed = 0
        for incoming in samples:
            identity = (
                f"open-interest:{incoming.instrument_id}:"
                f"{incoming.resolution_seconds}:{incoming.sample_time.isoformat()}"
            )
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", identity
            )
            row = await connection.fetchrow(
                f"SELECT {_COLUMNS} FROM open_interest WHERE instrument_id=$1 "
                "AND resolution_seconds=$2 AND sample_time=$3 FOR UPDATE",
                incoming.instrument_id,
                incoming.resolution_seconds,
                incoming.sample_time,
            )
            selected = _choose(None if row is None else OpenInterestSample(*row), incoming)
            if selected is None:
                continue
            status = await connection.execute(
                """
                INSERT INTO open_interest(
                    instrument_id,resolution_seconds,sample_time,open_interest,
                    open_interest_value,source,source_priority,received_time
                ) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
                ON CONFLICT(instrument_id,resolution_seconds,sample_time) DO UPDATE SET
                    open_interest=EXCLUDED.open_interest,
                    open_interest_value=EXCLUDED.open_interest_value,
                    source=EXCLUDED.source,source_priority=EXCLUDED.source_priority,
                    received_time=EXCLUDED.received_time
                """,
                *tuple(getattr(selected, name) for name in selected.__dataclass_fields__),
            )
            changed += int(status.rsplit(" ", 1)[-1])
        return changed


class OpenInterestRepository:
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
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        *,
        resolutions_seconds: frozenset[int] = frozenset({60, 300}),
    ) -> tuple[OpenInterestSample, ...]:
        async with self.pool.acquire() as connection:
            rows = await connection.fetch(
                f"SELECT {_COLUMNS} FROM open_interest WHERE instrument_id=$1 "
                "AND sample_time >= $2 AND sample_time < $3 "
                "AND resolution_seconds=ANY($4::integer[]) "
                "ORDER BY sample_time,resolution_seconds",
                instrument_id,
                start,
                end,
                list(resolutions_seconds),
            )
        return tuple(OpenInterestSample(*row) for row in rows)

    async def latest_before(
        self,
        instrument_id: int,
        before: datetime,
        *,
        resolutions_seconds: frozenset[int] = frozenset({60, 300}),
    ) -> OpenInterestSample | None:
        async with self.pool.acquire() as connection:
            row = await connection.fetchrow(
                f"SELECT {_COLUMNS} FROM open_interest WHERE instrument_id=$1 "
                "AND sample_time < $2 AND resolution_seconds=ANY($3::integer[]) "
                "ORDER BY sample_time DESC,source_priority DESC,received_time DESC LIMIT 1",
                instrument_id,
                before,
                list(resolutions_seconds),
            )
        return None if row is None else OpenInterestSample(*row)
