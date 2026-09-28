"""Connection-bound repeatable-read streams for training exports."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import cast
from uuid import UUID

import asyncpg

from historian.domain.errors import (
    DataInvariantError,
    RangeNotFinalizedError,
    RangeNotRetainedError,
)
from historian.domain.exports import (
    CandleExportSelection,
    FundingExportSelection,
    OpenInterestExportSelection,
    ResolvedExportSelection,
    StatisticsExportSelection,
)
from historian.domain.market import FeedType
from historian.domain.query import (
    CandleRecord,
    FundingRecord,
    GapStatus,
    JsonValue,
    OpenInterestRecord,
    QueryGap,
    StatisticsRecord,
)
from historian.domain.statistics import DurationCode


@dataclass(frozen=True, slots=True)
class SnapshotContext:
    snapshot_started_at: datetime
    source_cutoff: datetime


class ExportDataRepository:
    async def snapshot_context(
        self, connection: asyncpg.Connection, requested_end: datetime
    ) -> SnapshotContext:
        end = _utc(requested_end)
        snapshot_started_at = _datetime(await connection.fetchval("SELECT transaction_timestamp()"))
        if end > snapshot_started_at:
            raise RangeNotFinalizedError()
        return SnapshotContext(snapshot_started_at, end)

    async def statistics_retained_from(
        self, connection: asyncpg.Connection, selection: ResolvedExportSelection
    ) -> datetime | None:
        item = selection.selection
        if not isinstance(item, StatisticsExportSelection):
            return None
        value = await connection.fetchval(
            "SELECT eol_through FROM statistics_retention_state "
            "WHERE instrument_id=$1 AND duration_code=$2 AND feature_schema_version=$3",
            selection.instrument_id,
            item.duration_code.value,
            item.feature_schema_version,
        )
        return None if value is None else _datetime(value)

    def assert_retained(
        self,
        selection: ResolvedExportSelection,
        start: datetime,
        retained_from: datetime | None,
    ) -> None:
        if isinstance(selection.selection, StatisticsExportSelection) and retained_from is not None:
            if _utc(start) < _utc(retained_from):
                raise RangeNotRetainedError()

    async def assert_finalized(
        self,
        connection: asyncpg.Connection,
        selection: ResolvedExportSelection,
        start: datetime,
        end: datetime,
    ) -> None:
        range_start, range_end = _range(start, end)
        item = selection.selection
        if isinstance(item, CandleExportSelection):
            exists = await connection.fetchval(
                """
                SELECT EXISTS(
                    SELECT 1 FROM market_candles
                    WHERE instrument_id=$1 AND interval_seconds=$2
                      AND open_time >= $3 AND open_time < $4 AND NOT is_closed
                )
                """,
                selection.instrument_id,
                item.interval_seconds,
                range_start,
                range_end,
            )
        elif isinstance(item, StatisticsExportSelection):
            exists = await connection.fetchval(
                """
                SELECT EXISTS(
                    SELECT 1 FROM market_statistics
                    WHERE instrument_id=$1 AND duration_code=$2
                      AND feature_schema_version=$3
                      AND start_time >= $4 AND start_time < $5 AND NOT is_final
                )
                """,
                selection.instrument_id,
                item.duration_code.value,
                item.feature_schema_version,
                range_start,
                range_end,
            )
        elif isinstance(item, (FundingExportSelection, OpenInterestExportSelection)):
            return
        else:
            raise DataInvariantError()
        if exists is not False:
            if exists is True:
                raise RangeNotFinalizedError()
            raise DataInvariantError()

    async def stream_candles(
        self,
        connection: asyncpg.Connection,
        selection: ResolvedExportSelection,
        start: datetime,
        end: datetime,
        fetch_rows: int,
    ) -> AsyncIterator[CandleRecord]:
        item = selection.selection
        if not isinstance(item, CandleExportSelection):
            raise DataInvariantError()
        range_start, range_end = _range(start, end)
        async for row in connection.cursor(
            """
            SELECT interval_seconds,open_time,close_time,open,high,low,close,base_volume,
                   quote_volume,trade_count,taker_buy_base_volume,taker_buy_quote_volume,
                   is_closed,source,received_time
            FROM market_candles
            WHERE instrument_id=$1 AND interval_seconds=$2 AND is_closed
              AND open_time >= $3 AND open_time < $4
            ORDER BY open_time ASC
            """,
            selection.instrument_id,
            item.interval_seconds,
            range_start,
            range_end,
            prefetch=_fetch_rows(fetch_rows),
        ):
            yield _candle(row)

    async def stream_funding(
        self,
        connection: asyncpg.Connection,
        selection: ResolvedExportSelection,
        start: datetime,
        end: datetime,
        fetch_rows: int,
    ) -> AsyncIterator[FundingRecord]:
        if not isinstance(selection.selection, FundingExportSelection):
            raise DataInvariantError()
        range_start, range_end = _range(start, end)
        async for row in connection.cursor(
            """
            SELECT funding_time,funding_rate,mark_price,index_price,funding_interval_minutes,
                   source,received_time
            FROM funding_rates
            WHERE instrument_id=$1 AND funding_time >= $2 AND funding_time < $3
            ORDER BY funding_time ASC
            """,
            selection.instrument_id,
            range_start,
            range_end,
            prefetch=_fetch_rows(fetch_rows),
        ):
            yield _funding(row)

    async def stream_open_interest(
        self,
        connection: asyncpg.Connection,
        selection: ResolvedExportSelection,
        start: datetime,
        end: datetime,
        fetch_rows: int,
    ) -> AsyncIterator[OpenInterestRecord]:
        item = selection.selection
        if not isinstance(item, OpenInterestExportSelection):
            raise DataInvariantError()
        range_start, range_end = _range(start, end)
        async for row in connection.cursor(
            """
            SELECT resolution_seconds,sample_time,open_interest,open_interest_value,
                   source,received_time
            FROM open_interest
            WHERE instrument_id=$1 AND resolution_seconds=$2
              AND sample_time >= $3 AND sample_time < $4
            ORDER BY sample_time ASC
            """,
            selection.instrument_id,
            item.resolution_seconds,
            range_start,
            range_end,
            prefetch=_fetch_rows(fetch_rows),
        ):
            yield _open_interest(row)

    async def stream_statistics(
        self,
        connection: asyncpg.Connection,
        selection: ResolvedExportSelection,
        start: datetime,
        end: datetime,
        fetch_rows: int,
    ) -> AsyncIterator[StatisticsRecord]:
        item = selection.selection
        if not isinstance(item, StatisticsExportSelection):
            raise DataInvariantError()
        range_start, range_end = _range(start, end)
        async for row in connection.cursor(
            """
            SELECT duration_code,start_time,end_time,feature_schema_version,source_cutoff,
                   computed_at,is_final,features::text AS features,coverage::text AS coverage
            FROM market_statistics
            WHERE instrument_id=$1 AND duration_code=$2 AND feature_schema_version=$3
              AND is_final AND start_time >= $4 AND start_time < $5
            ORDER BY start_time ASC
            """,
            selection.instrument_id,
            item.duration_code.value,
            item.feature_schema_version,
            range_start,
            range_end,
            prefetch=_fetch_rows(fetch_rows),
        ):
            yield _statistics(row)

    async def read_known_gaps(
        self,
        connection: asyncpg.Connection,
        selection: ResolvedExportSelection,
        start: datetime,
        end: datetime,
    ) -> Sequence[QueryGap]:
        range_start, range_end = _range(start, end)
        item = selection.selection
        if isinstance(item, CandleExportSelection):
            feeds = [FeedType.CANDLE.value]
        elif isinstance(item, FundingExportSelection):
            feeds = [FeedType.FUNDING.value]
        elif isinstance(item, OpenInterestExportSelection):
            feeds = [FeedType.OPEN_INTEREST.value]
        elif isinstance(item, StatisticsExportSelection):
            feeds = [feed.value for feed in FeedType]
        else:
            raise DataInvariantError()
        rows = await connection.fetch(
            """
            SELECT id,feed_type,gap_start,gap_end,first_sequence,last_sequence,status,reason
            FROM ingestion_gaps
            WHERE instrument_id=$1 AND feed_type=ANY($2::text[])
              AND status=ANY($3::text[]) AND gap_start < $5 AND gap_end > $4
            ORDER BY gap_start ASC,id ASC
            """,
            selection.instrument_id,
            feeds,
            ["detected", "queued", "repairing", "failed"],
            range_start,
            range_end,
        )
        return tuple(_gap(row) for row in rows)


def _candle(row: Mapping[str, object]) -> CandleRecord:
    return CandleRecord(
        interval_seconds=_int(row["interval_seconds"], positive=True),
        open_time=_datetime(row["open_time"]),
        close_time=_datetime(row["close_time"]),
        open=_decimal(row["open"]),
        high=_decimal(row["high"]),
        low=_decimal(row["low"]),
        close=_decimal(row["close"]),
        base_volume=_decimal(row["base_volume"]),
        quote_volume=_optional_decimal(row["quote_volume"]),
        trade_count=_optional_int(row["trade_count"]),
        taker_buy_base_volume=_optional_decimal(row["taker_buy_base_volume"]),
        taker_buy_quote_volume=_optional_decimal(row["taker_buy_quote_volume"]),
        is_closed=_bool(row["is_closed"]),
        source=_string(row["source"]),
        received_time=_datetime(row["received_time"]),
    )


def _funding(row: Mapping[str, object]) -> FundingRecord:
    return FundingRecord(
        funding_time=_datetime(row["funding_time"]),
        funding_rate=_decimal(row["funding_rate"]),
        mark_price=_optional_decimal(row["mark_price"]),
        index_price=_optional_decimal(row["index_price"]),
        funding_interval_minutes=_optional_int(row["funding_interval_minutes"]),
        source=_string(row["source"]),
        received_time=_datetime(row["received_time"]),
    )


def _open_interest(row: Mapping[str, object]) -> OpenInterestRecord:
    return OpenInterestRecord(
        resolution_seconds=_int(row["resolution_seconds"], positive=True),
        sample_time=_datetime(row["sample_time"]),
        open_interest=_decimal(row["open_interest"]),
        open_interest_value=_optional_decimal(row["open_interest_value"]),
        source=_string(row["source"]),
        received_time=_datetime(row["received_time"]),
    )


def _statistics(row: Mapping[str, object]) -> StatisticsRecord:
    return StatisticsRecord(
        duration_code=DurationCode(_string(row["duration_code"])),
        start_time=_datetime(row["start_time"]),
        end_time=_datetime(row["end_time"]),
        feature_schema_version=_int(row["feature_schema_version"], positive=True),
        source_cutoff=_datetime(row["source_cutoff"]),
        computed_at=_datetime(row["computed_at"]),
        is_final=_bool(row["is_final"]),
        features=_json_object(row["features"]),
        coverage=_json_object(row["coverage"]),
    )


def _gap(row: Mapping[str, object]) -> QueryGap:
    identifier = row["id"]
    if not isinstance(identifier, UUID):
        raise DataInvariantError()
    return QueryGap(
        gap_id=identifier,
        feed_type=FeedType(_string(row["feed_type"])),
        start=_datetime(row["gap_start"]),
        end=_datetime(row["gap_end"]),
        first_sequence=_optional_int(row["first_sequence"]),
        last_sequence=_optional_int(row["last_sequence"]),
        status=GapStatus(_string(row["status"])),
        reason=_string(row["reason"]),
    )


def _range(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    normalized = (_utc(start), _utc(end))
    if normalized[0] >= normalized[1]:
        raise DataInvariantError()
    return normalized


def _fetch_rows(value: int) -> int:
    if type(value) is not int or value <= 0:
        raise DataInvariantError()
    return value


def _datetime(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise DataInvariantError()
    return _utc(value)


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise DataInvariantError()
    offset = value.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise DataInvariantError()
    return value.astimezone(UTC)


def _string(value: object) -> str:
    if not isinstance(value, str):
        raise DataInvariantError()
    return value


def _int(value: object, *, positive: bool = False) -> int:
    if type(value) is not int or (positive and value <= 0):
        raise DataInvariantError()
    return value


def _optional_int(value: object) -> int | None:
    return None if value is None else _int(value)


def _decimal(value: object) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise DataInvariantError()
    return value


def _optional_decimal(value: object) -> Decimal | None:
    return None if value is None else _decimal(value)


def _bool(value: object) -> bool:
    if type(value) is not bool:
        raise DataInvariantError()
    return value


def _json_object(value: object) -> dict[str, JsonValue]:
    if not isinstance(value, str):
        raise DataInvariantError()
    parsed = json.loads(value)
    if not isinstance(parsed, dict) or not all(isinstance(key, str) for key in parsed):
        raise DataInvariantError()
    return cast(dict[str, JsonValue], parsed)
