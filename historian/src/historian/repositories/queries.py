"""Read-only, keyset-paginated market query repository."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal, Protocol, cast
from uuid import UUID

import asyncpg

from historian.domain.errors import DatabaseUnavailable, DataInvariantError
from historian.domain.market import FeedType, MarketType
from historian.domain.query import (
    CandleRecord,
    FundingRecord,
    GapStatus,
    InstrumentListQuery,
    InstrumentRecord,
    JsonValue,
    LatestPriceRecord,
    MarketKey,
    OpenInterestRecord,
    QueryGap,
    StatisticsRecord,
    TradeRecord,
)
from historian.domain.statistics import DurationCode
from historian.repositories.derived_candles import DerivedCandleRepository


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


@dataclass(frozen=True, slots=True)
class ResolvedInstrument:
    instrument_id: int
    record: InstrumentRecord
    created_at: datetime


class QueryRepository:
    """Perform exact, bound, read-only queries against persisted market data."""

    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool
        self._derived_candles = DerivedCandleRepository(pool)

    async def database_now(self) -> datetime:
        row = await self._fetchrow("SELECT clock_timestamp() AS database_now")
        if row is None:
            raise DataInvariantError() from None
        return _map_value(lambda: _datetime(row["database_now"]))

    async def resolve_instrument(self, key: MarketKey) -> ResolvedInstrument | None:
        row = await self._fetchrow(
            f"""
            {_INSTRUMENT_SELECT}
            WHERE instrument.exchange=$1
              AND instrument.market_type=$2
              AND instrument.symbol=$3
            """,
            key.exchange,
            key.market_type.value,
            key.symbol,
        )
        return None if row is None else _map_value(lambda: _instrument(row))

    async def list_instruments(
        self,
        query: InstrumentListQuery,
        cutoff: datetime,
        after_key: tuple[str, str, str] | None,
        fetch_limit: int,
    ) -> Sequence[ResolvedInstrument]:
        _require_utc(cutoff)
        _require_fetch_limit(fetch_limit)
        conditions = ["instrument.created_at <= $1"]
        arguments: list[object] = [cutoff]

        def add_condition(sql: str, value: object) -> None:
            arguments.append(value)
            conditions.append(sql.format(parameter=len(arguments)))

        if query.exchange is not None:
            add_condition("instrument.exchange=${parameter}", query.exchange)
        if query.market_type is not None:
            add_condition("instrument.market_type=${parameter}", query.market_type.value)
        if query.symbols:
            add_condition("instrument.symbol=ANY(${parameter}::text[])", list(query.symbols))
        if query.status is not None:
            add_condition("instrument.status=${parameter}", query.status)
        if after_key is not None:
            if len(after_key) != 3 or any(not isinstance(value, str) for value in after_key):
                raise DataInvariantError() from None
            arguments.extend(after_key)
            position = len(arguments) - 2
            conditions.append(
                "(instrument.exchange,instrument.market_type,instrument.symbol) "
                f"> (${position},${position + 1},${position + 2})"
            )
        arguments.append(fetch_limit)
        rows = await self._fetch(
            f"""
            {_INSTRUMENT_SELECT}
            WHERE {" AND ".join(conditions)}
            ORDER BY instrument.exchange ASC,instrument.market_type ASC,instrument.symbol ASC
            LIMIT ${len(arguments)}
            """,
            *arguments,
        )
        return _map_value(lambda: tuple(_instrument(row) for row in rows))

    async def latest_trade_prices(
        self, instruments: Sequence[ResolvedInstrument], as_of: datetime
    ) -> Mapping[int, LatestPriceRecord]:
        _require_utc(as_of)
        by_id = {instrument.instrument_id: instrument for instrument in instruments}
        if not by_id:
            return {}
        if len(by_id) != len(instruments):
            raise DataInvariantError() from None
        rows = await self._fetch(
            """
            SELECT requested.instrument_id,latest.event_time,latest.price
            FROM unnest($1::bigint[]) WITH ORDINALITY AS requested(instrument_id,ordinality)
            JOIN raw_trade_retention_state AS retention
              ON retention.instrument_id=requested.instrument_id
            CROSS JOIN LATERAL (
                SELECT trade.event_time,trade.price
                FROM market_trades AS trade
                WHERE trade.instrument_id=requested.instrument_id
                  AND trade.event_time >= retention.retained_from
                ORDER BY trade.event_time DESC,trade.native_aggregate_id DESC
                LIMIT 1
            ) AS latest
            ORDER BY requested.ordinality
            """,
            list(by_id),
        )

        def map_rows() -> dict[int, LatestPriceRecord]:
            result: dict[int, LatestPriceRecord] = {}
            for row in rows:
                instrument_id = _int(row["instrument_id"])
                instrument = by_id.get(instrument_id)
                if instrument is None or instrument_id in result:
                    raise DataInvariantError() from None
                event_time = _datetime(row["event_time"])
                age_seconds = max(0, int((as_of - event_time).total_seconds()))
                record = instrument.record
                result[instrument_id] = LatestPriceRecord(
                    exchange=record.exchange,
                    market_type=record.market_type,
                    symbol=record.symbol,
                    price=_decimal(row["price"]),
                    price_time=event_time,
                    source="agg_trade",
                    age_seconds=age_seconds,
                )
            return result

        return _map_value(map_rows)

    async def read_trades(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: tuple[datetime, int] | None,
        fetch_limit: int,
    ) -> Sequence[TradeRecord]:
        arguments = _series_arguments(instrument_id, start, end, cutoff)
        after_sql = ""
        if after is not None:
            after_time, after_id = after
            _require_utc(after_time)
            _require_int(after_id)
            arguments.extend((after_time, after_id))
            after_sql = (
                f"AND (event_time,native_aggregate_id) > (${len(arguments) - 1},${len(arguments)})"
            )
        _require_fetch_limit(fetch_limit)
        arguments.append(fetch_limit)
        rows = await self._fetch(
            f"""
            SELECT event_time,native_aggregate_id,first_native_trade_id,last_native_trade_id,
                   price,quantity,quote_quantity,buyer_is_maker,source,received_time
            FROM market_trades
            WHERE instrument_id=$1
              AND event_time >= $2 AND event_time < $3 AND event_time < $4
              {after_sql}
            ORDER BY event_time ASC,native_aggregate_id ASC
            LIMIT ${len(arguments)}
            """,
            *arguments,
        )
        return _map_value(lambda: tuple(_trade(row) for row in rows))

    async def read_candles(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        interval_seconds: int,
        include_open: bool,
    ) -> Sequence[CandleRecord]:
        arguments = _series_arguments(instrument_id, start, end, cutoff)
        _require_positive_int(interval_seconds)
        if type(include_open) is not bool:
            raise DataInvariantError() from None
        arguments.extend((interval_seconds, include_open))
        after_sql = ""
        if after is not None:
            _require_utc(after)
            arguments.append(after)
            after_sql = f"AND open_time > ${len(arguments)}"
        _require_fetch_limit(fetch_limit)
        arguments.append(fetch_limit)
        rows = await self._fetch(
            f"""
            SELECT interval_seconds,open_time,close_time,open,high,low,close,base_volume,
                   quote_volume,trade_count,taker_buy_base_volume,taker_buy_quote_volume,
                   is_closed,source,received_time
            FROM market_candles
            WHERE instrument_id=$1
              AND open_time >= $2 AND open_time < $3 AND open_time < $4
              AND interval_seconds=$5 AND ($6 OR is_closed)
              {after_sql}
            ORDER BY open_time ASC
            LIMIT ${len(arguments)}
            """,
            *arguments,
        )
        return _map_value(lambda: tuple(_candle(row) for row in rows))

    async def read_derived_candles(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        interval_seconds: Literal[300, 900],
        include_open: bool,
    ) -> Sequence[CandleRecord]:
        _series_arguments(instrument_id, start, end, cutoff)
        if interval_seconds not in (300, 900) or type(include_open) is not bool:
            raise DataInvariantError() from None
        if after is not None:
            _require_utc(after)
        _require_fetch_limit(fetch_limit)
        rows = await self._derived_candles.read(
            instrument_id,
            start,
            end,
            cutoff,
            after,
            fetch_limit,
            interval_seconds=interval_seconds,
            include_open=include_open,
        )
        return _map_value(lambda: tuple(_candle(row) for row in rows))

    async def read_funding(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
    ) -> Sequence[FundingRecord]:
        arguments = _series_arguments(instrument_id, start, end, cutoff)
        after_sql = _single_after(arguments, after, "funding_time")
        _require_fetch_limit(fetch_limit)
        arguments.append(fetch_limit)
        rows = await self._fetch(
            f"""
            SELECT funding_time,funding_rate,mark_price,index_price,funding_interval_minutes,
                   source,received_time
            FROM funding_rates
            WHERE instrument_id=$1
              AND funding_time >= $2 AND funding_time < $3 AND funding_time < $4
              {after_sql}
            ORDER BY funding_time ASC
            LIMIT ${len(arguments)}
            """,
            *arguments,
        )
        return _map_value(lambda: tuple(_funding(row) for row in rows))

    async def read_open_interest(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        resolution_seconds: int,
    ) -> Sequence[OpenInterestRecord]:
        arguments = _series_arguments(instrument_id, start, end, cutoff)
        _require_positive_int(resolution_seconds)
        arguments.append(resolution_seconds)
        after_sql = _single_after(arguments, after, "sample_time")
        _require_fetch_limit(fetch_limit)
        arguments.append(fetch_limit)
        rows = await self._fetch(
            f"""
            SELECT resolution_seconds,sample_time,open_interest,open_interest_value,
                   source,received_time
            FROM open_interest
            WHERE instrument_id=$1
              AND sample_time >= $2 AND sample_time < $3 AND sample_time < $4
              AND resolution_seconds=$5
              {after_sql}
            ORDER BY sample_time ASC
            LIMIT ${len(arguments)}
            """,
            *arguments,
        )
        return _map_value(lambda: tuple(_open_interest(row) for row in rows))

    async def read_statistics(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: datetime | None,
        fetch_limit: int,
        *,
        duration_code: DurationCode,
        feature_schema_version: int,
    ) -> Sequence[StatisticsRecord]:
        arguments = _series_arguments(instrument_id, start, end, cutoff)
        if not isinstance(duration_code, DurationCode):
            raise DataInvariantError() from None
        _require_positive_int(feature_schema_version)
        arguments.extend((duration_code.value, feature_schema_version))
        after_sql = _single_after(arguments, after, "start_time")
        _require_fetch_limit(fetch_limit)
        arguments.append(fetch_limit)
        rows = await self._fetch(
            f"""
            SELECT duration_code,start_time,end_time,feature_schema_version,source_cutoff,
                   computed_at,is_final,features::text AS features,coverage::text AS coverage
            FROM market_statistics
            WHERE instrument_id=$1
              AND start_time >= $2 AND start_time < $3 AND start_time < $4
              AND duration_code=$5 AND feature_schema_version=$6
              {after_sql}
            ORDER BY start_time ASC
            LIMIT ${len(arguments)}
            """,
            *arguments,
        )
        return _map_value(lambda: tuple(_statistics(row) for row in rows))

    async def read_gaps(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        cutoff: datetime,
        after: tuple[datetime, UUID] | None,
        fetch_limit: int,
        *,
        feed_types: tuple[FeedType, ...],
        statuses: tuple[GapStatus, ...],
    ) -> Sequence[QueryGap]:
        _require_positive_int(instrument_id)
        _require_range(start, end, cutoff)
        arguments: list[object] = [instrument_id, start, end, cutoff]
        conditions = [
            "instrument_id=$1",
            "gap_start < $3",
            "gap_end > $2",
            "gap_start < $4",
        ]
        if feed_types:
            if any(not isinstance(feed, FeedType) for feed in feed_types):
                raise DataInvariantError() from None
            arguments.append([feed.value for feed in feed_types])
            conditions.append(f"feed_type=ANY(${len(arguments)}::text[])")
        if statuses:
            if any(not isinstance(status, GapStatus) for status in statuses):
                raise DataInvariantError() from None
            arguments.append([status.value for status in statuses])
            conditions.append(f"status=ANY(${len(arguments)}::text[])")
        if after is not None:
            after_time, after_id = after
            _require_utc(after_time)
            if not isinstance(after_id, UUID):
                raise DataInvariantError() from None
            arguments.extend((after_time, after_id))
            conditions.append(f"(gap_start,id) > (${len(arguments) - 1},${len(arguments)})")
        _require_fetch_limit(fetch_limit)
        arguments.append(fetch_limit)
        rows = await self._fetch(
            f"""
            SELECT id,feed_type,gap_start,gap_end,first_sequence,last_sequence,status,reason
            FROM ingestion_gaps
            WHERE {" AND ".join(conditions)}
            ORDER BY gap_start ASC,id ASC
            LIMIT ${len(arguments)}
            """,
            *arguments,
        )
        return _map_value(lambda: tuple(_gap(row) for row in rows))

    async def raw_trade_retained_from(self, instrument_id: int) -> datetime | None:
        _require_positive_int(instrument_id)
        row = await self._fetchrow(
            "SELECT retained_from FROM raw_trade_retention_state WHERE instrument_id=$1",
            instrument_id,
        )
        return None if row is None else _map_value(lambda: _datetime(row["retained_from"]))

    async def statistics_retained_from(
        self,
        instrument_id: int,
        duration_code: DurationCode,
        feature_schema_version: int,
    ) -> datetime | None:
        _require_positive_int(instrument_id)
        if not isinstance(duration_code, DurationCode):
            raise DataInvariantError() from None
        _require_positive_int(feature_schema_version)
        row = await self._fetchrow(
            "SELECT eol_through FROM statistics_retention_state WHERE instrument_id=$1 "
            "AND duration_code=$2 AND feature_schema_version=$3",
            instrument_id,
            duration_code.value,
            feature_schema_version,
        )
        return None if row is None else _map_value(lambda: _datetime(row["eol_through"]))

    async def archive_coverage_pending(
        self,
        instrument_id: int,
        start: datetime,
        end: datetime,
        *,
        data_types: tuple[str, ...],
    ) -> bool:
        _require_positive_int(instrument_id)
        _require_range(start, end, end)
        if not data_types or any(not isinstance(item, str) or not item for item in data_types):
            raise DataInvariantError() from None
        row = await self._fetchrow(
            "SELECT EXISTS(SELECT 1 FROM archive_imports "
            "WHERE instrument_id=$1 AND data_type=ANY($2::text[]) "
            "AND status <> 'completed' AND period_start < $4 AND period_end > $3) "
            "AS pending",
            instrument_id,
            list(data_types),
            start,
            end,
        )
        if row is None or type(row["pending"]) is not bool:
            raise DataInvariantError() from None
        return row["pending"]

    async def _fetch(self, sql: str, *arguments: object) -> Sequence[asyncpg.Record]:
        try:
            async with self._pool.acquire() as connection:
                return cast(Sequence[asyncpg.Record], await connection.fetch(sql, *arguments))
        except (TimeoutError, OSError, asyncpg.PostgresConnectionError, asyncpg.InterfaceError):
            raise DatabaseUnavailable() from None
        except asyncpg.PostgresError:
            raise DataInvariantError() from None

    async def _fetchrow(self, sql: str, *arguments: object) -> asyncpg.Record | None:
        try:
            async with self._pool.acquire() as connection:
                return await connection.fetchrow(sql, *arguments)
        except (TimeoutError, OSError, asyncpg.PostgresConnectionError, asyncpg.InterfaceError):
            raise DatabaseUnavailable() from None
        except asyncpg.PostgresError:
            raise DataInvariantError() from None


_INSTRUMENT_SELECT = """
SELECT instrument.id,instrument.exchange,instrument.market_type,instrument.symbol,
       instrument.exchange_symbol,instrument.base_asset,instrument.quote_asset,
       instrument.margin_asset,instrument.contract_type,instrument.contract_size,
       instrument.status,instrument.price_precision,instrument.quantity_precision,
       instrument.tick_size,instrument.step_size,instrument.min_qty,instrument.max_qty,
       instrument.min_notional,instrument.funding_interval_minutes,instrument.onboard_time,
       instrument.delivery_time,instrument.created_at,
       (SELECT max(observation.observed_at)
        FROM instrument_metadata_observations AS observation
        WHERE observation.instrument_id=instrument.id) AS metadata_observed_at
FROM instruments AS instrument
"""


def _series_arguments(
    instrument_id: int, start: datetime, end: datetime, cutoff: datetime
) -> list[object]:
    _require_positive_int(instrument_id)
    _require_range(start, end, cutoff)
    return [instrument_id, start, end, cutoff]


def _single_after(arguments: list[object], after: datetime | None, column: str) -> str:
    if after is None:
        return ""
    _require_utc(after)
    arguments.append(after)
    return f"AND {column} > ${len(arguments)}"


def _instrument(row: asyncpg.Record) -> ResolvedInstrument:
    record = InstrumentRecord(
        exchange=_str(row["exchange"]),
        market_type=MarketType(_str(row["market_type"])),
        symbol=_str(row["symbol"]),
        exchange_symbol=_str(row["exchange_symbol"]),
        base_asset=_str(row["base_asset"]),
        quote_asset=_str(row["quote_asset"]),
        margin_asset=_optional_str(row["margin_asset"]),
        contract_type=_optional_str(row["contract_type"]),
        contract_size=_optional_decimal(row["contract_size"]),
        status=_str(row["status"]),
        price_precision=_optional_int(row["price_precision"]),
        quantity_precision=_optional_int(row["quantity_precision"]),
        tick_size=_optional_decimal(row["tick_size"]),
        step_size=_optional_decimal(row["step_size"]),
        min_qty=_optional_decimal(row["min_qty"]),
        max_qty=_optional_decimal(row["max_qty"]),
        min_notional=_optional_decimal(row["min_notional"]),
        funding_interval_minutes=_optional_int(row["funding_interval_minutes"]),
        onboard_time=_optional_datetime(row["onboard_time"]),
        delivery_time=_optional_datetime(row["delivery_time"]),
        metadata_observed_at=_optional_datetime(row["metadata_observed_at"]),
    )
    return ResolvedInstrument(
        instrument_id=_positive_int(row["id"]),
        record=record,
        created_at=_datetime(row["created_at"]),
    )


def _trade(row: asyncpg.Record) -> TradeRecord:
    return TradeRecord(
        event_time=_datetime(row["event_time"]),
        native_aggregate_id=_int(row["native_aggregate_id"]),
        first_native_trade_id=_optional_int(row["first_native_trade_id"]),
        last_native_trade_id=_optional_int(row["last_native_trade_id"]),
        price=_decimal(row["price"]),
        quantity=_decimal(row["quantity"]),
        quote_quantity=_decimal(row["quote_quantity"]),
        buyer_is_maker=_bool(row["buyer_is_maker"]),
        source=_str(row["source"]),
        received_time=_datetime(row["received_time"]),
    )


def _candle(row: asyncpg.Record) -> CandleRecord:
    return CandleRecord(
        interval_seconds=_positive_int(row["interval_seconds"]),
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
        source=_str(row["source"]),
        received_time=_datetime(row["received_time"]),
    )


def _funding(row: asyncpg.Record) -> FundingRecord:
    return FundingRecord(
        funding_time=_datetime(row["funding_time"]),
        funding_rate=_decimal(row["funding_rate"]),
        mark_price=_optional_decimal(row["mark_price"]),
        index_price=_optional_decimal(row["index_price"]),
        funding_interval_minutes=_optional_int(row["funding_interval_minutes"]),
        source=_str(row["source"]),
        received_time=_datetime(row["received_time"]),
    )


def _open_interest(row: asyncpg.Record) -> OpenInterestRecord:
    return OpenInterestRecord(
        resolution_seconds=_positive_int(row["resolution_seconds"]),
        sample_time=_datetime(row["sample_time"]),
        open_interest=_decimal(row["open_interest"]),
        open_interest_value=_optional_decimal(row["open_interest_value"]),
        source=_str(row["source"]),
        received_time=_datetime(row["received_time"]),
    )


def _statistics(row: asyncpg.Record) -> StatisticsRecord:
    duration = DurationCode(_str(row["duration_code"]))
    return StatisticsRecord(
        duration_code=duration,
        start_time=_datetime(row["start_time"]),
        end_time=_datetime(row["end_time"]),
        feature_schema_version=_positive_int(row["feature_schema_version"]),
        source_cutoff=_datetime(row["source_cutoff"]),
        computed_at=_datetime(row["computed_at"]),
        is_final=_bool(row["is_final"]),
        features=_json_object(row["features"]),
        coverage=_json_object(row["coverage"]),
    )


def _gap(row: asyncpg.Record) -> QueryGap:
    gap_id = row["id"]
    if not isinstance(gap_id, UUID):
        raise DataInvariantError() from None
    return QueryGap(
        gap_id=gap_id,
        feed_type=FeedType(_str(row["feed_type"])),
        start=_datetime(row["gap_start"]),
        end=_datetime(row["gap_end"]),
        first_sequence=_optional_int(row["first_sequence"]),
        last_sequence=_optional_int(row["last_sequence"]),
        status=GapStatus(_str(row["status"])),
        reason=_str(row["reason"]),
    )


def _json_object(value: object) -> dict[str, JsonValue]:
    if not isinstance(value, str):
        raise DataInvariantError() from None
    parsed = json.loads(value)
    if not isinstance(parsed, dict) or not all(isinstance(key, str) for key in parsed):
        raise DataInvariantError() from None
    _validate_json(parsed)
    return cast(dict[str, JsonValue], parsed)


def _validate_json(value: object) -> None:
    if value is None or type(value) in (bool, int, str):
        return
    if isinstance(value, list):
        for item in value:
            _validate_json(item)
        return
    if isinstance(value, dict) and all(isinstance(key, str) for key in value):
        for item in value.values():
            _validate_json(item)
        return
    raise DataInvariantError() from None


def _map_value[T](mapper: Callable[[], T]) -> T:
    try:
        return mapper()
    except DataInvariantError:
        raise
    except (KeyError, TypeError, ValueError, ArithmeticError, json.JSONDecodeError):
        raise DataInvariantError() from None


def _require_range(start: datetime, end: datetime, cutoff: datetime) -> None:
    _require_utc(start)
    _require_utc(end)
    _require_utc(cutoff)
    if start >= end:
        raise DataInvariantError() from None


def _require_utc(value: datetime) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise DataInvariantError() from None


def _require_fetch_limit(value: int) -> None:
    _require_positive_int(value)
    if value > 5001:
        raise DataInvariantError() from None


def _require_positive_int(value: int) -> None:
    if type(value) is not int or value <= 0:
        raise DataInvariantError() from None


def _require_int(value: int) -> None:
    if type(value) is not int:
        raise DataInvariantError() from None


def _positive_int(value: object) -> int:
    result = _int(value)
    if result <= 0:
        raise DataInvariantError() from None
    return result


def _int(value: object) -> int:
    if type(value) is not int:
        raise DataInvariantError() from None
    return value


def _optional_int(value: object) -> int | None:
    return None if value is None else _int(value)


def _decimal(value: object) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise DataInvariantError() from None
    return value


def _optional_decimal(value: object) -> Decimal | None:
    return None if value is None else _decimal(value)


def _str(value: object) -> str:
    if not isinstance(value, str):
        raise DataInvariantError() from None
    return value


def _optional_str(value: object) -> str | None:
    return None if value is None else _str(value)


def _bool(value: object) -> bool:
    if type(value) is not bool:
        raise DataInvariantError() from None
    return value


def _datetime(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise DataInvariantError() from None
    _require_utc(value)
    return value.astimezone(UTC)


def _optional_datetime(value: object) -> datetime | None:
    return None if value is None else _datetime(value)
