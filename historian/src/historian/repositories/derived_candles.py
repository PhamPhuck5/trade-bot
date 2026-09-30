"""Aggregate authoritative one-minute candles into read-only derived intervals."""

from __future__ import annotations

from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from datetime import datetime
from typing import Protocol, cast

import asyncpg

from historian.domain.errors import DatabaseUnavailable, DataInvariantError


class ConnectionPool(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]: ...


class DerivedCandleRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    async def read(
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
    ) -> Sequence[asyncpg.Record]:
        arguments: list[object] = [
            instrument_id,
            start,
            end,
            cutoff,
            interval_seconds,
            include_open,
        ]
        after_sql = ""
        if after is not None:
            arguments.append(after)
            after_sql = f"AND bucket_start > ${len(arguments)}"
        arguments.append(fetch_limit)
        try:
            async with self._pool.acquire() as connection:
                rows = await connection.fetch(
                    f"""
                    WITH child AS MATERIALIZED (
                        SELECT open_time,open,high,low,close,base_volume,quote_volume,
                               trade_count,taker_buy_base_volume,taker_buy_quote_volume,
                               is_closed,received_time,
                               date_bin(
                                   make_interval(secs => $5),
                                   open_time,
                                   TIMESTAMPTZ '1970-01-01 00:00:00+00'
                               ) AS bucket_start
                        FROM market_candles
                        WHERE instrument_id=$1 AND interval_seconds=60
                          AND open_time >= $2 AND open_time < $3 AND open_time < $4
                    ), aggregated AS (
                        SELECT $5::integer AS interval_seconds,bucket_start,
                               bucket_start + make_interval(secs => $5) AS close_time,
                               (array_agg(open ORDER BY open_time))[1] AS open,
                               max(high) AS high,min(low) AS low,
                               (array_agg(close ORDER BY open_time DESC))[1] AS close,
                               sum(base_volume) AS base_volume,
                               CASE WHEN count(quote_volume)=count(*)
                                    THEN sum(quote_volume) END AS quote_volume,
                               CASE WHEN count(trade_count)=count(*)
                                    THEN sum(trade_count)::bigint END AS trade_count,
                               CASE WHEN count(taker_buy_base_volume)=count(*)
                                    THEN sum(taker_buy_base_volume)
                                    END AS taker_buy_base_volume,
                               CASE WHEN count(taker_buy_quote_volume)=count(*)
                                    THEN sum(taker_buy_quote_volume)
                                    END AS taker_buy_quote_volume,
                               count(*)::integer AS child_count,
                               min(open_time) AS first_child_time,
                               max(open_time) AS last_child_time,
                               bool_and(is_closed) AS all_children_closed,
                               max(received_time) AS received_time
                        FROM child
                        GROUP BY bucket_start
                    ), classified AS (
                        SELECT *,
                               child_count=$5/60
                               AND first_child_time=bucket_start
                               AND last_child_time=(
                                   close_time - INTERVAL '1 minute'
                               )
                               AND all_children_closed
                               AND close_time <= LEAST($3,$4) AS derived_closed,
                               bucket_start=date_bin(
                                   make_interval(secs => $5),
                                   $4::timestamptz,
                                   TIMESTAMPTZ '1970-01-01 00:00:00+00'
                               )
                               AND first_child_time=bucket_start
                               AND child_count=ceil(
                                   extract(epoch FROM (LEAST($3,$4)-bucket_start))/60
                               )::integer
                               AND last_child_time=(
                                   bucket_start + (child_count-1) * INTERVAL '1 minute'
                               ) AS valid_open
                        FROM aggregated
                    )
                    SELECT interval_seconds,bucket_start AS open_time,close_time,open,high,low,
                           close,base_volume,quote_volume,trade_count,taker_buy_base_volume,
                           taker_buy_quote_volume,derived_closed AS is_closed,
                           'derived_1m'::text AS source,received_time
                    FROM classified
                    WHERE bucket_start >= $2
                      AND (derived_closed OR ($6 AND valid_open))
                      {after_sql}
                    ORDER BY bucket_start ASC
                    LIMIT ${len(arguments)}
                    """,
                    *arguments,
                )
            return cast(Sequence[asyncpg.Record], rows)
        except (TimeoutError, OSError, asyncpg.PostgresConnectionError, asyncpg.InterfaceError):
            raise DatabaseUnavailable() from None
        except asyncpg.PostgresError:
            raise DataInvariantError() from None
