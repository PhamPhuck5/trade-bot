"""Streaming parser for Binance one-minute kline archives."""

from __future__ import annotations

import csv
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from itertools import chain
from typing import Literal

from historian.domain.market import Candle, MarketType
from historian.exchanges.binance.archive.catalog import ArchiveObject
from historian.exchanges.binance.archive.download import VerifiedArchive
from historian.exchanges.binance.archive.parser import _archive_csv_reader
from historian.exchanges.binance.models import BinanceKlinePayload
from historian.exchanges.binance.normalize import normalize_candle
from historian.exchanges.errors import SourceContractError


def iter_archive_candles(
    verified: VerifiedArchive,
    archive: ArchiveObject,
    *,
    received_time: datetime,
) -> Iterator[Candle]:
    try:
        with _archive_csv_reader(verified, archive) as reader:
            first = next(reader, None)
            if first is None:
                return
            first_name = first[0].strip().lower().replace(" ", "_") if first else ""
            rows = reader if first_name == "open_time" else chain((first,), reader)
            previous: datetime | None = None
            for row in rows:
                candle = _row(row, archive, received_time)
                if previous is not None and candle.open_time <= previous:
                    raise SourceContractError("archive_rows_not_strictly_ordered")
                previous = candle.open_time
                yield candle
    except (csv.Error, UnicodeError, ValueError, IndexError, KeyError):
        raise SourceContractError("archive_row_invalid") from None


def _row(row: list[str], archive: ArchiveObject, received_time: datetime) -> Candle:
    if len(row) != 12:
        raise SourceContractError("archive_row_invalid")
    try:
        values = [item.strip() for item in row]
        unit: Literal["milliseconds", "microseconds"] = (
            "microseconds"
            if archive.market_type is MarketType.SPOT
            and archive.period_start >= datetime(2025, 1, 1, tzinfo=UTC)
            else "milliseconds"
        )
        close_tick = (
            timedelta(microseconds=1) if unit == "microseconds" else timedelta(milliseconds=1)
        )
        payload = BinanceKlinePayload(
            open_time=int(values[0]),
            open=values[1],
            high=values[2],
            low=values[3],
            close=values[4],
            base_volume=values[5],
            close_time=int(values[6]),
            quote_volume=values[7],
            trade_count=int(values[8]),
            taker_buy_base_volume=values[9],
            taker_buy_quote_volume=values[10],
            is_closed=True,
        )
        candle = normalize_candle(
            payload,
            archive.instrument_id,
            60,
            "exchange_archive",
            received_time,
            timestamp_unit=unit,
        )
    except SourceContractError:
        raise
    except Exception:
        raise SourceContractError("archive_row_invalid") from None
    if (
        candle.open_time.second != 0
        or candle.open_time.microsecond != 0
        or candle.close_time - candle.open_time != timedelta(seconds=60) - close_tick
        or not candle.is_closed
    ):
        raise SourceContractError("archive_row_invalid")
    if not (archive.period_start <= candle.open_time and candle.close_time < archive.period_end):
        raise SourceContractError("archive_row_out_of_period")
    return candle
