"""Streaming and safe parsing of Binance aggregate-trade archives."""

from __future__ import annotations

import csv
import io
import posixpath
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from itertools import chain
from pathlib import Path
from typing import Literal
from zipfile import ZipFile

from historian.domain.market import AggTrade, MarketType
from historian.exchanges.binance.archive.catalog import ArchiveObject
from historian.exchanges.binance.archive.download import VerifiedArchive
from historian.exchanges.binance.models import BinanceAggTradePayload
from historian.exchanges.binance.normalize import normalize_agg_trade
from historian.exchanges.errors import SourceContractError


def iter_archive_agg_trades(
    verified: VerifiedArchive,
    archive: ArchiveObject,
    *,
    received_time: datetime,
) -> Iterator[AggTrade]:
    try:
        with _archive_csv_reader(verified, archive) as reader:
            first = next(reader, None)
            if first is None:
                return
            header = {value.strip().lower() for value in first}
            has_header = "price" in header and ("quantity" in header or "qty" in header)
            rows = reader if has_header else chain((first,), reader)
            previous: AggTrade | None = None
            for row in rows:
                trade = _row(row, archive, received_time)
                key = (trade.event_time, trade.native_aggregate_id)
                if previous is not None:
                    previous_key = (previous.event_time, previous.native_aggregate_id)
                    if key == previous_key and trade == previous:
                        continue
                    if key <= previous_key:
                        raise SourceContractError("archive_rows_not_strictly_ordered")
                previous = trade
                yield trade
    except (csv.Error, UnicodeError, ValueError, IndexError, KeyError):
        raise SourceContractError("archive_row_invalid") from None


@contextmanager
def _archive_csv_reader(
    verified: VerifiedArchive,
    archive: ArchiveObject,
) -> Iterator[Iterator[list[str]]]:
    expected_zip = Path(archive.source_url).name
    expected_csv = expected_zip[:-4] + ".csv" if expected_zip.lower().endswith(".zip") else ""
    with ZipFile(verified.path) as container:
        members = [item for item in container.infolist() if not item.is_dir()]
        if len(members) != 1:
            raise SourceContractError("archive_members_invalid")
        item = members[0]
        unix_mode = item.external_attr >> 16
        if stat.S_ISLNK(unix_mode):
            raise SourceContractError("archive_members_invalid")
        if not _safe_path(item.filename) or item.filename != expected_csv:
            raise SourceContractError("archive_members_invalid")
        if item.flag_bits & 0x1:
            raise SourceContractError("archive_encrypted")
        with container.open(item, "r") as stream:
            with io.TextIOWrapper(stream, encoding="utf-8", newline="") as text:
                yield csv.reader(text)


def _safe_path(name: str) -> bool:
    return (
        bool(name)
        and not name.startswith("/")
        and posixpath.normpath(name) == name
        and "\\" not in name
    )


def _row(row: list[str], archive: ArchiveObject, received_time: datetime) -> AggTrade:
    if len(row) < 7:
        raise SourceContractError("archive_row_invalid")
    try:
        values = [item.strip() for item in row]
        payload = BinanceAggTradePayload(
            aggregate_id=int(values[0]),
            price=values[1],
            quantity=values[2],
            first_trade_id=int(values[3]) if values[3] else None,
            last_trade_id=int(values[4]) if values[4] else None,
            event_time=int(values[5]),
            buyer_is_maker=_bool(values[6]),
        )
        unit: Literal["milliseconds", "microseconds"] = (
            "microseconds"
            if archive.market_type is MarketType.SPOT
            and archive.period_start >= datetime(2025, 1, 1, tzinfo=UTC)
            else "milliseconds"
        )
        trade = normalize_agg_trade(
            payload, archive.instrument_id, "rest_repair", received_time, timestamp_unit=unit
        )
    except SourceContractError:
        raise
    except Exception:
        raise SourceContractError("archive_row_invalid") from None
    if not archive.period_start <= trade.event_time < archive.period_end:
        raise SourceContractError("archive_row_out_of_period")
    return trade


def _bool(value: str) -> bool:
    if value.lower() == "true":
        return True
    if value.lower() == "false":
        return False
    raise ValueError("invalid bool")
