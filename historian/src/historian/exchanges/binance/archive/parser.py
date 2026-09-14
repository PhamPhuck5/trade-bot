"""Streaming and safe parsing of Binance aggregate-trade archives."""

from __future__ import annotations

import csv
import io
import posixpath
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from zipfile import ZipFile

from historian.domain.market import AggTrade, MarketType
from historian.exchanges.binance.archive.catalog import ArchiveObject
from historian.exchanges.binance.models import BinanceAggTradePayload
from historian.exchanges.binance.normalize import normalize_agg_trade
from historian.exchanges.errors import SourceContractError


def iter_archive_agg_trades(
    archive_path: str | Path,
    archive: ArchiveObject,
    *,
    received_time: datetime,
) -> Iterator[AggTrade]:
    expected_zip = Path(archive.source_url).name
    expected_csv = expected_zip[:-4] + ".csv" if expected_zip.lower().endswith(".zip") else ""
    with ZipFile(archive_path) as container:
        members = [item for item in container.infolist() if not item.is_dir()]
        if any(item.external_attr & 0xF000 == 0xA000 for item in members):
            raise SourceContractError("archive_members_invalid")
        safe = [item for item in members if _safe_csv(item.filename)]
        if len(safe) != 1 or safe[0].filename != expected_csv:
            raise SourceContractError("archive_members_invalid")
        item = safe[0]
        if item.flag_bits & 0x1:
            raise SourceContractError("archive_encrypted")
        try:
            stream = container.open(item, "r")
            text = io.TextIOWrapper(stream, encoding="utf-8", newline="")
            reader = csv.reader(text)
            first = next(reader, None)
            if first is None:
                return
            header = {value.strip().lower() for value in first}
            has_header = "price" in header and ("quantity" in header or "qty" in header)
            if not has_header:
                yield _row(first, archive, received_time)
            for row in reader:
                yield _row(row, archive, received_time)
        except (csv.Error, UnicodeError, ValueError, IndexError, KeyError):
            raise SourceContractError("archive_row_invalid") from None
        finally:
            if "text" in locals():
                text.close()


def _safe_csv(name: str) -> bool:
    return (
        bool(name)
        and not name.startswith("/")
        and posixpath.normpath(name) == name
        and name.lower().endswith(".csv")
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
    except Exception as exc:
        if isinstance(exc, SourceContractError):
            raise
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
