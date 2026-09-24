from __future__ import annotations

import csv
import io
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation, localcontext
from itertools import chain
from pathlib import Path
from stat import S_IFLNK, S_IFMT
from typing import Annotated
from zipfile import BadZipFile, ZipFile, ZipInfo

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from predict_engine.data.contracts import (
    AggTradeRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.base import ensure_strict_order


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp_must_be_timezone_aware")
    return value.astimezone(UTC)


UtcDateTime = Annotated[datetime, AfterValidator(_utc)]


class ArchiveSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    path: Path
    exchange: str = Field(pattern="^binance$")
    market_type: MarketType
    symbol: str = Field(min_length=1)
    period_start: UtcDateTime
    period_end: UtcDateTime
    batch_size: int = Field(default=50_000, gt=0, le=250_000)
    coverage: CoverageState = CoverageState.PROVISIONAL
    gaps: tuple[DataGap, ...] = ()


class ArchiveFileSource:
    def iter_batches(self, source_input: ArchiveSpec) -> Iterator[MarketDataBatch]:
        if source_input.period_start >= source_input.period_end:
            raise SourceContractError("archive_period_invalid")
        records: list[AggTradeRecord] = []
        previous: AggTradeRecord | None = None
        for record in self._iter_records(source_input):
            if previous is not None:
                ensure_strict_order((previous, record))
            previous = record
            records.append(record)
            if len(records) == source_input.batch_size:
                yield self._batch(source_input, records)
                records = []
        if records:
            yield self._batch(source_input, records)
        elif previous is None:
            yield self._batch(source_input, records)

    def _batch(self, spec: ArchiveSpec, records: list[AggTradeRecord]) -> MarketDataBatch:
        return MarketDataBatch(
            input_source=InputSource.ARCHIVE_FILE,
            data_type=DataKind.AGG_TRADE,
            instrument=InstrumentKey(
                exchange=spec.exchange,
                market_type=spec.market_type,
                symbol=spec.symbol,
            ),
            records=tuple(records),
            coverage=spec.coverage,
            gaps=spec.gaps,
            source_cutoff=records[-1].event_time if records else None,
            next_cursor=None,
        )

    def _iter_records(self, spec: ArchiveSpec) -> Iterator[AggTradeRecord]:
        expected_zip = spec.path.name
        if not expected_zip.lower().endswith(".zip"):
            raise SourceContractError("archive_extension_invalid")
        expected_csv = expected_zip[:-4] + ".csv"
        try:
            with ZipFile(spec.path) as container:
                archive_members = container.infolist()
                if any(
                    _is_symlink(item) or not _safe_path(item.filename)
                    for item in archive_members
                ):
                    raise SourceContractError("archive_members_invalid")
                members = [item for item in archive_members if not item.is_dir()]
                csv_members = [item for item in members if item.filename.lower().endswith(".csv")]
                if len(csv_members) != 1 or csv_members[0].filename != expected_csv:
                    raise SourceContractError("archive_members_invalid")
                member = csv_members[0]
                if member.flag_bits & 0x1:
                    raise SourceContractError("archive_encrypted")
                with container.open(member, "r") as binary:
                    with io.TextIOWrapper(binary, encoding="utf-8", newline="") as text:
                        reader = csv.reader(text)
                        first = next(reader, None)
                        if first is None:
                            return
                        header = {value.strip().lower() for value in first}
                        rows = reader if "price" in header else chain((first,), reader)
                        for row in rows:
                            yield _parse_row(row, spec)
        except SourceContractError:
            raise
        except FileNotFoundError:
            raise SourceContractError("archive_not_found") from None
        except BadZipFile:
            raise SourceContractError("archive_zip_invalid") from None
        except (
            csv.Error,
            UnicodeError,
            InvalidOperation,
            ValueError,
            IndexError,
            OverflowError,
            OSError,
        ):
            raise SourceContractError("archive_row_invalid") from None


def _safe_path(name: str) -> bool:
    if not name or name.startswith("/") or "\\" in name:
        return False
    if len(name) >= 2 and name[0].isalpha() and name[1] == ":":
        return False
    return ".." not in name.removesuffix("/").split("/")


def _is_symlink(member: ZipInfo) -> bool:
    return S_IFMT(member.external_attr >> 16) == S_IFLNK


def _exact_product(left: Decimal, right: Decimal) -> Decimal:
    with localcontext() as context:
        context.prec = len(left.as_tuple().digits) + len(right.as_tuple().digits)
        return left * right


def _parse_row(row: list[str], spec: ArchiveSpec) -> AggTradeRecord:
    if len(row) < 7:
        raise SourceContractError("archive_row_invalid")
    values = [value.strip() for value in row]
    event_time = _archive_time(int(values[5]), spec)
    if not spec.period_start <= event_time < spec.period_end:
        raise SourceContractError("archive_row_out_of_period")
    price = Decimal(values[1])
    quantity = Decimal(values[2])
    return AggTradeRecord(
        event_time=event_time,
        native_aggregate_id=int(values[0]),
        first_native_trade_id=int(values[3]) if values[3] else None,
        last_native_trade_id=int(values[4]) if values[4] else None,
        price=price,
        quantity=quantity,
        quote_quantity=_exact_product(price, quantity),
        buyer_is_maker=_bool(values[6]),
        native_source="binance_agg_trade_archive",
        received_time=None,
    )


def _archive_time(value: int, spec: ArchiveSpec) -> datetime:
    uses_microseconds = (
        spec.market_type is MarketType.SPOT
        and spec.period_start >= datetime(2025, 1, 1, tzinfo=UTC)
    )
    divisor = 1_000_000 if uses_microseconds else 1_000
    seconds, remainder = divmod(value, divisor)
    microseconds = remainder if divisor == 1_000_000 else remainder * 1_000
    return datetime.fromtimestamp(seconds, tz=UTC) + timedelta(microseconds=microseconds)


def _bool(value: str) -> bool:
    if value.lower() == "true":
        return True
    if value.lower() == "false":
        return False
    raise ValueError("invalid_bool")
