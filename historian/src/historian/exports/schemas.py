"""Exact Arrow schemas and row encoders for training exports."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

import pyarrow as pa  # type: ignore[import-untyped]

from historian.domain.errors import DataInvariantError
from historian.domain.exports import (
    CandleExportSelection,
    ExportSelection,
    FundingExportSelection,
    OpenInterestExportSelection,
    ResolvedExportSelection,
    StatisticsExportSelection,
    canonical_json_dumps,
)
from historian.domain.query import CandleRecord, FundingRecord, OpenInterestRecord, StatisticsRecord

_TEXT = pa.string()
_TIME = pa.timestamp("us", tz="UTC")
_DECIMAL = pa.decimal128(38, 18)
_RATE = pa.decimal128(30, 18)


@dataclass(frozen=True, slots=True)
class ExportSchema:
    name: str
    version: int
    arrow: pa.Schema
    membership_field: str
    sort_fields: tuple[str, ...]


class ExportSchemaRegistry:
    def __init__(self) -> None:
        self._candles = _schema(
            "candles.v1",
            "open_time",
            [
                _field("exchange", _TEXT),
                _field("market_type", _TEXT),
                _field("symbol", _TEXT),
                _field("interval_seconds", pa.int32()),
                _field("open_time", _TIME),
                _field("close_time", _TIME),
                _field("open", _DECIMAL),
                _field("high", _DECIMAL),
                _field("low", _DECIMAL),
                _field("close", _DECIMAL),
                _field("base_volume", _DECIMAL),
                _field("quote_volume", _DECIMAL, True),
                _field("trade_count", pa.int64(), True),
                _field("taker_buy_base_volume", _DECIMAL, True),
                _field("taker_buy_quote_volume", _DECIMAL, True),
                _field("is_closed", pa.bool_()),
                _field("source", _TEXT),
                _field("received_time", _TIME),
            ],
        )
        self._funding = _schema(
            "funding.v1",
            "funding_time",
            [
                _field("exchange", _TEXT),
                _field("market_type", _TEXT),
                _field("symbol", _TEXT),
                _field("funding_time", _TIME),
                _field("funding_rate", _RATE),
                _field("mark_price", _DECIMAL, True),
                _field("index_price", _DECIMAL, True),
                _field("funding_interval_minutes", pa.int32(), True),
                _field("source", _TEXT),
                _field("received_time", _TIME),
            ],
        )
        self._open_interest = _schema(
            "open_interest.v1",
            "sample_time",
            [
                _field("exchange", _TEXT),
                _field("market_type", _TEXT),
                _field("symbol", _TEXT),
                _field("resolution_seconds", pa.int32()),
                _field("sample_time", _TIME),
                _field("open_interest", _DECIMAL),
                _field("open_interest_value", _DECIMAL, True),
                _field("source", _TEXT),
                _field("received_time", _TIME),
            ],
        )
        self._statistics = _schema(
            "market_statistics.v1",
            "start_time",
            [
                _field("exchange", _TEXT),
                _field("market_type", _TEXT),
                _field("symbol", _TEXT),
                _field("duration_code", _TEXT),
                _field("start_time", _TIME),
                _field("end_time", _TIME),
                _field("feature_schema_version", pa.int32()),
                _field("source_cutoff", _TIME),
                _field("computed_at", _TIME),
                _field("is_final", pa.bool_()),
                _field("features_json", _TEXT),
                _field("coverage_json", _TEXT),
            ],
        )

    def for_selection(self, selection: ExportSelection) -> ExportSchema:
        if isinstance(selection, CandleExportSelection):
            return self._candles
        if isinstance(selection, FundingExportSelection):
            return self._funding
        if isinstance(selection, OpenInterestExportSelection):
            return self._open_interest
        if isinstance(selection, StatisticsExportSelection):
            return self._statistics
        raise DataInvariantError({"reason": "export_selection_invalid"})

    def encode_row(self, selection: ResolvedExportSelection, row: object) -> dict[str, object]:
        identity = _identity(selection)
        item = selection.selection
        if isinstance(item, CandleExportSelection) and isinstance(row, CandleRecord):
            if not row.is_closed or row.interval_seconds != item.interval_seconds:
                raise DataInvariantError({"reason": "export_record_type_mismatch"})
            return identity | {
                "interval_seconds": row.interval_seconds,
                "open_time": _utc(row.open_time),
                "close_time": _utc(row.close_time),
                "open": _decimal(row.open),
                "high": _decimal(row.high),
                "low": _decimal(row.low),
                "close": _decimal(row.close),
                "base_volume": _decimal(row.base_volume),
                "quote_volume": _optional_decimal(row.quote_volume),
                "trade_count": row.trade_count,
                "taker_buy_base_volume": _optional_decimal(row.taker_buy_base_volume),
                "taker_buy_quote_volume": _optional_decimal(row.taker_buy_quote_volume),
                "is_closed": True,
                "source": row.source,
                "received_time": _utc(row.received_time),
            }
        if isinstance(item, FundingExportSelection) and isinstance(row, FundingRecord):
            return identity | {
                "funding_time": _utc(row.funding_time),
                "funding_rate": _decimal(row.funding_rate),
                "mark_price": _optional_decimal(row.mark_price),
                "index_price": _optional_decimal(row.index_price),
                "funding_interval_minutes": row.funding_interval_minutes,
                "source": row.source,
                "received_time": _utc(row.received_time),
            }
        if isinstance(item, OpenInterestExportSelection) and isinstance(row, OpenInterestRecord):
            if row.resolution_seconds != item.resolution_seconds:
                raise DataInvariantError({"reason": "export_record_type_mismatch"})
            return identity | {
                "resolution_seconds": row.resolution_seconds,
                "sample_time": _utc(row.sample_time),
                "open_interest": _decimal(row.open_interest),
                "open_interest_value": _optional_decimal(row.open_interest_value),
                "source": row.source,
                "received_time": _utc(row.received_time),
            }
        if isinstance(item, StatisticsExportSelection) and isinstance(row, StatisticsRecord):
            if (
                not row.is_final
                or row.duration_code is not item.duration_code
                or row.feature_schema_version != item.feature_schema_version
            ):
                raise DataInvariantError({"reason": "export_record_type_mismatch"})
            return identity | {
                "duration_code": row.duration_code.value,
                "start_time": _utc(row.start_time),
                "end_time": _utc(row.end_time),
                "feature_schema_version": row.feature_schema_version,
                "source_cutoff": _utc(row.source_cutoff),
                "computed_at": _utc(row.computed_at),
                "is_final": True,
                "features_json": canonical_json_dumps(row.features),
                "coverage_json": canonical_json_dumps(row.coverage),
            }
        raise DataInvariantError({"reason": "export_record_type_mismatch"})


def membership_time(selection: ExportSelection, row: object) -> datetime:
    if isinstance(selection, CandleExportSelection) and isinstance(row, CandleRecord):
        return _utc(row.open_time)
    if isinstance(selection, FundingExportSelection) and isinstance(row, FundingRecord):
        return _utc(row.funding_time)
    if isinstance(selection, OpenInterestExportSelection) and isinstance(row, OpenInterestRecord):
        return _utc(row.sample_time)
    if isinstance(selection, StatisticsExportSelection) and isinstance(row, StatisticsRecord):
        return _utc(row.start_time)
    raise DataInvariantError({"reason": "export_record_type_mismatch"})


def _schema(name: str, membership: str, fields: list[pa.Field]) -> ExportSchema:
    metadata = {
        b"historian.schema": name.encode(),
        b"historian.schema_version": b"1",
        b"historian.membership_field": membership.encode(),
        b"historian.timezone": b"UTC",
        b"historian.decimal_encoding": b"arrow_decimal",
    }
    return ExportSchema(name, 1, pa.schema(fields, metadata=metadata), membership, (membership,))


def _field(name: str, data_type: pa.DataType, nullable: bool = False) -> pa.Field:
    return pa.field(name, data_type, nullable=nullable)


def _identity(selection: ResolvedExportSelection) -> dict[str, object]:
    key = selection.selection.instrument
    record = selection.instrument_metadata
    if (record.exchange, record.market_type, record.symbol) != (
        key.exchange,
        key.market_type,
        key.symbol,
    ):
        raise DataInvariantError({"reason": "export_instrument_mismatch"})
    return {"exchange": key.exchange, "market_type": key.market_type.value, "symbol": key.symbol}


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise DataInvariantError()
    offset = value.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise DataInvariantError()
    return value.astimezone(UTC)


def _decimal(value: Decimal) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise DataInvariantError()
    return value


def _optional_decimal(value: Decimal | None) -> Decimal | None:
    return None if value is None else _decimal(value)
