from collections.abc import Callable, Iterator, Mapping
from typing import Any

from pydantic import TypeAdapter

from predict_engine.data.contracts import (
    AggTradeRecord,
    CandleRecord,
    CoverageState,
    DataGap,
    DataKind,
    FundingRecord,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketRecord,
    MarketStatisticsRecord,
    OpenInterestRecord,
    UtcDateTime,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.base import ensure_strict_order

_INSTRUMENT = TypeAdapter(InstrumentKey)
_GAPS = TypeAdapter(tuple[DataGap, ...])
_UTC = TypeAdapter(UtcDateTime)
_DATA_KIND = TypeAdapter(DataKind)
_COVERAGE = TypeAdapter(CoverageState)


def _agg_trade(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_source"] = values.pop("source")
    return AggTradeRecord.model_validate(values)


def _candle(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_source"] = values.pop("source")
    return CandleRecord.model_validate(values)


def _funding(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_source"] = values.pop("source")
    return FundingRecord.model_validate(values)


def _open_interest(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_source"] = values.pop("source")
    return OpenInterestRecord.model_validate(values)


def _market_statistics(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_coverage"] = values.pop("coverage")
    return MarketStatisticsRecord.model_validate(values)


_MAPPERS: dict[DataKind, Callable[[Mapping[str, Any]], MarketRecord]] = {
    DataKind.AGG_TRADE: _agg_trade,
    DataKind.CANDLE: _candle,
    DataKind.FUNDING: _funding,
    DataKind.OPEN_INTEREST: _open_interest,
    DataKind.MARKET_STATISTICS: _market_statistics,
}


class HistorianServiceSource:
    def iter_batches(self, source_input: Mapping[str, object]) -> Iterator[MarketDataBatch]:
        try:
            data_type = _DATA_KIND.validate_python(source_input["data_type"])
            instrument = _INSTRUMENT.validate_python(source_input["instrument"])
            raw_rows = source_input["rows"]
            if not isinstance(raw_rows, list):
                raise TypeError("rows_must_be_list")
            records = tuple(
                _MAPPERS[data_type](row) for row in raw_rows if isinstance(row, Mapping)
            )
            if len(records) != len(raw_rows):
                raise TypeError("row_must_be_mapping")
            ensure_strict_order(records)
            coverage = _COVERAGE.validate_python(source_input["coverage"])
            gaps = _GAPS.validate_python(source_input.get("gaps", ()))
            raw_cutoff = source_input.get("source_cutoff")
            cutoff = None if raw_cutoff is None else _UTC.validate_python(raw_cutoff)
            raw_cursor = source_input.get("next_cursor")
            if raw_cursor is not None and not isinstance(raw_cursor, str):
                raise TypeError("cursor_must_be_string")
        except SourceContractError:
            raise
        except (KeyError, TypeError, ValueError):
            raise SourceContractError("historian_payload_invalid") from None

        yield MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=data_type,
            instrument=instrument,
            records=records,
            coverage=coverage,
            gaps=gaps,
            source_cutoff=cutoff,
            next_cursor=raw_cursor,
        )
