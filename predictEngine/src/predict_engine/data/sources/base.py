from collections.abc import Iterable, Iterator
from datetime import datetime
from typing import Protocol, TypeVar

from predict_engine.data.contracts import (
    AggTradeRecord,
    CandleRecord,
    FundingRecord,
    MarketDataBatch,
    MarketRecord,
    MarketStatisticsRecord,
    OpenInterestRecord,
)
from predict_engine.data.errors import SourceContractError

TInput = TypeVar("TInput", contravariant=True)


class MarketDataSource(Protocol[TInput]):
    def iter_batches(self, source_input: TInput) -> Iterator[MarketDataBatch]: ...


def series_key(record: MarketRecord) -> tuple[datetime, str]:
    if isinstance(record, AggTradeRecord):
        return record.event_time, f"{record.native_aggregate_id:020d}"
    if isinstance(record, CandleRecord):
        return record.open_time, ""
    if isinstance(record, FundingRecord):
        return record.funding_time, ""
    if isinstance(record, OpenInterestRecord):
        return record.sample_time, f"{record.resolution_seconds:010d}"
    if isinstance(record, MarketStatisticsRecord):
        return record.start_time, f"{record.duration_code}:{record.feature_schema_version:010d}"
    raise TypeError("unsupported_market_record")


def ensure_strict_order(records: Iterable[MarketRecord]) -> None:
    previous: tuple[datetime, str] | None = None
    for record in records:
        current = series_key(record)
        if previous is not None and current <= previous:
            raise SourceContractError("records_not_strictly_ordered")
        previous = current
