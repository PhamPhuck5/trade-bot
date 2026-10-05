from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime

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
from predict_engine.data.sources.base import series_key


@dataclass(frozen=True, slots=True)
class StoredRecord:
    instrument: InstrumentKey
    input_source: InputSource
    batch_coverage: CoverageState
    batch_source_cutoff: UtcDateTime | None
    batch_gaps: tuple[DataGap, ...]
    record: MarketRecord


@dataclass(frozen=True, slots=True)
class StoredGap:
    gap: DataGap
    available_at: datetime
    input_source: InputSource


def gap_available_at(
    gap: DataGap,
    batch_source_cutoff: UtcDateTime | None,
    input_source: InputSource | None = None,
) -> datetime:
    if gap.reason.startswith("simulated:"):
        return gap.start
    if input_source is InputSource.HISTORIAN_EXPORT:
        return gap.known_at or gap.end
    return max(gap.end, batch_source_cutoff or gap.end)


def record_time(record: MarketRecord) -> datetime:
    if isinstance(record, AggTradeRecord):
        return record.event_time
    if isinstance(record, CandleRecord):
        return record.open_time
    if isinstance(record, FundingRecord):
        return record.funding_time
    if isinstance(record, OpenInterestRecord):
        return record.sample_time
    if isinstance(record, MarketStatisticsRecord):
        return record.start_time
    raise TypeError("unsupported_market_record")


def available_at(stored: StoredRecord) -> datetime:
    record = stored.record
    if isinstance(record, AggTradeRecord):
        return record.received_time or record.event_time
    if isinstance(record, CandleRecord):
        return max(record.close_time, record.received_time)
    if isinstance(record, FundingRecord | OpenInterestRecord):
        return record.received_time
    if isinstance(record, MarketStatisticsRecord):
        return max(record.end_time, record.source_cutoff)
    raise TypeError("unsupported_market_record")


def _key(instrument: InstrumentKey, kind: DataKind) -> tuple[str, str, str, DataKind]:
    return instrument.exchange, instrument.market_type, instrument.symbol, kind


class PointInTimeView:
    def __init__(self) -> None:
        self._records: dict[tuple[str, str, str, DataKind], list[StoredRecord]] = defaultdict(list)
        self._identities: set[tuple[object, ...]] = set()
        self._gaps: dict[tuple[str, str, str, DataKind], list[StoredGap]] = defaultdict(list)

    def ingest(self, batch: MarketDataBatch) -> None:
        key = _key(batch.instrument, batch.data_type)
        for record in batch.records:
            if isinstance(record, CandleRecord) and not record.is_closed:
                continue
            identity = (*key, *series_key(record))
            if identity in self._identities:
                raise SourceContractError("duplicate_feature_input")
            self._identities.add(identity)
            self._records[key].append(
                StoredRecord(
                    batch.instrument,
                    batch.input_source,
                    batch.coverage,
                    batch.source_cutoff,
                    batch.gaps,
                    record,
                )
            )
        self._records[key].sort(key=lambda item: series_key(item.record))
        self._gaps[key].extend(
            StoredGap(
                gap=gap,
                available_at=gap_available_at(
                    gap,
                    batch.source_cutoff,
                    batch.input_source,
                ),
                input_source=batch.input_source,
            )
            for gap in batch.gaps
        )
        self._gaps[key].sort(key=lambda item: (item.gap.start, item.gap.end, item.gap.reason))

    def records_as_of(
        self,
        instrument: InstrumentKey,
        kind: DataKind,
        as_of: UtcDateTime,
        *,
        start: UtcDateTime | None = None,
    ) -> tuple[StoredRecord, ...]:
        records = self._records.get(_key(instrument, kind), [])
        lower = (
            0
            if start is None
            else bisect_left(records, start, key=lambda item: record_time(item.record))
        )
        upper = bisect_right(records, as_of, key=lambda item: record_time(item.record))
        return tuple(item for item in records[lower:upper] if available_at(item) <= as_of)

    def gaps_overlapping(
        self,
        instrument: InstrumentKey,
        start: UtcDateTime,
        end: UtcDateTime,
        kinds: frozenset[DataKind] | None = None,
        *,
        as_of: UtcDateTime | None = None,
        input_sources: frozenset[InputSource] | None = None,
        native_kinds: frozenset[DataKind] | None = None,
    ) -> tuple[DataGap, ...]:
        selected_kinds = frozenset(DataKind) if kinds is None else kinds
        knowledge_time = end if as_of is None else as_of
        return tuple(
            stored.gap
            for kind in selected_kinds
            for stored in self._gaps.get(_key(instrument, kind), ())
            if stored.available_at <= knowledge_time
            and (input_sources is None or stored.input_source in input_sources)
            and (
                native_kinds is None
                or stored.gap.feed_type is None
                or stored.gap.feed_type in native_kinds
            )
            and stored.gap.start < end
            and stored.gap.end > start
        )
