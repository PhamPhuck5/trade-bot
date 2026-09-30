from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping
from datetime import datetime
from typing import Any

import pyarrow.parquet as pq  # type: ignore[import-untyped]
from pydantic import model_validator

from predict_engine.data.contracts import (
    CandleRecord,
    CoverageState,
    DataGap,
    DataKind,
    FrozenModel,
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
from predict_engine.data.historian_export.contracts import (
    HistorianSelection,
    SelectionSummaryDocument,
    VerifiedArtifact,
    VerifiedHistorianExport,
)
from predict_engine.data.sources.base import ensure_strict_order, series_key

_DATA_KINDS = {
    "candles": DataKind.CANDLE,
    "funding": DataKind.FUNDING,
    "open_interest": DataKind.OPEN_INTEREST,
    "market_statistics": DataKind.MARKET_STATISTICS,
}


class SourceWindow(FrozenModel):
    start: UtcDateTime
    end: UtcDateTime
    include_sparse_seed: bool = True

    @model_validator(mode="after")
    def start_precedes_end(self) -> SourceWindow:
        if self.start >= self.end:
            raise ValueError("source_window_start_must_precede_end")
        return self


def _strip_instrument(values: dict[str, Any]) -> None:
    values.pop("exchange")
    values.pop("market_type")
    values.pop("symbol")


def _candle(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    _strip_instrument(values)
    values["native_source"] = values.pop("source")
    return CandleRecord.model_validate(values)


def _funding(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    _strip_instrument(values)
    values["native_source"] = values.pop("source")
    return FundingRecord.model_validate(values)


def _open_interest(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    _strip_instrument(values)
    values["native_source"] = values.pop("source")
    return OpenInterestRecord.model_validate(values)


def _statistics(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    _strip_instrument(values)
    values["features"] = json.loads(values.pop("features_json"))
    values["native_coverage"] = json.loads(values.pop("coverage_json"))
    return MarketStatisticsRecord.model_validate(values)


_MAPPERS: dict[str, Callable[[Mapping[str, Any]], MarketRecord]] = {
    "candles": _candle,
    "funding": _funding,
    "open_interest": _open_interest,
    "market_statistics": _statistics,
}


def _membership_time(record: MarketRecord) -> datetime:
    return series_key(record)[0]


def _instrument(selection: HistorianSelection) -> InstrumentKey:
    return InstrumentKey.model_validate(selection.instrument.model_dump())


def _clipped_gaps(
    summary: SelectionSummaryDocument,
    window: SourceWindow,
) -> tuple[DataGap, ...]:
    clipped: list[DataGap] = []
    for gap in summary.gaps:
        start = max(gap.start, window.start)
        end = min(gap.end, window.end)
        if start < end:
            clipped.append(
                DataGap(start=start, end=end, reason=gap.reason, gap_id=gap.gap_id)
            )
    return tuple(clipped)


def _coverage(
    data_type: str,
    records: tuple[MarketRecord, ...],
    gaps: tuple[DataGap, ...],
) -> CoverageState:
    if not records:
        return CoverageState.MISSING
    if data_type in {"funding", "open_interest"}:
        return CoverageState.SPARSE
    return CoverageState.PARTIAL if gaps else CoverageState.COMPLETE


class HistorianExportSource:
    def iter_batches(
        self,
        export: VerifiedHistorianExport,
        window: SourceWindow,
        *,
        batch_rows: int = 50_000,
    ) -> Iterator[MarketDataBatch]:
        if batch_rows <= 0:
            raise SourceContractError("historian_export_batch_rows_invalid")

        artifacts = {artifact.artifact_id: artifact for artifact in export.artifacts}
        for summary in export.manifest.selections:
            yield from self._iter_selection(
                export,
                summary,
                tuple(artifacts[artifact_id] for artifact_id in summary.artifact_ids),
                window,
                batch_rows,
            )

    def _iter_selection(
        self,
        export: VerifiedHistorianExport,
        summary: SelectionSummaryDocument,
        artifacts: tuple[VerifiedArtifact, ...],
        window: SourceWindow,
        batch_rows: int,
    ) -> Iterator[MarketDataBatch]:
        selection = summary.selection
        sparse = selection.data_type in {"funding", "open_interest"}
        mapper = _MAPPERS[selection.data_type]
        gaps = _clipped_gaps(summary, window)
        buffered: list[MarketRecord] = []
        seed: MarketRecord | None = None
        previous: MarketRecord | None = None
        yielded = False

        for artifact in artifacts:
            try:
                parquet = pq.ParquetFile(artifact.path)
                batches = parquet.iter_batches(batch_size=batch_rows)
                for arrow_batch in batches:
                    for row in arrow_batch.to_pylist():
                        record = mapper(row)
                        if previous is not None:
                            ensure_strict_order((previous, record))
                        previous = record
                        timestamp = _membership_time(record)
                        if sparse and timestamp < window.start:
                            seed = record
                            continue
                        if not window.start <= timestamp < window.end:
                            continue
                        if sparse and window.include_sparse_seed and seed is not None:
                            buffered.append(seed)
                            seed = None
                            if len(buffered) == batch_rows:
                                yield self._batch(export, selection, tuple(buffered), gaps)
                                buffered.clear()
                                yielded = True
                        buffered.append(record)
                        if len(buffered) == batch_rows:
                            yield self._batch(export, selection, tuple(buffered), gaps)
                            buffered.clear()
                            yielded = True
            except SourceContractError:
                raise
            except (OSError, ValueError, TypeError, KeyError):
                raise SourceContractError("historian_artifact_row_invalid") from None

        if (
            sparse
            and window.include_sparse_seed
            and seed is not None
            and not yielded
            and not buffered
        ):
            buffered.append(seed)
        if buffered:
            yield self._batch(export, selection, tuple(buffered), gaps)
        elif not yielded:
            yield self._batch(export, selection, (), gaps)

    def _batch(
        self,
        export: VerifiedHistorianExport,
        selection: HistorianSelection,
        records: tuple[MarketRecord, ...],
        gaps: tuple[DataGap, ...],
    ) -> MarketDataBatch:
        return MarketDataBatch(
            input_source=InputSource.HISTORIAN_EXPORT,
            data_type=_DATA_KINDS[selection.data_type],
            instrument=_instrument(selection),
            records=records,
            coverage=_coverage(selection.data_type, records, gaps),
            gaps=gaps,
            source_cutoff=export.source_cutoff,
            next_cursor=None,
        )
