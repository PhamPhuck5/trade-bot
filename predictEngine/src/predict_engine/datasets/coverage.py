from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from pydantic import Field

from predict_engine.data import DataGap, DataKind, MarketDataBatch
from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.data.historian_export import VerifiedHistorianExport
from predict_engine.data.historian_export.contracts import (
    CandleSelection,
    GapDocument,
    OpenInterestSelection,
    StatisticsSelection,
    selection_key,
)
from predict_engine.datasets.materialization import MaterializedShard
from predict_engine.features.contracts import FeatureRow
from predict_engine.features.point_in_time import record_time


class SelectionCoverageEvidence(FrozenModel):
    selection_key: str
    data_type: str
    exchange: str
    market_type: str
    symbol: str
    expected_dense_minutes: int | None
    observed_count: int = Field(ge=0)
    first_event_time: UtcDateTime | None
    last_event_time: UtcDateTime | None
    known_gap_count: int = Field(ge=0)
    known_gap_total_seconds: int = Field(ge=0)
    longest_gap_seconds: int = Field(ge=0)
    anomaly_segment_count: int = Field(ge=0)
    native_resolution_counts: dict[str, int]


class BatchCoverageEvidence(FrozenModel):
    series_key: str
    data_type: str
    symbol: str
    observed_count: int = Field(ge=0)
    first_event_time: UtcDateTime | None
    last_event_time: UtcDateTime | None
    coverage_state_counts: dict[str, int]
    native_resolution_counts: dict[str, int]
    known_gap_count: int = Field(ge=0)


class FeatureCoverageEvidence(FrozenModel):
    instrument: str
    feature_name: str
    observed_count: int = Field(ge=0)
    missing_count: int = Field(ge=0)
    coverage_bins: dict[str, int]
    age_bins: dict[str, int]


class FamilyCoverageEvidence(FrozenModel):
    instrument: str
    family_name: str
    coverage_bins: dict[str, int]


class InstrumentAvailabilityEvidence(FrozenModel):
    exchange: str
    market_type: str
    symbol: str
    onboard_time: UtcDateTime
    pre_onboard_seconds: int = Field(ge=0)


class CoverageReport(FrozenModel):
    version: int = 1
    source_export_id: UUID | None = None
    source_manifest_sha256: str | None = None
    source_start: UtcDateTime | None = None
    source_end: UtcDateTime | None = None
    source_cutoff: UtcDateTime | None = None
    selections: tuple[SelectionCoverageEvidence, ...] = ()
    batches: tuple[BatchCoverageEvidence, ...] = ()
    features: tuple[FeatureCoverageEvidence, ...] = ()
    families: tuple[FamilyCoverageEvidence, ...] = ()
    instruments: tuple[InstrumentAvailabilityEvidence, ...] = ()
    candidate_decision_count: int = 0
    base_example_count: int = 0
    variant_count: int = 0
    example_count: int = 0
    omitted_count: int = 0
    variant_kind_counts: dict[str, int] = Field(default_factory=dict)
    omission_counts_by_horizon: dict[str, int] = Field(default_factory=dict)
    omission_reason_counts: dict[str, int] = Field(default_factory=dict)


@dataclass(slots=True)
class _BatchState:
    data_type: str
    symbol: str
    observed_count: int = 0
    first: datetime | None = None
    last: datetime | None = None
    coverage: Counter[str] = field(default_factory=Counter)
    resolutions: Counter[str] = field(default_factory=Counter)
    gaps: set[tuple[datetime, datetime, str, str | None]] = field(default_factory=set)


@dataclass(slots=True)
class _FeatureState:
    observed_count: int = 0
    missing_count: int = 0
    coverage: Counter[str] = field(default_factory=Counter)
    ages: Counter[str] = field(default_factory=Counter)


def _coverage_bin(value: float) -> str:
    if value == 0:
        return "0"
    if value < 0.5:
        return "(0,0.5)"
    if value < 0.95:
        return "[0.5,0.95)"
    if value < 1:
        return "[0.95,1)"
    return "1"


def _age_bin(value: float | None) -> str:
    if value is None:
        return "missing"
    if value <= 60:
        return "0-60"
    if value <= 300:
        return "61-300"
    if value <= 3600:
        return "301-3600"
    return ">3600"


def _gap_seconds(gap: DataGap | GapDocument) -> int:
    return int((gap.end - gap.start).total_seconds())


class CoverageAccumulator:
    def __init__(self) -> None:
        self._export: VerifiedHistorianExport | None = None
        self._selection_evidence: tuple[SelectionCoverageEvidence, ...] = ()
        self._instrument_evidence: tuple[InstrumentAvailabilityEvidence, ...] = ()
        self._batches: dict[str, _BatchState] = {}
        self._features: dict[tuple[str, str], _FeatureState] = {}
        self._families: dict[tuple[str, str], Counter[str]] = {}
        self._candidate_decisions = 0
        self._base_examples = 0
        self._variants = 0
        self._examples = 0
        self._omitted = 0
        self._variant_kinds: Counter[str] = Counter()
        self._omission_horizons: Counter[str] = Counter()
        self._omission_reasons: Counter[str] = Counter()

    def observe_verified_export(self, export: VerifiedHistorianExport) -> None:
        if (
            self._export is not None
            and self._export.source_snapshot_id != export.source_snapshot_id
        ):
            raise ValueError("coverage_export_already_observed")
        self._export = export
        duration_minutes = int(
            (export.request_end - export.request_start).total_seconds() // 60
        )
        selections: list[SelectionCoverageEvidence] = []
        for summary in export.manifest.selections:
            selection = summary.selection
            dense = isinstance(selection, CandleSelection | StatisticsSelection)
            gap_durations = [_gap_seconds(gap) for gap in summary.gaps]
            resolutions: dict[str, int] = {}
            if isinstance(selection, CandleSelection):
                resolutions[str(selection.interval_seconds)] = summary.row_count
            elif isinstance(selection, OpenInterestSelection):
                resolutions[str(selection.resolution_seconds)] = summary.row_count
            elif isinstance(selection, StatisticsSelection):
                resolutions[selection.duration_code] = summary.row_count
            selections.append(
                SelectionCoverageEvidence(
                    selection_key=selection_key(selection),
                    data_type=selection.data_type,
                    exchange=selection.instrument.exchange,
                    market_type=selection.instrument.market_type.value,
                    symbol=selection.instrument.symbol,
                    expected_dense_minutes=duration_minutes if dense else None,
                    observed_count=summary.row_count,
                    first_event_time=summary.min_event_time,
                    last_event_time=summary.max_event_time,
                    known_gap_count=len(summary.gaps),
                    known_gap_total_seconds=sum(gap_durations),
                    longest_gap_seconds=max(gap_durations, default=0),
                    anomaly_segment_count=sum(value >= 300 for value in gap_durations),
                    native_resolution_counts=dict(sorted(resolutions.items())),
                )
            )
        self._selection_evidence = tuple(
            sorted(selections, key=lambda item: item.selection_key)
        )
        self._instrument_evidence = tuple(
            sorted(
                (
                    InstrumentAvailabilityEvidence(
                        exchange=item.exchange,
                        market_type=item.market_type.value,
                        symbol=item.symbol,
                        onboard_time=item.onboard_time,
                        pre_onboard_seconds=max(
                            0,
                            int(
                                (item.onboard_time - export.request_start).total_seconds()
                            ),
                        ),
                    )
                    for item in export.manifest.instruments
                ),
                key=lambda item: (item.exchange, item.market_type, item.symbol),
            )
        )

    def observe_batch(self, batch: MarketDataBatch) -> None:
        instrument = batch.instrument
        key = ":".join(
            (
                batch.data_type.value,
                instrument.exchange,
                instrument.market_type.value,
                instrument.symbol,
            )
        )
        state = self._batches.setdefault(
            key,
            _BatchState(data_type=batch.data_type.value, symbol=instrument.symbol),
        )
        state.coverage[batch.coverage.value] += 1
        for record in batch.records:
            timestamp = record_time(record)
            state.observed_count += 1
            state.first = timestamp if state.first is None else min(state.first, timestamp)
            state.last = timestamp if state.last is None else max(state.last, timestamp)
            if batch.data_type is DataKind.OPEN_INTEREST:
                state.resolutions[str(record.resolution_seconds)] += 1  # type: ignore[union-attr]
            elif batch.data_type is DataKind.CANDLE:
                state.resolutions[str(record.interval_seconds)] += 1  # type: ignore[union-attr]
        state.gaps.update(
            (gap.start, gap.end, gap.reason, gap.gap_id) for gap in batch.gaps
        )

    def observe_feature(self, feature: FeatureRow) -> None:
        instrument = ":".join(
            (
                feature.instrument.exchange,
                feature.instrument.market_type.value,
                feature.instrument.symbol,
            )
        )
        for name in sorted(feature.values):
            state = self._features.setdefault((instrument, name), _FeatureState())
            if feature.missing[name]:
                state.missing_count += 1
            else:
                state.observed_count += 1
            state.coverage[_coverage_bin(feature.feature_coverage[name])] += 1
            state.ages[_age_bin(feature.ages_seconds[name])] += 1
        for family, value in feature.family_coverage.items():
            family_state = self._families.setdefault(
                (instrument, family.value), Counter()
            )
            family_state[_coverage_bin(value)] += 1

    def observe_shard(self, shard: MaterializedShard) -> None:
        result = shard.result
        self._candidate_decisions += shard.candidate_decision_count
        self._examples += len(result.examples)
        self._omitted += len(result.omissions)
        self._base_examples += len({item.base_example_id for item in result.examples})
        self._variants += len(
            {
                (
                    item.feature.instrument.model_dump_json(),
                    item.feature.as_of,
                    item.feature_variant_id,
                )
                for item in result.examples
            }
        )
        self._variant_kinds.update(str(item.variant_kind) for item in result.examples)
        self._omission_horizons.update(
            str(item.horizon_minutes) for item in result.omissions
        )
        self._omission_reasons.update(item.reason for item in result.omissions)

    def finalize(self) -> CoverageReport:
        export = self._export
        return CoverageReport(
            source_export_id=None if export is None else export.export_id,
            source_manifest_sha256=(None if export is None else export.manifest_sha256),
            source_start=None if export is None else export.request_start,
            source_end=None if export is None else export.request_end,
            source_cutoff=None if export is None else export.source_cutoff,
            selections=self._selection_evidence,
            batches=tuple(
                BatchCoverageEvidence(
                    series_key=key,
                    data_type=state.data_type,
                    symbol=state.symbol,
                    observed_count=state.observed_count,
                    first_event_time=state.first,
                    last_event_time=state.last,
                    coverage_state_counts=dict(sorted(state.coverage.items())),
                    native_resolution_counts=dict(sorted(state.resolutions.items())),
                    known_gap_count=len(state.gaps),
                )
                for key, state in sorted(self._batches.items())
            ),
            features=tuple(
                FeatureCoverageEvidence(
                    instrument=instrument,
                    feature_name=name,
                    observed_count=state.observed_count,
                    missing_count=state.missing_count,
                    coverage_bins=dict(sorted(state.coverage.items())),
                    age_bins=dict(sorted(state.ages.items())),
                )
                for (instrument, name), state in sorted(self._features.items())
            ),
            families=tuple(
                FamilyCoverageEvidence(
                    instrument=instrument,
                    family_name=name,
                    coverage_bins=dict(sorted(state.items())),
                )
                for (instrument, name), state in sorted(self._families.items())
            ),
            instruments=self._instrument_evidence,
            candidate_decision_count=self._candidate_decisions,
            base_example_count=self._base_examples,
            variant_count=self._variants,
            example_count=self._examples,
            omitted_count=self._omitted,
            variant_kind_counts=dict(sorted(self._variant_kinds.items())),
            omission_counts_by_horizon=dict(sorted(self._omission_horizons.items())),
            omission_reason_counts=dict(sorted(self._omission_reasons.items())),
        )
