"""Strict public request and status models for durable exports."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Literal
from uuid import UUID

from pydantic import Field, field_validator, model_validator

from historian.domain.export_profiles import TrainingProfileExportRequest
from historian.domain.exports import (
    CandleExportSelection,
    ExportCapabilities,
    ExportDataType,
    ExportProgress,
    ExportStage,
    ExportStatus,
    FundingExportSelection,
    OpenInterestExportSelection,
    StatisticsExportSelection,
    TrainingExportRequest,
    TrainingSplit,
    validate_export_request,
)
from historian.domain.market import MarketType
from historian.domain.query import MarketKey
from historian.domain.statistics import DurationCode
from historian.services.exports import ExportStatusView
from historian.services.serialization import PublicModel


class PublicExportInstrument(PublicModel):
    exchange: str
    market_type: MarketType
    symbol: str

    @field_validator("exchange")
    @classmethod
    def normalize_exchange(cls, value: str) -> str:
        normalized = value.strip().lower()
        if not normalized:
            raise ValueError("exchange_must_not_be_empty")
        return normalized

    @field_validator("symbol")
    @classmethod
    def normalize_symbol(cls, value: str) -> str:
        normalized = value.strip().upper()
        if not normalized or "," in normalized:
            raise ValueError("symbol_must_not_be_empty")
        return normalized

    def to_domain(self) -> MarketKey:
        return MarketKey(self.exchange, self.market_type, self.symbol)


class PublicCandleExportSelection(PublicModel):
    data_type: Literal["candles"]
    instrument: PublicExportInstrument
    interval_seconds: Annotated[int, Field(gt=0)] = 60

    def to_domain(self) -> CandleExportSelection:
        return CandleExportSelection(
            ExportDataType.CANDLES, self.instrument.to_domain(), self.interval_seconds
        )


class PublicFundingExportSelection(PublicModel):
    data_type: Literal["funding"]
    instrument: PublicExportInstrument

    def to_domain(self) -> FundingExportSelection:
        return FundingExportSelection(ExportDataType.FUNDING, self.instrument.to_domain())


class PublicOpenInterestExportSelection(PublicModel):
    data_type: Literal["open_interest"]
    instrument: PublicExportInstrument
    resolution_seconds: Annotated[int, Field(gt=0)]

    def to_domain(self) -> OpenInterestExportSelection:
        return OpenInterestExportSelection(
            ExportDataType.OPEN_INTEREST,
            self.instrument.to_domain(),
            self.resolution_seconds,
        )


class PublicStatisticsExportSelection(PublicModel):
    data_type: Literal["market_statistics"]
    instrument: PublicExportInstrument
    duration_code: DurationCode
    feature_schema_version: Annotated[int, Field(gt=0)] = 1

    def to_domain(self) -> StatisticsExportSelection:
        return StatisticsExportSelection(
            ExportDataType.MARKET_STATISTICS,
            self.instrument.to_domain(),
            self.duration_code,
            self.feature_schema_version,
        )


PublicExportSelection = Annotated[
    PublicCandleExportSelection
    | PublicFundingExportSelection
    | PublicOpenInterestExportSelection
    | PublicStatisticsExportSelection,
    Field(discriminator="data_type"),
]


class PublicTrainingSplit(PublicModel):
    name: Literal["train", "validation", "test"]
    start: datetime
    end: datetime

    @field_validator("start", "end")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        if value.utcoffset() != timedelta(0):
            raise ValueError("timestamp_must_be_utc")
        return value

    def to_domain(self) -> TrainingSplit:
        return TrainingSplit(self.name, self.start, self.end)


class PublicTrainingExportRequest(PublicModel):
    version: Literal[1]
    start: datetime
    end: datetime
    selections: Annotated[tuple[PublicExportSelection, ...], Field(min_length=1, max_length=100)]
    splits: tuple[PublicTrainingSplit, ...] = ()

    @field_validator("start", "end")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        if value.utcoffset() != timedelta(0):
            raise ValueError("timestamp_must_be_utc")
        return value

    @model_validator(mode="after")
    def validate_domain_contract(self) -> PublicTrainingExportRequest:
        validate_export_request(self.to_domain(), _PUBLIC_CAPABILITIES)
        return self

    def to_domain(self) -> TrainingExportRequest:
        return TrainingExportRequest(
            self.version,
            self.start,
            self.end,
            tuple(item.to_domain() for item in self.selections),
            tuple(item.to_domain() for item in self.splits),
        )


class PublicTrainingProfileExportRequest(PublicModel):
    profile_name: Literal["training_full_v1"] = "training_full_v1"
    start: datetime | None = None
    end: datetime | None = None
    evaluation_time: datetime | None = None

    @field_validator("start", "end", "evaluation_time")
    @classmethod
    def require_utc(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.utcoffset() != timedelta(0):
            raise ValueError("timestamp_must_be_utc")
        return value

    def to_domain(self) -> TrainingProfileExportRequest:
        return TrainingProfileExportRequest(
            self.profile_name,
            self.start,
            self.end,
            self.evaluation_time,
        )


class PublicExportProgress(PublicModel):
    version: Literal[1]
    stage: ExportStage
    selections_total: int
    selections_completed: int
    artifacts_closed: int
    rows_written: int

    @classmethod
    def from_domain(cls, progress: ExportProgress) -> PublicExportProgress:
        return cls(
            version=progress.version,
            stage=progress.stage,
            selections_total=progress.selections_total,
            selections_completed=progress.selections_completed,
            artifacts_closed=progress.artifacts_closed,
            rows_written=progress.rows_written,
        )


class PublicManifestSummary(PublicModel):
    version: Literal[1, 2]
    snapshot_started_at: datetime
    source_cutoff: datetime
    selection_count: int
    artifact_count: int
    row_count: int
    gap_count: int


class PublicExportStatus(PublicModel):
    export_id: UUID
    status: ExportStatus
    attempt_count: int
    progress: PublicExportProgress
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None
    failure_code: str | None
    manifest_summary: PublicManifestSummary | None
    artifact_urls: tuple[str, ...]


def serialize_export_status(value: ExportStatusView) -> PublicExportStatus:
    summary = value.manifest_summary
    return PublicExportStatus(
        export_id=value.export_id,
        status=value.status,
        attempt_count=value.attempt_count,
        progress=PublicExportProgress.from_domain(value.progress),
        created_at=value.created_at,
        updated_at=value.updated_at,
        completed_at=value.completed_at,
        failure_code=value.failure_code,
        manifest_summary=None
        if summary is None
        else PublicManifestSummary(
            version=summary.version,
            snapshot_started_at=summary.snapshot_started_at,
            source_cutoff=summary.source_cutoff,
            selection_count=summary.selection_count,
            artifact_count=summary.artifact_count,
            row_count=summary.row_count,
            gap_count=summary.gap_count,
        ),
        artifact_urls=value.artifact_urls,
    )


_PUBLIC_CAPABILITIES = ExportCapabilities(
    candle_intervals_seconds=frozenset({60}),
    open_interest_resolutions_seconds=frozenset({60, 300}),
    statistics_durations=frozenset(DurationCode),
    statistics_schema_versions=frozenset({1}),
    max_selections=100,
)
