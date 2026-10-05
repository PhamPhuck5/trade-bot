from __future__ import annotations

from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

from pydantic import Field, JsonValue

from predict_engine.data.contracts import (
    DataKind,
    FrozenModel,
    InputSource,
    MarketType,
    UtcDateTime,
)


class HistorianExportSpec(FrozenModel):
    root: Path


class InstrumentKeyDocument(FrozenModel):
    exchange: str = Field(min_length=1)
    market_type: MarketType
    symbol: str = Field(min_length=1)


class HistorianInstrument(InstrumentKeyDocument):
    exchange_symbol: str
    base_asset: str
    quote_asset: str
    margin_asset: str | None
    contract_type: str
    contract_size: str | None
    status: str
    price_precision: int
    quantity_precision: int
    tick_size: str
    step_size: str
    min_qty: str
    max_qty: str | None
    min_notional: str | None
    funding_interval_minutes: int | None
    onboard_time: UtcDateTime
    delivery_time: UtcDateTime | None
    metadata_observed_at: UtcDateTime


class CandleSelection(FrozenModel):
    data_type: Literal["candles"]
    instrument: InstrumentKeyDocument
    interval_seconds: Literal[60]


class FundingSelection(FrozenModel):
    data_type: Literal["funding"]
    instrument: InstrumentKeyDocument


class OpenInterestSelection(FrozenModel):
    data_type: Literal["open_interest"]
    instrument: InstrumentKeyDocument
    resolution_seconds: Literal[60, 300]


class StatisticsSelection(FrozenModel):
    data_type: Literal["market_statistics"]
    instrument: InstrumentKeyDocument
    duration_code: Literal["PT1M"]
    feature_schema_version: Literal[1]


HistorianSelection = Annotated[
    CandleSelection | FundingSelection | OpenInterestSelection | StatisticsSelection,
    Field(discriminator="data_type"),
]


def selection_key(selection: HistorianSelection) -> str:
    instrument = selection.instrument
    parts = [
        selection.data_type,
        instrument.exchange,
        instrument.market_type.value,
        instrument.symbol,
    ]
    if isinstance(selection, CandleSelection):
        parts.append(str(selection.interval_seconds))
    elif isinstance(selection, OpenInterestSelection):
        parts.append(str(selection.resolution_seconds))
    elif isinstance(selection, StatisticsSelection):
        parts.extend((selection.duration_code, str(selection.feature_schema_version)))
    return ":".join(parts)


class StaticPolicyDocument(FrozenModel):
    candle_delay_seconds: int = Field(ge=0)
    funding_delay_seconds: int = Field(ge=0)
    open_interest_delay_seconds: int = Field(ge=0)
    statistics_delay_seconds: int = Field(ge=0)
    daily_archive_grace_seconds: int = Field(ge=0)
    monthly_archive_grace_seconds: int = Field(ge=0)


class StaticCutoffDocument(FrozenModel):
    selection_key: str
    static_end: UtcDateTime
    constrains_common_end: bool
    state: str


class LifecycleDocument(FrozenModel):
    profile_name: Literal["training_full_v1"]
    profile_version: Literal[1]
    evaluation_time: UtcDateTime
    common_static_end: UtcDateTime
    selection_static_cutoffs: tuple[StaticCutoffDocument, ...]
    static_policy: StaticPolicyDocument


class ExportRequestDocument(FrozenModel):
    version: Literal[2]
    start: UtcDateTime
    end: UtcDateTime
    selections: tuple[HistorianSelection, ...]
    splits: tuple[JsonValue, ...]
    lifecycle: LifecycleDocument


class SoftwareVersionsDocument(FrozenModel):
    historian: str
    postgresql: str
    timescaledb: str
    pyarrow: str


class SchemaFieldDocument(FrozenModel):
    name: str
    arrow_type: str
    nullable: bool


class SchemaDocument(FrozenModel):
    name: str
    version: Literal[1]
    membership_field: str
    fields: tuple[SchemaFieldDocument, ...]


class SourceSemanticsDocument(FrozenModel):
    selection: HistorianSelection
    membership_field: str
    source: str
    finality: str
    fallback: bool
    interpolation: bool


class GapDocument(FrozenModel):
    start: UtcDateTime
    end: UtcDateTime
    reason: str
    gap_id: str | None = None
    feed_type: (
        Literal["agg_trade", "candle", "funding", "open_interest", "market_statistics"] | None
    ) = None
    first_sequence: int | None = None
    last_sequence: int | None = None
    status: Literal["detected", "queued", "repairing", "resolved", "failed", "synthetic"] | None = (
        None
    )


class SelectionSummaryDocument(FrozenModel):
    selection: HistorianSelection
    row_count: int = Field(ge=0)
    min_event_time: UtcDateTime | None
    max_event_time: UtcDateTime | None
    gaps: tuple[GapDocument, ...]
    artifact_ids: tuple[UUID, ...]


class ArtifactDocument(FrozenModel):
    id: UUID
    data_type: Literal["candles", "funding", "open_interest", "market_statistics"]
    relative_path: str
    partition_values: dict[str, JsonValue]
    byte_size: int = Field(ge=0)
    row_count: int = Field(ge=0)
    min_event_time: UtcDateTime | None
    max_event_time: UtcDateTime | None
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    schema_name: str
    schema_version: Literal[1]


class HistorianExportManifest(FrozenModel):
    version: Literal[2]
    export_id: UUID
    request: ExportRequestDocument
    snapshot_started_at: UtcDateTime
    source_cutoff: UtcDateTime
    software_versions: SoftwareVersionsDocument
    instruments: tuple[HistorianInstrument, ...]
    schemas: tuple[SchemaDocument, ...]
    source_semantics: tuple[SourceSemanticsDocument, ...]
    splits: tuple[JsonValue, ...]
    selections: tuple[SelectionSummaryDocument, ...]
    artifacts: tuple[ArtifactDocument, ...]
    lifecycle: LifecycleDocument


class VerifiedArtifact(FrozenModel):
    artifact_id: UUID
    data_type: DataKind
    path: Path
    byte_size: int
    row_count: int
    sha256: str
    selection_key: str
    min_event_time: UtcDateTime | None
    max_event_time: UtcDateTime | None


class VerifiedHistorianExport(FrozenModel):
    export_id: UUID
    root: Path
    manifest_path: Path
    manifest_sha256: str
    manifest_bytes: bytes
    source_snapshot_id: str
    request_start: UtcDateTime
    request_end: UtcDateTime
    source_cutoff: UtcDateTime
    artifacts: tuple[VerifiedArtifact, ...]
    manifest: HistorianExportManifest
    input_source: Literal[InputSource.HISTORIAN_EXPORT] = InputSource.HISTORIAN_EXPORT
