"""Closed-world domain contract for durable training exports."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, fields, is_dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum, StrEnum
from itertools import pairwise
from typing import Literal, cast
from uuid import UUID

from historian.domain.errors import (
    DataInvariantError,
    UnsupportedDurationError,
    UnsupportedIntervalError,
    UnsupportedResolutionError,
    UnsupportedSchemaVersionError,
    ValidationError,
)
from historian.domain.lifecycle import DataLifecycleState, SelectionStaticCutoff
from historian.domain.market import MarketType
from historian.domain.query import InstrumentRecord, JsonValue, MarketKey, QueryGap
from historian.domain.statistics import DurationCode


class ExportDataType(StrEnum):
    CANDLES = "candles"
    FUNDING = "funding"
    OPEN_INTEREST = "open_interest"
    MARKET_STATISTICS = "market_statistics"


@dataclass(frozen=True, slots=True)
class CandleExportSelection:
    data_type: Literal[ExportDataType.CANDLES]
    instrument: MarketKey
    interval_seconds: int = 60


@dataclass(frozen=True, slots=True)
class FundingExportSelection:
    data_type: Literal[ExportDataType.FUNDING]
    instrument: MarketKey


@dataclass(frozen=True, slots=True)
class OpenInterestExportSelection:
    data_type: Literal[ExportDataType.OPEN_INTEREST]
    instrument: MarketKey
    resolution_seconds: int


@dataclass(frozen=True, slots=True)
class StatisticsExportSelection:
    data_type: Literal[ExportDataType.MARKET_STATISTICS]
    instrument: MarketKey
    duration_code: DurationCode
    feature_schema_version: int = 1


type ExportSelection = (
    CandleExportSelection
    | FundingExportSelection
    | OpenInterestExportSelection
    | StatisticsExportSelection
)


@dataclass(frozen=True, slots=True)
class TrainingSplit:
    name: Literal["train", "validation", "test"]
    start: datetime
    end: datetime


@dataclass(frozen=True, slots=True)
class StaticPolicySnapshot:
    candle_delay_seconds: int
    funding_delay_seconds: int
    open_interest_delay_seconds: int
    statistics_delay_seconds: int
    daily_archive_grace_seconds: int
    monthly_archive_grace_seconds: int


@dataclass(frozen=True, slots=True)
class ExportLifecycleRequest:
    profile_name: Literal["training_full_v1"]
    profile_version: Literal[1]
    evaluation_time: datetime
    common_static_end: datetime
    selection_static_cutoffs: tuple[SelectionStaticCutoff, ...]
    static_policy: StaticPolicySnapshot


@dataclass(frozen=True, slots=True)
class TrainingExportRequest:
    version: Literal[1, 2]
    start: datetime
    end: datetime
    selections: tuple[ExportSelection, ...]
    splits: tuple[TrainingSplit, ...] = ()
    lifecycle: ExportLifecycleRequest | None = None


class ExportStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    DELETED = "deleted"


class ExportStage(StrEnum):
    QUEUED = "queued"
    SNAPSHOT = "snapshot"
    WRITING = "writing"
    VERIFYING = "verifying"
    PUBLISHING = "publishing"
    COMPLETE = "complete"


@dataclass(frozen=True, slots=True)
class ExportProgress:
    version: Literal[1]
    stage: ExportStage
    selections_total: int
    selections_completed: int
    artifacts_closed: int
    rows_written: int


@dataclass(frozen=True, slots=True)
class ExportCapabilities:
    candle_intervals_seconds: frozenset[int]
    open_interest_resolutions_seconds: frozenset[int]
    statistics_durations: frozenset[DurationCode]
    statistics_schema_versions: frozenset[int]
    max_selections: int = 100


@dataclass(frozen=True, slots=True)
class ResolvedExportSelection:
    selection: ExportSelection
    instrument_id: int
    instrument_metadata: InstrumentRecord


@dataclass(frozen=True, slots=True)
class StagedArtifact:
    id: UUID
    data_type: ExportDataType
    relative_path: str
    partition_values: dict[str, JsonValue]
    byte_size: int
    row_count: int
    min_event_time: datetime
    max_event_time: datetime
    sha256: str
    schema_name: str
    schema_version: int


@dataclass(frozen=True, slots=True)
class PublishedArtifact:
    id: UUID
    data_type: ExportDataType
    relative_path: str
    partition_values: dict[str, JsonValue]
    byte_size: int
    row_count: int
    min_event_time: datetime
    max_event_time: datetime
    sha256: str


@dataclass(frozen=True, slots=True)
class SelectionExportSummary:
    selection: ExportSelection
    row_count: int
    min_event_time: datetime | None
    max_event_time: datetime | None
    gaps: tuple[QueryGap, ...]
    artifact_ids: tuple[UUID, ...]


@dataclass(frozen=True, slots=True)
class SoftwareVersions:
    historian: str
    postgresql: str
    timescaledb: str
    pyarrow: str


@dataclass(frozen=True, slots=True)
class ParquetFieldDescriptor:
    name: str
    arrow_type: str
    nullable: bool


@dataclass(frozen=True, slots=True)
class ManifestSchema:
    name: str
    version: int
    membership_field: str
    fields: tuple[ParquetFieldDescriptor, ...]


@dataclass(frozen=True, slots=True)
class ExportSourceSemantics:
    selection: ExportSelection
    membership_field: str
    source: str
    finality: str
    fallback: Literal[False]
    interpolation: Literal[False]


@dataclass(frozen=True, slots=True)
class ManifestSummary:
    version: Literal[1, 2]
    snapshot_started_at: datetime
    source_cutoff: datetime
    selection_count: int
    artifact_count: int
    row_count: int
    gap_count: int


@dataclass(frozen=True, slots=True)
class ExportManifest:
    version: Literal[1, 2]
    export_id: UUID
    request: TrainingExportRequest
    snapshot_started_at: datetime
    source_cutoff: datetime
    software_versions: SoftwareVersions
    instruments: tuple[InstrumentRecord, ...]
    schemas: tuple[ManifestSchema, ...]
    source_semantics: tuple[ExportSourceSemantics, ...]
    splits: tuple[TrainingSplit, ...]
    selections: tuple[SelectionExportSummary, ...]
    artifacts: tuple[StagedArtifact, ...]
    lifecycle: ExportLifecycleRequest | None = None


def validate_export_request(
    request: TrainingExportRequest, capabilities: ExportCapabilities
) -> TrainingExportRequest:
    if not isinstance(request, TrainingExportRequest) or request.version not in (1, 2):
        raise ValidationError({"reason": "export_request_version_invalid"})
    if (request.version == 1) != (request.lifecycle is None):
        raise ValidationError({"reason": "export_request_lifecycle_invalid"})
    start, end = _utc(request.start), _utc(request.end)
    if start >= end:
        raise ValidationError({"reason": "export_range_invalid"})
    if not request.selections:
        raise ValidationError({"reason": "export_selections_empty"})
    if len(request.selections) > capabilities.max_selections:
        raise ValidationError(
            {"reason": "export_selection_limit", "max_selections": capabilities.max_selections}
        )
    if len(set(request.selections)) != len(request.selections):
        raise ValidationError({"reason": "export_selection_duplicate"})
    for selection in request.selections:
        _validate_selection(selection, capabilities)
    if request.lifecycle is not None:
        _validate_lifecycle(request.lifecycle, end)
    _validate_splits(request)
    return request


def parse_export_request(value: object, capabilities: ExportCapabilities) -> TrainingExportRequest:
    try:
        document = _object(value)
        _exact_keys(
            document,
            required={"version", "start", "end", "selections"},
            optional={"splits", "lifecycle"},
        )
        selection_values = document["selections"]
        split_values = document.get("splits", [])
        if not isinstance(selection_values, list) or not isinstance(split_values, list):
            raise ValueError
        request = TrainingExportRequest(
            version=_literal_version(document["version"]),
            start=_parse_time(document["start"]),
            end=_parse_time(document["end"]),
            selections=tuple(_parse_selection(item) for item in selection_values),
            splits=tuple(_parse_split(item) for item in split_values),
            lifecycle=(
                None
                if document.get("lifecycle") is None
                else _parse_lifecycle(document["lifecycle"])
            ),
        )
        return validate_export_request(request, capabilities)
    except ValidationError:
        raise
    except (KeyError, TypeError, ValueError):
        raise ValidationError({"reason": "export_request_invalid"}) from None


def encode_export_request(request: TrainingExportRequest) -> str:
    return canonical_json_dumps(request)


def decode_export_request(value: object, capabilities: ExportCapabilities) -> TrainingExportRequest:
    return parse_export_request(_decode_json(value), capabilities)


def encode_export_progress(progress: ExportProgress) -> str:
    _validate_progress(progress)
    return canonical_json_dumps(progress)


def decode_export_progress(value: object) -> ExportProgress:
    try:
        document = _object(_decode_json(value))
        _exact_keys(
            document,
            required={
                "version",
                "stage",
                "selections_total",
                "selections_completed",
                "artifacts_closed",
                "rows_written",
            },
        )
        progress = ExportProgress(
            version=_literal_one(document["version"]),
            stage=ExportStage(_string(document["stage"])),
            selections_total=_integer(document["selections_total"]),
            selections_completed=_integer(document["selections_completed"]),
            artifacts_closed=_integer(document["artifacts_closed"]),
            rows_written=_integer(document["rows_written"]),
        )
        _validate_progress(progress)
        return progress
    except (KeyError, TypeError, ValueError):
        raise DataInvariantError() from None


def canonical_json_dumps(value: object) -> str:
    try:
        normalized = _canonical_value(value)
        return json.dumps(normalized, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    except (TypeError, ValueError):
        raise DataInvariantError() from None


def _validate_selection(selection: ExportSelection, capabilities: ExportCapabilities) -> None:
    if not isinstance(selection.instrument, MarketKey):
        raise ValidationError({"reason": "export_instrument_invalid"})
    if isinstance(selection, CandleExportSelection):
        if selection.data_type is not ExportDataType.CANDLES:
            raise ValidationError()
        if (
            type(selection.interval_seconds) is not int
            or selection.interval_seconds not in capabilities.candle_intervals_seconds
        ):
            raise UnsupportedIntervalError({"interval_seconds": selection.interval_seconds})
        return
    if isinstance(selection, FundingExportSelection):
        if selection.data_type is not ExportDataType.FUNDING:
            raise ValidationError()
        _require_derivative(selection.instrument)
        return
    if isinstance(selection, OpenInterestExportSelection):
        if selection.data_type is not ExportDataType.OPEN_INTEREST:
            raise ValidationError()
        _require_derivative(selection.instrument)
        if (
            type(selection.resolution_seconds) is not int
            or selection.resolution_seconds not in capabilities.open_interest_resolutions_seconds
        ):
            raise UnsupportedResolutionError({"resolution_seconds": selection.resolution_seconds})
        return
    if isinstance(selection, StatisticsExportSelection):
        if selection.data_type is not ExportDataType.MARKET_STATISTICS:
            raise ValidationError()
        if selection.duration_code not in capabilities.statistics_durations:
            raise UnsupportedDurationError({"duration_code": str(selection.duration_code)})
        if (
            type(selection.feature_schema_version) is not int
            or selection.feature_schema_version not in capabilities.statistics_schema_versions
        ):
            raise UnsupportedSchemaVersionError(
                {"feature_schema_version": selection.feature_schema_version}
            )
        return
    raise ValidationError({"reason": "export_selection_invalid"})


def _validate_splits(request: TrainingExportRequest) -> None:
    if not request.splits:
        return
    allowed = ("train", "validation", "test")
    if (
        len(request.splits) > len(allowed)
        or tuple(item.name for item in request.splits) != allowed[: len(request.splits)]
    ):
        raise ValidationError({"reason": "export_split_order_invalid"})
    for split in request.splits:
        if _utc(split.start) >= _utc(split.end):
            raise ValidationError({"reason": "export_split_range_invalid"})
    if request.splits[0].start != request.start or request.splits[-1].end != request.end:
        raise ValidationError({"reason": "export_splits_do_not_cover_range"})
    if any(left.end != right.start for left, right in pairwise(request.splits)):
        raise ValidationError({"reason": "export_splits_not_contiguous"})


def _validate_lifecycle(lifecycle: ExportLifecycleRequest, request_end: datetime) -> None:
    if lifecycle.profile_name != "training_full_v1" or lifecycle.profile_version != 1:
        raise ValidationError({"reason": "export_lifecycle_profile_invalid"})
    evaluation = _utc(lifecycle.evaluation_time)
    common_end = _utc(lifecycle.common_static_end)
    if request_end > common_end or common_end > evaluation:
        raise ValidationError({"reason": "export_lifecycle_range_invalid"})
    values = tuple(
        getattr(lifecycle.static_policy, field.name)
        for field in fields(lifecycle.static_policy)
    )
    if any(type(value) is not int or value < 0 for value in values):
        raise ValidationError({"reason": "export_lifecycle_policy_invalid"})
    keys: list[str] = []
    for item in lifecycle.selection_static_cutoffs:
        if not item.selection_key or type(item.constrains_common_end) is not bool:
            raise ValidationError({"reason": "export_lifecycle_selection_invalid"})
        _utc(item.static_end)
        if not isinstance(item.state, DataLifecycleState):
            raise ValidationError({"reason": "export_lifecycle_selection_invalid"})
        keys.append(item.selection_key)
    if len(keys) != len(set(keys)):
        raise ValidationError({"reason": "export_lifecycle_selection_duplicate"})


def _validate_progress(progress: ExportProgress) -> None:
    counts = (
        progress.selections_total,
        progress.selections_completed,
        progress.artifacts_closed,
        progress.rows_written,
    )
    if progress.version != 1 or not isinstance(progress.stage, ExportStage):
        raise DataInvariantError()
    if any(type(value) is not int or value < 0 for value in counts):
        raise DataInvariantError()
    if progress.selections_completed > progress.selections_total:
        raise DataInvariantError()


def _parse_selection(value: object) -> ExportSelection:
    document = _object(value)
    data_type = ExportDataType(_string(document.get("data_type")))
    instrument = _parse_market_key(document.get("instrument"))
    if data_type is ExportDataType.CANDLES:
        _exact_keys(document, required={"data_type", "instrument"}, optional={"interval_seconds"})
        return CandleExportSelection(
            data_type, instrument, _integer(document.get("interval_seconds", 60))
        )
    if data_type is ExportDataType.FUNDING:
        _exact_keys(document, required={"data_type", "instrument"})
        return FundingExportSelection(data_type, instrument)
    if data_type is ExportDataType.OPEN_INTEREST:
        _exact_keys(document, required={"data_type", "instrument", "resolution_seconds"})
        return OpenInterestExportSelection(
            data_type, instrument, _integer(document["resolution_seconds"])
        )
    _exact_keys(
        document,
        required={"data_type", "instrument", "duration_code"},
        optional={"feature_schema_version"},
    )
    return StatisticsExportSelection(
        data_type,
        instrument,
        DurationCode(_string(document["duration_code"])),
        _integer(document.get("feature_schema_version", 1)),
    )


def _parse_split(value: object) -> TrainingSplit:
    document = _object(value)
    _exact_keys(document, required={"name", "start", "end"})
    name = document["name"]
    if name not in ("train", "validation", "test"):
        raise ValueError
    return TrainingSplit(
        name,
        _parse_time(document["start"]),
        _parse_time(document["end"]),
    )


def _parse_lifecycle(value: object) -> ExportLifecycleRequest:
    document = _object(value)
    _exact_keys(
        document,
        required={
            "profile_name",
            "profile_version",
            "evaluation_time",
            "common_static_end",
            "selection_static_cutoffs",
            "static_policy",
        },
    )
    cutoff_values = document["selection_static_cutoffs"]
    if not isinstance(cutoff_values, list):
        raise ValueError
    return ExportLifecycleRequest(
        profile_name=_profile_name(document["profile_name"]),
        profile_version=_literal_one(document["profile_version"]),
        evaluation_time=_parse_time(document["evaluation_time"]),
        common_static_end=_parse_time(document["common_static_end"]),
        selection_static_cutoffs=tuple(_parse_selection_cutoff(item) for item in cutoff_values),
        static_policy=_parse_static_policy(document["static_policy"]),
    )


def _parse_selection_cutoff(value: object) -> SelectionStaticCutoff:
    document = _object(value)
    _exact_keys(
        document,
        required={"selection_key", "static_end", "constrains_common_end", "state"},
    )
    constrains = document["constrains_common_end"]
    if type(constrains) is not bool:
        raise ValueError
    return SelectionStaticCutoff(
        _string(document["selection_key"]),
        _parse_time(document["static_end"]),
        constrains,
        DataLifecycleState(_string(document["state"])),
    )


def _parse_static_policy(value: object) -> StaticPolicySnapshot:
    document = _object(value)
    names = {
        "candle_delay_seconds",
        "funding_delay_seconds",
        "open_interest_delay_seconds",
        "statistics_delay_seconds",
        "daily_archive_grace_seconds",
        "monthly_archive_grace_seconds",
    }
    _exact_keys(document, required=names)
    return StaticPolicySnapshot(**{name: _integer(document[name]) for name in names})


def _parse_market_key(value: object) -> MarketKey:
    document = _object(value)
    _exact_keys(document, required={"exchange", "market_type", "symbol"})
    return MarketKey(
        cast(str, document["exchange"]),
        MarketType(_string(document["market_type"])),
        cast(str, document["symbol"]),
    )


def _require_derivative(key: MarketKey) -> None:
    if key.market_type is not MarketType.USD_M_PERPETUAL:
        raise ValidationError({"reason": "export_market_not_applicable"})


def _decode_json(value: object) -> object:
    if isinstance(value, str):
        return json.loads(value)
    if isinstance(value, bytes):
        return json.loads(value.decode("utf-8"))
    return value


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, Mapping) or not all(isinstance(key, str) for key in value):
        raise ValueError
    return {cast(str, key): item for key, item in value.items()}


def _exact_keys(
    value: Mapping[str, object], *, required: set[str], optional: set[str] | None = None
) -> None:
    keys = set(value)
    if not required <= keys or not keys <= required | (optional or set()):
        raise ValueError


def _literal_one(value: object) -> Literal[1]:
    if type(value) is not int or value != 1:
        raise ValueError
    return 1


def _literal_version(value: object) -> Literal[1, 2]:
    if type(value) is not int or value not in (1, 2):
        raise ValueError
    return cast(Literal[1, 2], value)


def _profile_name(value: object) -> Literal["training_full_v1"]:
    if value != "training_full_v1":
        raise ValueError
    return "training_full_v1"


def _integer(value: object) -> int:
    if type(value) is not int:
        raise ValueError
    return value


def _string(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError
    return value


def _parse_time(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError
    return _utc(datetime.fromisoformat(value.replace("Z", "+00:00")))


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValidationError({"reason": "export_timestamp_invalid"})
    offset = value.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise ValidationError({"reason": "export_timestamp_not_utc"})
    return value.astimezone(UTC)


def _canonical_value(value: object) -> object:
    if value is None or type(value) in (bool, int, str):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError
        return format(value, "f")
    if isinstance(value, datetime):
        return _utc(value).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, TrainingExportRequest):
        result = {
            "version": value.version,
            "start": _canonical_value(value.start),
            "end": _canonical_value(value.end),
            "selections": _canonical_value(value.selections),
            "splits": _canonical_value(value.splits),
        }
        if value.lifecycle is not None:
            result["lifecycle"] = _canonical_value(value.lifecycle)
        return result
    if isinstance(value, ExportManifest):
        result = {
            field.name: _canonical_value(getattr(value, field.name))
            for field in fields(value)
            if field.name != "lifecycle"
        }
        if value.lifecycle is not None:
            result["lifecycle"] = _canonical_value(value.lifecycle)
        return result
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: _canonical_value(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise TypeError
        return {key: _canonical_value(value[key]) for key in sorted(value)}
    if isinstance(value, (tuple, list)):
        return [_canonical_value(item) for item in value]
    raise TypeError
