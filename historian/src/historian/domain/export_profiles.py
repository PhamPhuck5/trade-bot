"""Deterministic expansion of versioned training-export profiles."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, Protocol

from historian.domain.errors import RangeNotFinalizedError, ValidationError
from historian.domain.exports import (
    CandleExportSelection,
    ExportCapabilities,
    ExportDataType,
    ExportLifecycleRequest,
    ExportSelection,
    FundingExportSelection,
    OpenInterestExportSelection,
    StaticPolicySnapshot,
    StatisticsExportSelection,
    TrainingExportRequest,
    canonical_json_dumps,
    validate_export_request,
)
from historian.domain.lifecycle import StaticCutoffSnapshot, StaticPolicy
from historian.domain.market import MarketType
from historian.domain.query import MarketKey
from historian.domain.statistics import DurationCode


class TrainingProfileSettings(Protocol):
    training_export_start: datetime
    training_export_instruments: tuple[str, ...]
    export_candle_intervals_seconds: frozenset[int]
    query_open_interest_resolutions_seconds: frozenset[int]
    query_statistics_durations: frozenset[DurationCode]
    query_statistics_schema_versions: frozenset[int]
    export_max_selections: int

    @property
    def static_policy(self) -> StaticPolicy: ...


@dataclass(frozen=True, slots=True)
class TrainingProfileExportRequest:
    profile_name: Literal["training_full_v1"] = "training_full_v1"
    start: datetime | None = None
    end: datetime | None = None
    evaluation_time: datetime | None = None


def expand_training_full_v1(
    request: TrainingProfileExportRequest,
    settings: TrainingProfileSettings,
    cutoff_snapshot: StaticCutoffSnapshot,
) -> TrainingExportRequest:
    if request.profile_name != "training_full_v1":
        raise ValidationError({"reason": "export_profile_invalid"})
    if (
        request.evaluation_time is not None
        and request.evaluation_time != cutoff_snapshot.evaluation_time
    ):
        raise ValidationError({"reason": "export_profile_evaluation_mismatch"})
    selections = training_full_v1_selections(settings)
    common_end = cutoff_snapshot.common_static_end
    end = common_end if request.end is None else request.end
    if end > common_end:
        raise RangeNotFinalizedError(
            {
                "reason": "requested_end_after_common_static_cutoff",
                "requested_end": _timestamp(end),
                "common_static_end": _timestamp(common_end),
            }
        )
    lifecycle = ExportLifecycleRequest(
        "training_full_v1",
        1,
        cutoff_snapshot.evaluation_time,
        common_end,
        cutoff_snapshot.by_selection,
        _policy_snapshot(settings.static_policy),
    )
    expanded = TrainingExportRequest(
        2,
        settings.training_export_start if request.start is None else request.start,
        end,
        selections,
        (),
        lifecycle,
    )
    return validate_export_request(expanded, _capabilities(settings))


def training_full_v1_selections(
    settings: TrainingProfileSettings,
) -> tuple[ExportSelection, ...]:
    """Return the canonical selection set used for cutoff resolution and export."""
    instruments = tuple(_instrument(value) for value in settings.training_export_instruments)
    if len(instruments) != len(set(instruments)):
        raise ValidationError({"reason": "export_profile_instrument_duplicate"})
    return tuple(
        sorted(
            (selection for instrument in instruments for selection in _selections(instrument)),
            key=canonical_json_dumps,
        )
    )


def _instrument(value: str) -> MarketKey:
    try:
        exchange, market_type, symbol = value.split(":")
        key = MarketKey(exchange, MarketType(market_type), symbol)
    except (TypeError, ValueError):
        raise ValidationError({"reason": "export_profile_instrument_invalid"}) from None
    if key.market_type is not MarketType.USD_M_PERPETUAL:
        raise ValidationError({"reason": "export_profile_instrument_unsupported"})
    return key


def _selections(instrument: MarketKey) -> tuple[ExportSelection, ...]:
    return (
        CandleExportSelection(ExportDataType.CANDLES, instrument, 60),
        StatisticsExportSelection(
            ExportDataType.MARKET_STATISTICS,
            instrument,
            DurationCode.PT1M,
            1,
        ),
        FundingExportSelection(ExportDataType.FUNDING, instrument),
        OpenInterestExportSelection(ExportDataType.OPEN_INTEREST, instrument, 60),
        OpenInterestExportSelection(ExportDataType.OPEN_INTEREST, instrument, 300),
    )


def _capabilities(settings: TrainingProfileSettings) -> ExportCapabilities:
    return ExportCapabilities(
        settings.export_candle_intervals_seconds,
        settings.query_open_interest_resolutions_seconds,
        settings.query_statistics_durations,
        settings.query_statistics_schema_versions,
        settings.export_max_selections,
    )


def _policy_snapshot(policy: StaticPolicy) -> StaticPolicySnapshot:
    return StaticPolicySnapshot(
        _seconds(policy.candle_delay),
        _seconds(policy.funding_delay),
        _seconds(policy.open_interest_delay),
        _seconds(policy.statistics_delay),
        _seconds(policy.daily_archive_grace),
        _seconds(policy.monthly_archive_grace),
    )


def _seconds(value: timedelta) -> int:
    seconds = value.total_seconds()
    if not seconds.is_integer() or seconds < 0:
        raise ValidationError({"reason": "export_profile_policy_invalid"})
    return int(seconds)


def _timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")
