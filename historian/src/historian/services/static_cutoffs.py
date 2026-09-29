"""Resolve one frozen static-cutoff snapshot for explicit export selections."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol, assert_never

from historian.domain.errors import RangeNotFinalizedError, ValidationError
from historian.domain.exports import (
    CandleExportSelection,
    ExportSelection,
    FundingExportSelection,
    OpenInterestExportSelection,
    StatisticsExportSelection,
)
from historian.domain.lifecycle import (
    DataLifecycleState,
    SelectionStaticCutoff,
    StaticCutoffSnapshot,
    StaticPolicy,
)


class StaticCutoffReader(Protocol):
    async def latest_closed_candle_end(
        self,
        selection: CandleExportSelection,
        cutoff: datetime,
    ) -> datetime | None: ...

    async def latest_final_statistics_end(
        self,
        selection: StatisticsExportSelection,
        cutoff: datetime,
    ) -> datetime | None: ...


class StaticCutoffService:
    def __init__(
        self,
        repository: StaticCutoffReader,
        policy: StaticPolicy,
        *,
        clock: Callable[[], datetime],
    ) -> None:
        self._repository = repository
        self._policy = policy
        self._clock = clock

    async def resolve(
        self,
        selections: tuple[ExportSelection, ...],
        *,
        evaluation_time: datetime | None = None,
        requested_end: datetime | None = None,
    ) -> StaticCutoffSnapshot:
        evaluation = _utc(self._clock() if evaluation_time is None else evaluation_time)
        entries = [await self._resolve_selection(selection, evaluation) for selection in selections]
        constraining = [item.static_end for item in entries if item.constrains_common_end]
        if not constraining:
            raise RangeNotFinalizedError({"reason": "static_cutoff_unavailable"})
        common_end = min(constraining)
        if requested_end is not None:
            requested = _utc(requested_end)
            if requested > common_end:
                raise RangeNotFinalizedError(
                    {
                        "reason": "requested_end_after_common_static_cutoff",
                        "requested_end": _timestamp(requested),
                        "common_static_end": _timestamp(common_end),
                    }
                )
        return StaticCutoffSnapshot(
            evaluation,
            common_end,
            tuple(sorted(entries, key=lambda item: item.selection_key)),
        )

    async def _resolve_selection(
        self,
        selection: ExportSelection,
        evaluation: datetime,
    ) -> SelectionStaticCutoff:
        key = selection_key(selection)
        if isinstance(selection, CandleExportSelection):
            cutoff = _policy_cutoff(evaluation, self._policy.candle_delay)
            static_end = await self._repository.latest_closed_candle_end(selection, cutoff)
            return _required_entry(key, static_end)
        if isinstance(selection, StatisticsExportSelection):
            cutoff = _policy_cutoff(evaluation, self._policy.statistics_delay)
            static_end = await self._repository.latest_final_statistics_end(selection, cutoff)
            return _required_entry(key, static_end)
        if isinstance(selection, FundingExportSelection):
            return SelectionStaticCutoff(
                key,
                _policy_cutoff(evaluation, self._policy.funding_delay),
                False,
                DataLifecycleState.STATIC,
            )
        if isinstance(selection, OpenInterestExportSelection):
            return SelectionStaticCutoff(
                key,
                _policy_cutoff(evaluation, self._policy.open_interest_delay),
                False,
                DataLifecycleState.STATIC,
            )
        assert_never(selection)


def selection_key(selection: ExportSelection) -> str:
    instrument = selection.instrument
    prefix = (
        f"{selection.data_type.value}:{instrument.exchange}:"
        f"{instrument.market_type.value}:{instrument.symbol}"
    )
    if isinstance(selection, CandleExportSelection):
        return f"{prefix}:{selection.interval_seconds}"
    if isinstance(selection, StatisticsExportSelection):
        return f"{prefix}:{selection.duration_code.value}:{selection.feature_schema_version}"
    if isinstance(selection, OpenInterestExportSelection):
        return f"{prefix}:{selection.resolution_seconds}"
    if isinstance(selection, FundingExportSelection):
        return prefix
    assert_never(selection)


def _required_entry(key: str, static_end: datetime | None) -> SelectionStaticCutoff:
    if static_end is None:
        raise RangeNotFinalizedError({"reason": "static_cutoff_unavailable", "selection_key": key})
    return SelectionStaticCutoff(key, _utc(static_end), True, DataLifecycleState.STATIC)


def _policy_cutoff(evaluation: datetime, delay: timedelta) -> datetime:
    delayed = evaluation - delay
    return delayed.replace(second=0, microsecond=0)


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValidationError({"reason": "evaluation_time_timezone_required"})
    return value.astimezone(UTC)


def _timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")
