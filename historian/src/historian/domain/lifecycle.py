"""Lifecycle policy values shared by configuration and export services."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum


class RuntimeProfile(StrEnum):
    """Versioned process composition profiles."""

    NORMAL = "normal"
    TRAINING_V1 = "training_v1"


class DataLifecycleState(StrEnum):
    PROVISIONAL = "provisional"
    STATIC = "static"


@dataclass(frozen=True, slots=True)
class StaticPolicy:
    """Durations used to decide when source data is no longer routinely recomputed."""

    candle_delay: timedelta
    funding_delay: timedelta
    open_interest_delay: timedelta
    statistics_delay: timedelta
    daily_archive_grace: timedelta
    monthly_archive_grace: timedelta


@dataclass(frozen=True, slots=True)
class SelectionStaticCutoff:
    selection_key: str
    static_end: datetime
    constrains_common_end: bool
    state: DataLifecycleState


@dataclass(frozen=True, slots=True)
class StaticCutoffSnapshot:
    evaluation_time: datetime
    common_static_end: datetime
    by_selection: tuple[SelectionStaticCutoff, ...]
