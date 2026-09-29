"""Lifecycle policy values shared by configuration and export services."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum


class RuntimeProfile(StrEnum):
    """Versioned process composition profiles."""

    NORMAL = "normal"
    TRAINING_V1 = "training_v1"


@dataclass(frozen=True, slots=True)
class StaticPolicy:
    """Durations used to decide when source data is no longer routinely recomputed."""

    candle_delay: timedelta
    funding_delay: timedelta
    open_interest_delay: timedelta
    statistics_delay: timedelta
    daily_archive_grace: timedelta
    monthly_archive_grace: timedelta
