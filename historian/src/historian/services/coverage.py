"""Retention clipping and public range-level coverage semantics."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from historian.domain.errors import RangeNotRetainedError
from historian.domain.query import (
    CoverageSummary,
    GapStatus,
    PublicDataType,
    QueryCoverageState,
    QueryGap,
    TimeRange,
)


@dataclass(frozen=True, slots=True)
class EffectiveRange:
    requested: TimeRange
    effective: TimeRange
    retained_from: datetime | None
    synthetic_gaps: tuple[QueryGap, ...]


def apply_retention(
    time_range: TimeRange,
    retained_from: datetime | None,
    *,
    feed_type: PublicDataType,
    reason: Literal["raw_trade_eol", "statistics_eol"],
) -> EffectiveRange:
    """Apply an authoritative EOL boundary without changing the requested range."""

    if retained_from is None or retained_from <= time_range.start:
        return EffectiveRange(time_range, time_range, retained_from, ())
    if time_range.end <= retained_from:
        raise RangeNotRetainedError() from None
    effective = TimeRange(retained_from, time_range.end)
    gap = QueryGap(
        gap_id=None,
        feed_type=feed_type,
        start=time_range.start,
        end=retained_from,
        first_sequence=None,
        last_sequence=None,
        status="synthetic",
        reason=reason,
    )
    return EffectiveRange(time_range, effective, retained_from, (gap,))


def summarize_coverage(
    *,
    effective_range: EffectiveRange,
    durable_gaps: Sequence[QueryGap],
    provider_reason_codes: Sequence[str],
) -> CoverageSummary:
    """Summarize completeness with unavailable > partial > unknown > complete precedence."""

    active_gaps = tuple(gap for gap in durable_gaps if gap.status is not GapStatus.RESOLVED)
    reasons = tuple(
        sorted(
            {
                *(gap.reason for gap in effective_range.synthetic_gaps),
                *(gap.reason for gap in active_gaps),
                *provider_reason_codes,
            }
        )
    )
    if "feed_not_configured" in reasons:
        state = QueryCoverageState.UNAVAILABLE
    elif (
        effective_range.synthetic_gaps
        or active_gaps
        or any(
            reason
            in {
                "feed_not_current",
                "provider_history_unavailable",
                "bootstrap_in_progress",
                "archive_bootstrap_pending",
            }
            for reason in reasons
        )
    ):
        state = QueryCoverageState.PARTIAL
    elif reasons:
        state = QueryCoverageState.UNKNOWN
    else:
        state = QueryCoverageState.COMPLETE
    return CoverageSummary(state, reasons)
