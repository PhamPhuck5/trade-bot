from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

import pytest

from historian.domain.errors import RangeNotRetainedError
from historian.domain.market import FeedType
from historian.domain.query import GapStatus, QueryCoverageState, QueryGap, TimeRange
from historian.services.coverage import apply_retention, summarize_coverage


def _time(day: int) -> datetime:
    return datetime(2026, 9, day, tzinfo=UTC)


def _gap(*, status: GapStatus, reason: str = "sequence_gap") -> QueryGap:
    return QueryGap(
        gap_id=UUID(int=1),
        feed_type=FeedType.AGG_TRADE,
        start=_time(1),
        end=_time(2),
        first_sequence=1,
        last_sequence=2,
        status=status,
        reason=reason,
    )


@pytest.mark.parametrize("boundary", [None, _time(1)])
def test_retention_at_or_before_start_keeps_original_range(boundary: datetime | None) -> None:
    requested = TimeRange(_time(1), _time(3))

    result = apply_retention(
        requested,
        boundary,
        feed_type=FeedType.AGG_TRADE,
        reason="raw_trade_eol",
    )

    assert result.requested == requested
    assert result.effective == requested
    assert result.retained_from == boundary
    assert result.synthetic_gaps == ()


def test_partial_retention_returns_suffix_and_synthetic_gap() -> None:
    requested = TimeRange(_time(1), _time(3))

    result = apply_retention(
        requested,
        _time(2),
        feed_type=FeedType.AGG_TRADE,
        reason="raw_trade_eol",
    )

    assert result.requested == requested
    assert result.effective == TimeRange(_time(2), _time(3))
    assert result.synthetic_gaps == (
        QueryGap(
            gap_id=None,
            feed_type=FeedType.AGG_TRADE,
            start=_time(1),
            end=_time(2),
            first_sequence=None,
            last_sequence=None,
            status="synthetic",
            reason="raw_trade_eol",
        ),
    )


def test_statistics_retention_uses_public_statistics_feed_name() -> None:
    result = apply_retention(
        TimeRange(_time(1), _time(3)),
        _time(2),
        feed_type="market_statistics",
        reason="statistics_eol",
    )

    assert result.synthetic_gaps[0].feed_type == "market_statistics"
    assert result.synthetic_gaps[0].reason == "statistics_eol"


@pytest.mark.parametrize("boundary", [_time(3), datetime(2026, 9, 4, tzinfo=UTC)])
def test_fully_expired_retention_raises(boundary: datetime) -> None:
    with pytest.raises(RangeNotRetainedError, match="range_not_retained"):
        apply_retention(
            TimeRange(_time(1), _time(3)),
            boundary,
            feed_type=FeedType.AGG_TRADE,
            reason="raw_trade_eol",
        )


def test_coverage_precedence_deduplicates_reasons_and_ignores_resolved_gaps() -> None:
    effective = apply_retention(
        TimeRange(_time(1), _time(3)),
        None,
        feed_type=FeedType.AGG_TRADE,
        reason="raw_trade_eol",
    )
    complete = summarize_coverage(
        effective_range=effective,
        durable_gaps=(_gap(status=GapStatus.RESOLVED),),
        provider_reason_codes=(),
    )
    unknown = summarize_coverage(
        effective_range=effective,
        durable_gaps=(),
        provider_reason_codes=("coverage_unknown", "coverage_unknown"),
    )
    partial = summarize_coverage(
        effective_range=effective,
        durable_gaps=(_gap(status=GapStatus.FAILED),),
        provider_reason_codes=("bootstrap_in_progress",),
    )
    unavailable = summarize_coverage(
        effective_range=effective,
        durable_gaps=(_gap(status=GapStatus.FAILED),),
        provider_reason_codes=("feed_not_configured", "bootstrap_in_progress"),
    )

    assert complete.state is QueryCoverageState.COMPLETE
    assert complete.reason_codes == ()
    assert unknown.state is QueryCoverageState.UNKNOWN
    assert unknown.reason_codes == ("coverage_unknown",)
    assert partial.state is QueryCoverageState.PARTIAL
    assert partial.reason_codes == ("bootstrap_in_progress", "sequence_gap")
    assert unavailable.state is QueryCoverageState.UNAVAILABLE
