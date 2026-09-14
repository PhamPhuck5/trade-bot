from datetime import datetime

import pytest

from historian.domain.statistics import Bucket, DurationCode, bucket_for, child_buckets
from historian.statistics.retention import StatisticsRetentionPolicy


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


@pytest.mark.parametrize(
    ("duration", "instant", "start", "end"),
    [
        (
            DurationCode.PT1M,
            "2026-02-03T04:05:59Z",
            "2026-02-03T04:05:00Z",
            "2026-02-03T04:06:00Z",
        ),
        (
            DurationCode.PT1H,
            "2026-02-03T04:59:59Z",
            "2026-02-03T04:00:00Z",
            "2026-02-03T05:00:00Z",
        ),
        (
            DurationCode.P1D,
            "2026-02-03T23:59:59Z",
            "2026-02-03T00:00:00Z",
            "2026-02-04T00:00:00Z",
        ),
        (
            DurationCode.P1W,
            "2026-09-09T12:00:00Z",
            "2026-09-07T00:00:00Z",
            "2026-09-14T00:00:00Z",
        ),
        (
            DurationCode.P1M,
            "2024-02-14T00:00:00Z",
            "2024-02-01T00:00:00Z",
            "2024-03-01T00:00:00Z",
        ),
        (
            DurationCode.P1Y,
            "2024-12-31T23:59:59Z",
            "2024-01-01T00:00:00Z",
            "2025-01-01T00:00:00Z",
        ),
    ],
)
def test_bucket_alignment(duration: DurationCode, instant: str, start: str, end: str) -> None:
    assert bucket_for(duration, utc(instant)) == Bucket(duration, utc(start), utc(end))


def test_bucket_alignment_normalizes_aware_timestamps_to_utc() -> None:
    assert bucket_for(DurationCode.PT1H, datetime.fromisoformat("2026-02-03T11:59:00+07:00")) == (
        Bucket(DurationCode.PT1H, utc("2026-02-03T04:00:00Z"), utc("2026-02-03T05:00:00Z"))
    )


def test_bucket_alignment_rejects_naive_timestamps() -> None:
    with pytest.raises(ValueError, match="timestamp_must_be_timezone_aware"):
        bucket_for(DurationCode.PT1M, datetime(2026, 2, 3))


@pytest.mark.parametrize(
    ("parent", "child_duration", "child_count"),
    [
        (
            Bucket(DurationCode.PT1H, utc("2026-01-01T00:00:00Z"), utc("2026-01-01T01:00:00Z")),
            DurationCode.PT1M,
            60,
        ),
        (
            Bucket(DurationCode.P1D, utc("2026-01-01T00:00:00Z"), utc("2026-01-02T00:00:00Z")),
            DurationCode.PT1H,
            24,
        ),
        (
            Bucket(DurationCode.P1W, utc("2026-09-07T00:00:00Z"), utc("2026-09-14T00:00:00Z")),
            DurationCode.P1D,
            7,
        ),
        (
            Bucket(DurationCode.P1M, utc("2024-02-01T00:00:00Z"), utc("2024-03-01T00:00:00Z")),
            DurationCode.P1D,
            29,
        ),
        (
            Bucket(DurationCode.P1Y, utc("2024-01-01T00:00:00Z"), utc("2025-01-01T00:00:00Z")),
            DurationCode.P1D,
            366,
        ),
    ],
)
def test_child_buckets_exactly_cover_parent(
    parent: Bucket, child_duration: DurationCode, child_count: int
) -> None:
    children = list(child_buckets(parent))

    assert len(children) == child_count
    assert {child.duration for child in children} == {child_duration}
    assert children[0].start == parent.start
    assert children[-1].end == parent.end
    assert all(left.end == right.start for left, right in zip(children, children[1:], strict=False))


def test_statistics_retention_defaults_to_all_null_durations() -> None:
    policy = StatisticsRetentionPolicy()

    assert policy.days == {duration: None for duration in DurationCode}
    policy.validate()


def test_production_statistics_retention_policy_is_valid() -> None:
    policy = StatisticsRetentionPolicy(
        days={
            DurationCode.PT1M: 90,
            DurationCode.PT1H: 730,
            DurationCode.P1D: None,
            DurationCode.P1W: None,
            DurationCode.P1M: None,
            DurationCode.P1Y: None,
        }
    )

    policy.validate()


@pytest.mark.parametrize("ttl", [0, -1])
def test_statistics_retention_rejects_non_positive_ttl(ttl: int) -> None:
    policy = StatisticsRetentionPolicy(
        days={duration: ttl if duration is DurationCode.PT1M else None for duration in DurationCode}
    )

    with pytest.raises(ValueError, match="statistics_retention_ttl_must_be_positive"):
        policy.validate()


def test_statistics_retention_rejects_missing_duration() -> None:
    days = {duration: None for duration in DurationCode}
    del days[DurationCode.P1Y]

    with pytest.raises(ValueError, match="statistics_retention_duration_keys"):
        StatisticsRetentionPolicy(days=days).validate()


def test_statistics_retention_rejects_unknown_duration() -> None:
    days: dict[object, int | None] = {duration: None for duration in DurationCode}
    days["P2Y"] = None

    with pytest.raises(ValueError, match="statistics_retention_duration_keys"):
        StatisticsRetentionPolicy(days=days).validate()  # type: ignore[arg-type]


def test_parent_must_outlive_child() -> None:
    policy = StatisticsRetentionPolicy(
        days={
            DurationCode.PT1M: 90,
            DurationCode.PT1H: 30,
            DurationCode.P1D: None,
            DurationCode.P1W: None,
            DurationCode.P1M: None,
            DurationCode.P1Y: None,
        }
    )

    with pytest.raises(ValueError, match="statistics_retention_parent_too_short"):
        policy.validate()


def test_finite_parent_cannot_replace_unlimited_child_retention() -> None:
    policy = StatisticsRetentionPolicy(
        days={
            DurationCode.PT1M: None,
            DurationCode.PT1H: 730,
            DurationCode.P1D: None,
            DurationCode.P1W: None,
            DurationCode.P1M: None,
            DurationCode.P1Y: None,
        }
    )

    with pytest.raises(ValueError, match="statistics_retention_parent_too_short"):
        policy.validate()
