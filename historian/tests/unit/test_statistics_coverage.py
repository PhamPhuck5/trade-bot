from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from historian.domain.statistics import (
    AsOfAvailability,
    Bucket,
    CandleFeatures,
    CoverageState,
    DurationCode,
    FundingFeatures,
    NamespaceCoverage,
    NamespaceWrite,
)
from historian.repositories.statistics import StatisticsRepository
from historian.statistics.coverage import encode_coverage, encode_feature_value
from historian.statistics.dirty import (
    StatisticsDirtyRange,
    add_dirty_range,
    clear_dirty_through,
    read_dirty_ranges,
)


def _coverage(
    state: CoverageState = CoverageState.COMPLETE,
    *,
    terminal: bool = True,
) -> NamespaceCoverage:
    return NamespaceCoverage(
        state=state,
        terminal=terminal,
        expected_count=2,
        observed_count=2,
        raw_input_count=3,
        gap_ids=("gap-b", "gap-a", "gap-b"),
        sources=("rest", "archive", "rest"),
        native_resolutions_seconds=(300, 60, 300),
        field_availability={"last_rate": True, "first_rate": False},
        reason_codes=("reason-b", "reason-a", "reason-b"),
    )


def test_coverage_encoding_sorts_and_deduplicates_tuple_fields() -> None:
    assert encode_coverage(_coverage()) == {
        "state": "complete",
        "terminal": True,
        "expected_count": 2,
        "observed_count": 2,
        "raw_input_count": 3,
        "gap_ids": ["gap-a", "gap-b"],
        "sources": ["archive", "rest"],
        "native_resolutions_seconds": [60, 300],
        "field_availability": {"first_rate": False, "last_rate": True},
        "reason_codes": ["reason-a", "reason-b"],
    }


@pytest.mark.parametrize(
    ("state", "terminal"),
    [
        (CoverageState.COMPLETE, True),
        (CoverageState.SPARSE, True),
        (CoverageState.UNAVAILABLE, True),
        (CoverageState.PROVISIONAL, False),
        (CoverageState.PARTIAL, False),
    ],
)
def test_coverage_accepts_each_supported_terminal_classification(
    state: CoverageState, terminal: bool
) -> None:
    encoded = encode_coverage(_coverage(state, terminal=terminal))

    assert encoded["state"] == state.value
    assert encoded["terminal"] is terminal


@pytest.mark.parametrize(
    ("coverage", "error_code"),
    [
        (replace(_coverage(), expected_count=-1), "coverage_count_negative"),
        (replace(_coverage(), observed_count=-1), "coverage_count_negative"),
        (replace(_coverage(), raw_input_count=-1), "coverage_count_negative"),
        (
            replace(_coverage(), observed_count=4),
            "coverage_selected_exceeds_input",
        ),
        (
            _coverage(CoverageState.COMPLETE, terminal=False),
            "coverage_terminal_state_invalid",
        ),
        (
            _coverage(CoverageState.UNAVAILABLE, terminal=False),
            "coverage_terminal_state_invalid",
        ),
        (
            _coverage(CoverageState.PROVISIONAL, terminal=True),
            "coverage_terminal_state_invalid",
        ),
        (
            _coverage(CoverageState.PARTIAL, terminal=True),
            "coverage_terminal_state_invalid",
        ),
    ],
)
def test_coverage_encoding_rejects_invalid_counts_and_terminal_state(
    coverage: NamespaceCoverage,
    error_code: str,
) -> None:
    with pytest.raises(ValueError, match=f"^{error_code}$"):
        encode_coverage(coverage)


def test_feature_encoding_uses_exact_decimal_and_utc_strings() -> None:
    observed = datetime(2026, 1, 1, 0, 0, 30, 123456, tzinfo=UTC)
    features = FundingFeatures(
        count=1,
        first_rate=Decimal("0.0100"),
        first_time=observed,
        last_rate=Decimal("0.0100"),
        last_time=observed,
        min_rate=Decimal("0.0100"),
        max_rate=Decimal("0.0100"),
        mean_rate=Decimal("0.0100"),
        sum_rate=Decimal("0.0100"),
        last_rate_asof_end=Decimal("0.0100"),
        last_time_asof_end=observed,
        age_seconds=30,
        availability=AsOfAvailability.OBSERVED,
    )

    encoded = encode_feature_value(features)

    assert encoded["first_rate"] == "0.01"
    assert encoded["sum_rate"] == "0.01"
    assert encoded["first_time"] == "2026-01-01T00:00:30.123456Z"
    assert encoded["last_time_asof_end"] == "2026-01-01T00:00:30.123456Z"
    assert encoded["availability"] == "observed"
    assert type(encoded["availability"]) is str


def test_feature_encoding_rejects_naive_timestamps() -> None:
    features = FundingFeatures(
        count=0,
        first_rate=None,
        first_time=None,
        last_rate=None,
        last_time=None,
        min_rate=None,
        max_rate=None,
        mean_rate=None,
        sum_rate=Decimal(0),
        last_rate_asof_end=Decimal("0.01"),
        last_time_asof_end=datetime(2026, 1, 1),
        age_seconds=1,
        availability=AsOfAvailability.CARRIED,
    )

    with pytest.raises(ValueError, match="^timestamp_must_be_utc$"):
        encode_feature_value(features)


@pytest.mark.parametrize(
    ("changes", "error_code"),
    [
        ({"first_rate": "0.0100"}, "invalid_statistics_feature_value"),
        ({"first_time": "2026-01-01T00:00:00Z"}, "timestamp_must_be_utc"),
        ({"availability": "observed"}, "invalid_statistics_feature_value"),
        ({"availability": None}, "invalid_statistics_feature_value"),
    ],
)
def test_feature_encoding_rejects_runtime_invalid_field_types(
    changes: dict[str, object], error_code: str
) -> None:
    observed = datetime(2026, 1, 1, tzinfo=UTC)
    features = FundingFeatures(
        count=1,
        first_rate=Decimal("0.01"),
        first_time=observed,
        last_rate=Decimal("0.01"),
        last_time=observed,
        min_rate=Decimal("0.01"),
        max_rate=Decimal("0.01"),
        mean_rate=Decimal("0.01"),
        sum_rate=Decimal("0.01"),
        last_rate_asof_end=Decimal("0.01"),
        last_time_asof_end=observed,
        age_seconds=0,
        availability=AsOfAvailability.OBSERVED,
    )

    with pytest.raises(ValueError, match=f"^{error_code}$"):
        encode_feature_value(replace(features, **changes))


def test_coverage_encoding_rejects_integer_terminal_flag() -> None:
    with pytest.raises(ValueError, match="^coverage_terminal_state_invalid$"):
        encode_coverage(replace(_coverage(), terminal=1))


@pytest.mark.asyncio
@pytest.mark.parametrize("offset_seconds", [-1, 61])
async def test_generic_write_rejects_source_cutoff_outside_bucket_before_sql(
    offset_seconds: int,
) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bucket = Bucket(DurationCode.PT1M, start, start + timedelta(minutes=1))
    write = NamespaceWrite(
        instrument_id=1,
        namespace="candles",
        bucket=bucket,
        feature_schema_version=1,
        source_cutoff=start + timedelta(seconds=offset_seconds),
        features=CandleFeatures(
            open=Decimal("1"),
            high=Decimal("1"),
            low=Decimal("1"),
            close=Decimal("1"),
            base_volume=Decimal("1"),
            quote_volume=Decimal("1"),
            trade_count=1,
            taker_buy_base_volume=Decimal("1"),
            taker_buy_quote_volume=Decimal("1"),
            observed_candles=1,
            expected_candles=1,
        ),
        coverage=_coverage(),
    )

    with pytest.raises(ValueError, match="^source_cutoff_outside_bucket$"):
        await StatisticsRepository().replace_namespace(
            None,  # type: ignore[arg-type]
            write,
            required_namespaces=frozenset({"candles"}),
        )


def test_dirty_ranges_coalesce_and_clear_only_committed_prefix() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    checkpoint = add_dirty_range({}, start, start + timedelta(minutes=2))
    checkpoint = add_dirty_range(
        checkpoint,
        start + timedelta(minutes=2),
        start + timedelta(minutes=4),
    )
    checkpoint = clear_dirty_through(checkpoint, start + timedelta(minutes=3))

    assert read_dirty_ranges(checkpoint) == (
        StatisticsDirtyRange(
            start + timedelta(minutes=3),
            start + timedelta(minutes=4),
        ),
    )
    assert checkpoint["statistics_dirty_v1"] == [
        {
            "start": "2026-01-01T00:03:00Z",
            "end": "2026-01-01T00:04:00Z",
        }
    ]


def test_dirty_ranges_sort_overlap_and_preserve_checkpoint_siblings() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    checkpoint: dict[str, object] = {"cursor": {"page": 7}}
    checkpoint = add_dirty_range(
        checkpoint,
        start + timedelta(minutes=10),
        start + timedelta(minutes=12),
    )
    checkpoint = add_dirty_range(
        checkpoint,
        start + timedelta(minutes=9),
        start + timedelta(minutes=11),
    )

    assert checkpoint["cursor"] == {"page": 7}
    assert read_dirty_ranges(checkpoint) == (
        StatisticsDirtyRange(
            start + timedelta(minutes=9),
            start + timedelta(minutes=12),
        ),
    )


def test_dirty_ranges_fall_back_to_envelope_above_limit() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    checkpoint: dict[str, object] = {}
    for offset in range(33):
        item_start = start + timedelta(minutes=offset * 2)
        checkpoint = add_dirty_range(
            checkpoint,
            item_start,
            item_start + timedelta(minutes=1),
        )

    assert read_dirty_ranges(checkpoint) == (
        StatisticsDirtyRange(start, start + timedelta(minutes=65)),
    )


@pytest.mark.parametrize(
    "payload",
    [
        None,
        "not-a-list",
        [{}],
        [{"start": "2026-01-01T00:00:00Z", "end": "bad"}],
        [
            {
                "start": "2026-01-01T00:01:00Z",
                "end": "2026-01-01T00:00:00Z",
            }
        ],
        [
            {
                "start": "2026-01-01T00:00:00Z",
                "end": "2026-01-01T00:01:00Z",
                "version": 2,
            }
        ],
    ],
)
def test_dirty_codec_rejects_malformed_payload(payload: object) -> None:
    with pytest.raises(ValueError, match="^checkpoint_statistics_dirty_invalid$"):
        read_dirty_ranges({"statistics_dirty_v1": payload})


def test_dirty_codec_rejects_naive_or_empty_ranges() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="^checkpoint_statistics_dirty_invalid$"):
        add_dirty_range({}, start.replace(tzinfo=None), start + timedelta(minutes=1))
    with pytest.raises(ValueError, match="^checkpoint_statistics_dirty_invalid$"):
        add_dirty_range({}, start, start)
