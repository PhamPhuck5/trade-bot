from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.datasets.shards import plan_decision_shards


def test_canonical_preparation_config_pins_phase_three_five_contract() -> None:
    config = DatasetPreparationConfig.canonical()

    assert config.target_symbols == ("BTCUSDT",)
    assert config.context_symbols == ("ETHUSDT", "SOLUSDT")
    assert config.labels.horizons_minutes == (5, 15, 60)
    assert config.maximum_feature_lookback_minutes == 60
    assert config.effective_lookahead_minutes == 61
    assert config.max_dataset_bytes == 26_843_545_600


def test_monthly_shards_have_exact_derived_overlap_and_no_decision_overlap() -> None:
    config = DatasetPreparationConfig.canonical()
    source_start = datetime(2025, 1, 15, tzinfo=UTC)
    source_end = datetime(2025, 3, 10, tzinfo=UTC)

    shards = plan_decision_shards(config, source_start, source_end)

    assert [(item.decision_start, item.decision_end) for item in shards] == [
        (
            source_start + timedelta(minutes=60),
            datetime(2025, 2, 1, tzinfo=UTC),
        ),
        (
            datetime(2025, 2, 1, tzinfo=UTC),
            datetime(2025, 3, 1, tzinfo=UTC),
        ),
        (
            datetime(2025, 3, 1, tzinfo=UTC),
            source_end - timedelta(minutes=61),
        ),
    ]
    assert all(
        item.load_start == item.decision_start - timedelta(minutes=60)
        and item.load_end == item.decision_end + timedelta(minutes=61)
        for item in shards
    )
    assert all(
        left.decision_end == right.decision_start
        for left, right in zip(shards, shards[1:], strict=False)
    )


def test_partial_source_bounds_are_aligned_to_complete_utc_minutes() -> None:
    config = DatasetPreparationConfig.canonical()
    source_start = datetime(2025, 1, 1, 0, 0, 30, tzinfo=UTC)
    source_end = datetime(2025, 1, 2, 0, 0, 45, tzinfo=UTC)

    shards = plan_decision_shards(config, source_start, source_end)

    assert shards[0].decision_start == datetime(2025, 1, 1, 1, 1, tzinfo=UTC)
    assert shards[-1].decision_end == datetime(2025, 1, 1, 22, 59, tzinfo=UTC)


def test_explicit_decision_bounds_are_respected() -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    end = datetime(2025, 1, 3, tzinfo=UTC)
    config = DatasetPreparationConfig.canonical().model_copy(
        update={"decision_start": start, "decision_end": end}
    )

    shards = plan_decision_shards(
        config,
        datetime(2025, 1, 1, tzinfo=UTC),
        datetime(2025, 1, 5, tzinfo=UTC),
    )

    assert shards[0].decision_start == start
    assert shards[-1].decision_end == end


@pytest.mark.parametrize(
    ("source_start", "source_end"),
    [
        (
            datetime(2025, 1, 1, tzinfo=UTC),
            datetime(2025, 1, 1, 2, 1, tzinfo=UTC),
        ),
        (
            datetime(2025, 1, 2, tzinfo=UTC),
            datetime(2025, 1, 1, tzinfo=UTC),
        ),
    ],
)
def test_source_range_must_contain_feature_and_outcome_boundaries(
    source_start: datetime,
    source_end: datetime,
) -> None:
    with pytest.raises(ValueError, match="dataset_source_range_too_short"):
        plan_decision_shards(DatasetPreparationConfig.canonical(), source_start, source_end)


def test_physical_batch_rows_do_not_change_logical_shard_plan() -> None:
    source_start = datetime(2025, 1, 1, tzinfo=UTC)
    source_end = datetime(2025, 4, 1, tzinfo=UTC)
    small = DatasetPreparationConfig.canonical().model_copy(update={"source_batch_rows": 1})
    large = DatasetPreparationConfig.canonical().model_copy(update={"source_batch_rows": 250_000})

    assert plan_decision_shards(small, source_start, source_end) == plan_decision_shards(
        large, source_start, source_end
    )
