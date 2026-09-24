from datetime import UTC, datetime, timedelta

import pytest

from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.splits import FoldWindow, materialize_fold
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.phase3 import BTC, bars, observed_variant


def examples(start: datetime):
    features = tuple(
        observed_variant(start + timedelta(minutes=i)) for i in range(90)
    )
    result = DatasetBuilder(
        LabelConfig(horizons_minutes=(5, 15)),
        CostModelConfig(),
    ).build(
        features,
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 106))},
    )
    return result.examples


def test_fold_requires_gap_derived_from_largest_horizon() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(5, 15))
    window = FoldWindow(
        train_start=start,
        train_end=start + timedelta(minutes=30),
        validation_start=start + timedelta(minutes=45),
        validation_end=start + timedelta(minutes=75),
    )
    with pytest.raises(
        ValueError,
        match="fold_gap_shorter_than_effective_lookahead",
    ):
        materialize_fold(examples(start), window, config)


def test_fold_purges_overlapping_labels_and_reports_embargo_end() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(5, 15))
    window = FoldWindow(
        train_start=start,
        train_end=start + timedelta(minutes=30),
        validation_start=start + timedelta(minutes=46),
        validation_end=start + timedelta(minutes=76),
    )

    fold = materialize_fold(examples(start), window, config)

    assert all(row.targets.label_end_time <= window.train_end for row in fold.train)
    assert all(
        row.feature.as_of + timedelta(minutes=16) <= window.train_end
        for row in fold.train
    )
    assert all(
        window.validation_start <= row.feature.as_of < window.validation_end
        for row in fold.validation
    )
    assert fold.effective_lookahead_minutes == 16
    assert fold.embargo_end == window.validation_end + timedelta(minutes=16)
    assert fold.purged_count > 0
    assert {row.base_example_id for row in fold.train}.isdisjoint(
        {row.base_example_id for row in fold.validation}
    )


def test_larger_horizon_increases_required_boundary() -> None:
    assert LabelConfig(horizons_minutes=(5, 15)).effective_lookahead_minutes == 16
    assert LabelConfig(horizons_minutes=(5, 60)).effective_lookahead_minutes == 61


def test_fold_rejects_rows_outside_the_supplied_label_config() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    result = DatasetBuilder(
        LabelConfig(horizons_minutes=(60,)),
        CostModelConfig(),
    ).build(
        (observed_variant(start + timedelta(minutes=20)),),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 82))},
    )
    window = FoldWindow(
        train_start=start,
        train_end=start + timedelta(minutes=30),
        validation_start=start + timedelta(minutes=36),
        validation_end=start + timedelta(minutes=100),
    )

    with pytest.raises(ValueError, match="dataset_label_config_mismatch"):
        materialize_fold(
            result.examples,
            window,
            LabelConfig(horizons_minutes=(5,)),
        )


def test_fold_purges_a_row_whose_actual_label_end_crosses_the_boundary() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(5,))
    result = DatasetBuilder(config, CostModelConfig()).build(
        (observed_variant(start + timedelta(minutes=20)),),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 41))},
    )
    row = result.examples[0]
    late_target = row.targets.model_copy(
        update={"label_end_time": start + timedelta(minutes=40)}
    )
    window = FoldWindow(
        train_start=start,
        train_end=start + timedelta(minutes=30),
        validation_start=start + timedelta(minutes=36),
        validation_end=start + timedelta(minutes=60),
    )

    fold = materialize_fold(
        (row.model_copy(update={"targets": late_target}),),
        window,
        config,
    )

    assert fold.train == ()
    assert fold.purged_count == 1
