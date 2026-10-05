from datetime import UTC, datetime, timedelta

import pytest

from .conftest import module
from .support import START, row_at, write_dataset


def calendar_ref(tmp_path):
    return module("dataset").verify_dataset(
        write_dataset(
            tmp_path / "data",
            [
                row_at(START, horizon_minutes=60),
                row_at(datetime(2026, 9, 4, 15, 31, tzinfo=UTC), horizon_minutes=60),
            ],
        )
    )


def test_2026_protocol_has_nine_calendar_folds(tmp_path, config_data):
    api = module("folds")
    config = module().ExperimentConfig.model_validate(config_data)
    folds = api.plan_folds(calendar_ref(tmp_path), config.folds)
    assert len(folds) == 9
    assert folds[0].validation_start == datetime(2026, 4, 1, 2, 1, tzinfo=UTC)
    assert folds[-1].validation_start == datetime(2026, 7, 22, 2, 1, tzinfo=UTC)
    assert all(f.validation_start - f.train_end == timedelta(minutes=61) for f in folds)


def test_label_ends_and_sixty_one_minute_gap_do_not_cross_boundaries(tmp_path, config_data):
    api = module("folds")
    cfg = module().ExperimentConfig.model_validate(config_data)
    fold = api.plan_folds(calendar_ref(tmp_path / "calendar"), cfg.folds)[0]
    rows = [
        row_at(START, horizon_minutes=60),
        row_at(fold.train_end - timedelta(minutes=30), horizon_minutes=60),
        row_at(fold.validation_start, horizon_minutes=60),
        row_at(fold.validation_end - timedelta(minutes=30), horizon_minutes=60),
    ]
    ref = module("dataset").verify_dataset(write_dataset(tmp_path / "rows", rows))
    reader = module("dataset").DevelopmentReader(ref, cfg.folds.locked_oos_start)
    data = api.read_fold(reader, fold, tuple(rows[0]))
    assert data.train.num_rows == 1
    assert data.validation.num_rows == 1
    assert data.purged_count == 1
    assert data.embargo_end == fold.validation_end + timedelta(minutes=61)


def test_variants_share_fold_and_validation_oof_is_unique(tmp_path, config_data):
    api = module("folds")
    cfg = module().ExperimentConfig.model_validate(config_data)
    folds = api.plan_folds(calendar_ref(tmp_path), cfg.folds)
    assert all(
        a.validation_end <= b.validation_start for a, b in zip(folds, folds[1:], strict=False)
    )
    assert len({f.fold_id for f in folds}) == 9


def test_expanding_train_reuse_is_not_false_leakage(tmp_path, config_data):
    api = module("folds")
    cfg = module().ExperimentConfig.model_validate(config_data)
    folds = api.plan_folds(calendar_ref(tmp_path), cfg.folds)
    assert folds[0].train_start == folds[1].train_start == START
    assert folds[1].train_end > folds[0].validation_start


def test_insufficient_calendar_folds_is_explicit(tmp_path, config_data):
    api = module("folds")
    cfg = module().ExperimentConfig.model_validate(config_data)
    ref = module("dataset").verify_dataset(write_dataset(tmp_path / "data", [row_at(START)]))
    with pytest.raises(ValueError, match="DATASET_MANIFEST_MISMATCH"):
        api.plan_folds(ref, cfg.folds)


def test_label_ending_exactly_at_train_boundary_is_kept(tmp_path, config_data):
    api = module("folds")
    cfg = module().ExperimentConfig.model_validate(config_data)
    fold = api.plan_folds(calendar_ref(tmp_path / "calendar"), cfg.folds)[0]
    time = fold.train_end - timedelta(minutes=61)
    rows = [row_at(time, horizon_minutes=60)]
    ref = module("dataset").verify_dataset(write_dataset(tmp_path / "rows", rows))
    reader = module("dataset").DevelopmentReader(ref, cfg.folds.locked_oos_start)
    assert api.read_fold(reader, fold, tuple(rows[0])).train.num_rows == 1


def test_prior_validation_embargo_is_removed_from_later_training(tmp_path, config_data):
    api = module("folds")
    cfg = module().ExperimentConfig.model_validate(config_data)
    folds = api.plan_folds(calendar_ref(tmp_path / "calendar"), cfg.folds)
    time = folds[0].validation_end + timedelta(minutes=30)
    rows = [row_at(START, horizon_minutes=60), row_at(time, horizon_minutes=60)]
    ref = module("dataset").verify_dataset(write_dataset(tmp_path / "rows", rows))
    reader = module("dataset").DevelopmentReader(ref, cfg.folds.locked_oos_start)
    assert api.read_fold(reader, folds[2], tuple(rows[0])).train["decision_time"].to_pylist() == [
        START
    ]
