from datetime import UTC, datetime, timedelta

import numpy as np
import pyarrow as pa
import pytest

from predict_engine.experiments.contracts import FoldSpec
from predict_engine.research_actions_v2.data import dataset_arrays, fold_arrays
from predict_engine.research_actions_v2.models import fit_predict, fit_risk


@pytest.mark.parametrize("family", ["ridge", "hgb", "lightgbm"])
def test_validation_targets_cannot_change_fit_or_calibration(family):
    start = datetime(2026, 1, 1, tzinfo=UTC)
    train_end = start + timedelta(days=30)
    validation_start = train_end + timedelta(minutes=61)
    validation_end = validation_start + timedelta(days=1)
    fold = FoldSpec(
        fold_id="example",
        train_start=start,
        train_end=train_end,
        validation_start=validation_start,
        validation_end=validation_end,
        embargo_end=validation_end + timedelta(minutes=61),
        effective_lookahead_minutes=61,
        prior_embargo_windows=(),
    )
    times = [start + timedelta(hours=i) for i in range(720)]
    times += [validation_start + timedelta(minutes=i) for i in range(20)]
    value = np.sin(np.arange(len(times)) / 10)
    value[::31] = np.nan
    ret = 0.01 * np.nan_to_num(value) + 0.003
    original = pa.table(
        {
            "decision_time": times,
            "anchor_time": times,
            "label_end_time": [time + timedelta(minutes=6) for time in times],
            "quality_tier": ["complete"] * len(times),
            "f__return_1m": value,
            "target_forward_return": ret,
            "target_realized_risk": abs(ret) + 0.001,
        }
    )
    poisoned = original.set_column(
        original.column_names.index("target_forward_return"),
        "target_forward_return",
        pa.array(np.r_[ret[:720], np.full(20, 1e4)]),
    )
    poisoned = poisoned.set_column(
        original.column_names.index("target_realized_risk"),
        "target_realized_risk",
        pa.array(np.r_[abs(ret[:720]) + 0.001, np.full(20, 1e4)]),
    )
    results = []
    for rows in (original, poisoned):
        data = fold_arrays(dataset_arrays(rows, ("f__return_1m",)), fold)
        risk = fit_risk(data.train, data.validation.features)
        results.append(fit_predict(family, data.train, data.validation.features, risk))
    original_result, poisoned_result = results
    assert original_result.metadata == poisoned_result.metadata
    np.testing.assert_array_equal(original_result.mean, poisoned_result.mean)
    np.testing.assert_array_equal(original_result.risk, poisoned_result.risk)
    assert np.ptp(original_result.mean) > 0.001
    if family == "lightgbm":
        assert original_result.lower is not None and original_result.upper is not None
        assert np.all(original_result.lower <= original_result.upper)


def test_ridge_imputation_and_scaling_fit_only_on_supplied_training_data():
    from predict_engine.research_actions_v2.models import fit_mean

    train = np.array([[1.0, np.nan], [2.0, 2.0], [np.nan, 3.0], [4.0, 4.0]])
    model = fit_mean("ridge", train, np.array([1.0, 2.0, 2.0, 4.0]))
    assert model.named_steps["imputer"].statistics_.tolist() == [2.0, 3.0]
    assert model.named_steps["scaler"].mean_.tolist() == [2.25, 3.0, 0.25, 0.25]
    before = model.predict([[np.nan, 3.0]])
    model.predict([[1e9, 1e9]])
    np.testing.assert_array_equal(before, model.predict([[np.nan, 3.0]]))
