from datetime import timedelta

import numpy as np
import pyarrow as pa

from .conftest import module
from .support import START, row_at


def population(direction=("down", "flat", "up"), returns=(-0.002, 0.0, 0.002)):
    return pa.Table.from_pylist(
        [
            row_at(
                START + timedelta(minutes=i),
                target_direction=d,
                target_forward_return=r,
                target_realized_risk=abs(r),
                f__range_1m=float(i),
                sample_weight=1.0,
            )
            for i, (d, r) in enumerate(zip(direction, returns, strict=True))
        ]
    )


def test_train_prior_laplace_and_always_flat_class_order(contract_data):
    api = module("baselines")
    contract = module().ModelInputContract.model_validate(contract_data)
    train = population()
    flat = api.fit_predict_baseline(
        train, train, contract, api.BaselineConfig(task="direction", name="AlwaysFlat")
    )
    assert (
        flat.predictions.select(["prob_down", "prob_flat", "prob_up"]).to_pylist()
        == [{"prob_down": 0.0, "prob_flat": 1.0, "prob_up": 0.0}] * 3
    )
    prior = api.fit_predict_baseline(
        train, train, contract, api.BaselineConfig(task="direction", name="TrainPrior")
    )
    np.testing.assert_allclose(prior.predictions["prob_up"].to_numpy(), [1 / 3] * 3)


def test_logistic_class_order_remapping_and_missing_class_support(contract_data):
    api = module("baselines")
    c = module().ModelInputContract.model_validate(contract_data)
    result = api.fit_predict_baseline(
        population(),
        population(),
        c,
        api.BaselineConfig(task="direction", name="LogisticRegression"),
    )
    assert result.status == "PASS"
    assert result.predictions["prob_down"][0].as_py() > result.predictions["prob_up"][0].as_py()
    one = population(direction=("flat",) * 3)
    result = api.fit_predict_baseline(
        one, one, c, api.BaselineConfig(task="direction", name="LogisticRegression")
    )
    assert result.status == "INSUFFICIENT_TRAIN_SUPPORT"


def test_return_naive_ridge_and_elastic_net_fixed_configs(contract_data):
    api = module("baselines")
    c = (
        module()
        .ModelInputContract.model_validate(contract_data)
        .model_copy(update={"task": "forward_return"})
    )
    for name in ("ZeroReturn", "TrainMedianReturn", "Ridge", "ElasticNet"):
        result = api.fit_predict_baseline(
            population(), population(), c, api.BaselineConfig(task="forward_return", name=name)
        )
        assert result.status == "PASS"
        if name == "ZeroReturn":
            assert result.predictions["raw_prediction"].to_pylist() == [0.0, 0.0, 0.0]
        if name == "ElasticNet":
            assert result.pipeline.named_steps["estimator"].get_params()["alpha"] == 0.0001


def test_risk_preserves_raw_output_and_nonnegative_evaluation(contract_data):
    api = module("baselines")
    c = (
        module()
        .ModelInputContract.model_validate(contract_data)
        .model_copy(update={"task": "realized_risk"})
    )
    train = population().set_column(16, "target_realized_risk", pa.array([0.0, 0.01, 0.02]))
    # Explicit future test vector extrapolates below the nonnegative target range.
    valid = population().set_column(
        population().schema.get_field_index("f__range_1m"),
        "f__range_1m",
        pa.array([-100.0, -100.0, -100.0]),
    )
    result = api.fit_predict_baseline(
        train, valid, c, api.BaselineConfig(task="realized_risk", name="Ridge")
    )
    assert all(x < 0 for x in result.predictions["raw_prediction"].to_pylist())
    assert result.predictions["evaluated_prediction"].to_pylist() == [0.0, 0.0, 0.0]


def test_risk_persistence_deferred_unless_valid_mapping():
    api = module("baselines")
    assert "RiskPersistence" not in [c.name for c in api.baseline_configs("realized_risk")]


def test_weighted_fit_and_pipeline_replay_are_stable(contract_data):
    api = module("baselines")
    c = (
        module()
        .ModelInputContract.model_validate(contract_data)
        .model_copy(update={"task": "forward_return"})
    )
    rows = population()
    result = api.fit_predict_baseline(
        rows, rows, c, api.BaselineConfig(task="forward_return", name="Ridge")
    )
    np.testing.assert_allclose(
        result.pipeline.predict(rows), result.predictions["raw_prediction"].to_numpy()
    )
    weighted = rows.set_column(
        rows.schema.get_field_index("sample_weight"), "sample_weight", pa.array([100.0, 1.0, 1.0])
    )
    changed = api.fit_predict_baseline(
        weighted, rows, c, api.BaselineConfig(task="forward_return", name="Ridge")
    )
    assert not np.allclose(
        result.predictions["raw_prediction"].to_numpy(),
        changed.predictions["raw_prediction"].to_numpy(),
    )


def test_naive_runs_with_constant_inputs_and_single_class(contract_data):
    api = module("baselines")
    c = module().ModelInputContract.model_validate(contract_data)
    rows = population(direction=("flat",) * 3).set_column(
        population().schema.get_field_index("f__range_1m"), "f__range_1m", pa.array([1.0, 1.0, 1.0])
    )
    result = api.fit_predict_baseline(
        rows, rows, c, api.BaselineConfig(task="direction", name="TrainPrior")
    )
    assert result.status == "PASS"
    np.testing.assert_allclose(result.predictions["prob_flat"].to_numpy(), [4 / 6] * 3)
