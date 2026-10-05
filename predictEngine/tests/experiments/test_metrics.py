import math

import pyarrow as pa
import pytest

from .conftest import module


def config(raw):
    value = module().ExperimentConfig.model_validate(raw)
    return value.model_copy(
        update={"folds": value.folds.model_copy(update={"minimum_slice_rows": 1})}
    )


def rows(task="direction", **changes):
    data = dict(
        task=task,
        horizon_minutes=5,
        role="PRIMARY",
        contract_id="c",
        baseline="b",
        fold_id="f1",
        diagnostic=False,
        sample_weight=0.75,
        target_direction="up",
        target_forward_return=0.003,
        target_realized_risk=1.0,
        prob_down=0.1,
        prob_flat=0.1,
        prob_up=0.8,
        raw_prediction=2.0,
        evaluated_prediction=2.0,
    )
    return pa.Table.from_pylist(
        [
            {**data, **changes},
            {
                **data,
                **changes,
                "sample_weight": 0.25,
                "target_realized_risk": 5.0,
                "target_forward_return": 5.0,
            },
        ]
    )


def record(report, name):
    return next(r for r in report.records if r["slice"] == "combined" and r["metric"] == name)


def test_weighted_logloss_brier_f1_and_probability_clipping(config_data):
    api = module("metrics")
    report = api.evaluate_predictions(rows(), config(config_data))
    assert record(report, "log_loss")["value"] == pytest.approx(-math.log(0.8))
    assert record(report, "brier")["value"] == pytest.approx(0.06)
    assert record(report, "macro_f1")["value"] == pytest.approx(1 / 3)
    clipped = api.evaluate_predictions(
        rows(prob_up=0.0, prob_down=1.0, prob_flat=0.0), config(config_data)
    )
    assert math.isfinite(record(clipped, "log_loss")["value"])


def test_weighted_regression_mae_rmse_median_and_rank_correlation(config_data):
    report = module("metrics").evaluate_predictions(rows("realized_risk"), config(config_data))
    assert record(report, "mae")["value"] == pytest.approx(1.5)
    assert record(report, "rmse")["value"] == pytest.approx(math.sqrt(3))
    assert record(report, "median_absolute_error")["value"] == 1.0
    assert record(report, "spearman")["value"] is None


def test_cost_diagnostic_does_not_subtract_margin_twice(config_data):
    table = rows().slice(0, 1)
    report = module("metrics").evaluate_predictions(table, config(config_data))
    assert record(report, "net_signed_return")["value"] == pytest.approx(0.002)


def test_unsupported_slice_remains_visible(config_data):
    report = module("metrics").evaluate_predictions(
        rows(), module().ExperimentConfig.model_validate(config_data)
    )
    assert record(report, "log_loss")["status"] == "INSUFFICIENT_SUPPORT"
    assert record(report, "log_loss")["n"] == 2


def test_reference_selection_uses_median_worst_dispersion_and_eight_folds(config_data):
    api = module("metrics")
    cfg = config(config_data)
    reports = tuple(
        api.evaluate_predictions(rows("realized_risk", fold_id=f"f{i}"), cfg) for i in range(8)
    )
    assert api.select_references(reports, cfg)[0].status == "REFERENCE_ONLY"
    assert api.select_references(reports[:7], cfg)[0].status == "INSUFFICIENT_FOLD_COUNT"
