import json

import joblib
import numpy as np
import pyarrow.parquet as pq

from .conftest import module
from .test_runner import freeze, run_args  # noqa: F401


def test_report_numbers_reconcile_and_replay_pipeline_predictions(run_args):  # noqa: F811
    api = module("runner")
    freeze(api, run_args)
    receipt = api.run_experiment(*run_args, stage="run")
    folder = receipt.output_path
    metrics = json.loads((folder / "metrics.json").read_text())
    assert metrics["references"]
    unit = next(
        u for u in json.loads((folder / "support.json").read_text()) if u["status"] == "PASS"
    )
    pipeline = joblib.load(folder / unit["pipeline_path"])
    table = (
        module("dataset")
        .DevelopmentReader(
            module("dataset").verify_dataset(run_args[0]),
            module()
            .ExperimentConfig.model_validate_json(run_args[1].read_bytes())
            .folds.locked_oos_start,
        )
        .scan(
            module().FoldSpec.model_validate(unit["fold"]).validation_start,
            module().FoldSpec.model_validate(unit["fold"]).validation_end,
            tuple(unit["input_columns"]),
        )
    )
    oof = pq.read_table(folder / unit["oof_path"])
    actual = pipeline.predict_proba(table)
    if pipeline.named_steps["estimator"].classes_.tolist() == ["down", "flat", "up"]:
        np.testing.assert_allclose(
            actual,
            np.column_stack([oof[c].to_numpy() for c in ("prob_down", "prob_flat", "prob_up")]),
        )
    assert all(
        (folder / f"{name}.png").exists()
        for name in ("timeline", "reliability", "confusion", "coefficients", "slices")
    )
