from datetime import timedelta

import pyarrow as pa
import pytest

from .conftest import module
from .support import START, row_at, write_dataset
from .test_assessment import pair


def test_fallback_variant_weights_sum_to_one(contract_data):
    api = module("populations")
    p, f = pair(contract_data)
    a = row_at(START, f__return_1m=None, m__return_1m=True, a__return_1m=None, c__return_1m=0.0)
    b = {
        **a,
        "feature_variant_id": "sim",
        "variant_kind": "simulated_gap",
        "missingness_scenario_id": "gap",
    }
    rows = pa.Table.from_pylist([a, b])
    assessed = module("assessment").assess_inputs(rows, p, f)
    population = api.select_population(rows, assessed, "FALLBACK")
    assert population["sample_weight"].to_pylist() == [0.5, 0.5]


def test_review_reads_no_targets_or_oos(tmp_path, contract_data, config_data, monkeypatch):
    api = module("populations")
    p, f = pair(contract_data)
    config_data["contracts"] = [p.model_dump(), f.model_dump()]
    config_data["folds"]["locked_oos_start"] = START + timedelta(days=180)
    config_data["folds"]["locked_oos_end"] = START + timedelta(days=210, minutes=1)
    rows = [row_at(START), row_at(START + timedelta(days=100)), row_at(START + timedelta(days=210))]
    ref = module("dataset").verify_dataset(write_dataset(tmp_path / "data", rows))
    reader = module("dataset").DevelopmentReader(ref, config_data["folds"]["locked_oos_start"])
    original = reader.scan

    def audited_scan(start, end, columns):
        assert end <= reader.locked_oos_start
        assert not any(
            c.startswith("target_") or c in ("entry_price", "exit_price") for c in columns
        )
        return original(start, end, columns)

    monkeypatch.setattr(reader, "scan", audited_scan)
    review = api.review_inputs(reader, module().ExperimentConfig.model_validate(config_data))
    assert review.dataset_id == "test-dataset"
    assert review.counts[0]["PRIMARY"] == 2


def test_frozen_review_cannot_change_after_training(tmp_path, contract_data, config_data):
    api = module("populations")
    p, f = pair(contract_data)
    config_data["contracts"] = [p.model_dump(), f.model_dump()]
    config = module().ExperimentConfig.model_validate(config_data)
    review = api.InputReview(
        dataset_id=config.dataset_id,
        config_id=module().canonical_id(config),
        contracts=config.contracts,
        counts=(),
        fold_support=(),
        review_delta="accept unchanged test inputs",
    )
    output = tmp_path / "freeze.json"
    frozen = api.freeze_review(review, config, output)
    assert api.freeze_review(review, config, output) == frozen
    with pytest.raises(ValueError, match="ARTIFACT_ALREADY_EXISTS"):
        api.freeze_review(review.model_copy(update={"review_delta": "changed"}), config, output)
