import pickle

import numpy as np
import pyarrow as pa
import pytest

from .conftest import module


def test_transform_fits_only_training_population(contract_data):
    api = module("preprocessing")
    c = module().ModelInputContract.model_validate(contract_data)
    processor = api.ContractPreprocessor(c).fit(pa.table({"f__range_1m": [0.0, 2.0, 4.0]}))
    transformed = processor.transform(pa.table({"f__range_1m": [1000.0]}))
    assert transformed[0, 0] == pytest.approx((1000 - 2) / np.sqrt(8 / 3))
    np.testing.assert_allclose(processor.transform(pa.table({"f__range_1m": [2.0]})), [[0.0]])


def test_primary_fallback_state_is_not_shared(contract_data):
    api = module("preprocessing")
    c = module().ModelInputContract.model_validate(contract_data)
    p = api.ContractPreprocessor(c).fit(np.array([[1.0], [3.0]]))
    f = api.ContractPreprocessor(c).fit(np.array([[10.0], [20.0]]))
    np.testing.assert_allclose(p.transform(np.array([[2.0]])), [[0.0]])
    np.testing.assert_allclose(f.transform(np.array([[2.0]])), [[-2.6]])


def test_constant_and_all_null_train_columns_drop_in_stable_order(contract_data):
    api = module("preprocessing")
    c = (
        module()
        .ModelInputContract.model_validate(contract_data)
        .model_copy(update={"predictor_columns": ("f__range_1m", "f__constant", "f__missing")})
    )
    x = np.array([[1.0, 3.0, np.nan], [2.0, 3.0, np.nan], [4.0, 3.0, np.nan]])
    p = api.ContractPreprocessor(c).fit(x)
    assert p.get_feature_names_out().tolist() == ["f__range_1m"]
    assert p.dropped_columns_ == ("f__constant", "f__missing")


def test_validation_missingness_does_not_change_output_columns(contract_data):
    api = module("preprocessing")
    c = module().ModelInputContract.model_validate(contract_data)
    p = api.ContractPreprocessor(c).fit(np.array([[1.0], [3.0]]))
    assert p.transform(np.array([[np.nan]])).shape == (1, 1)
    np.testing.assert_allclose(p.transform(np.array([[np.nan]])), [[0.0]])
    restored = pickle.loads(pickle.dumps(p))
    np.testing.assert_allclose(restored.transform(np.array([[10.0]])), [[8.0]])


def test_masks_unscaled_and_observation_metadata_unchanged(contract_data):
    api = module("preprocessing")
    c = (
        module()
        .ModelInputContract.model_validate(contract_data)
        .model_copy(update={"predictor_columns": ("f__range_1m", "m__range_1m")})
    )
    x = pa.table({"f__range_1m": [1.0, 3.0, None], "m__range_1m": [False, False, True]})
    p = api.ContractPreprocessor(c).fit(x)
    assert p.transform(x)[:, 1].tolist() == [0.0, 0.0, 1.0]
    assert x["f__range_1m"].to_pylist() == [1.0, 3.0, None]


def test_all_predictors_dropped_reports_insufficient_train_support(contract_data):
    api = module("preprocessing")
    c = module().ModelInputContract.model_validate(contract_data)
    with pytest.raises(ValueError, match="INSUFFICIENT_TRAIN_SUPPORT"):
        api.ContractPreprocessor(c).fit(np.array([[1.0], [1.0]]))
