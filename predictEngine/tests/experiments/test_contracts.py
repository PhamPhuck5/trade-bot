import pytest
from pydantic import ValidationError

from .conftest import module


def test_config_requires_calendar_support_cost_and_anomaly_fields(config_data):
    api = module()
    with pytest.raises(ValidationError):
        api.ExperimentConfig.model_validate({})
    for key in ("folds", "costs", "anomaly"):
        with pytest.raises(ValidationError):
            api.ExperimentConfig.model_validate({k: v for k, v in config_data.items() if k != key})
    assert api.ExperimentConfig.model_validate(config_data).folds.minimum_evaluable_folds == 8


@pytest.mark.parametrize("column", ["target_direction", "symbol", "sq__range_1m", "quality_tier"])
def test_contract_excludes_target_audit_and_instrument_columns(contract_data, column):
    api = module()
    with pytest.raises(ValidationError, match="MODEL_INPUT_CONTRACT_INVALID"):
        api.ModelInputContract.model_validate({**contract_data, "predictor_columns": [column]})


def test_contract_identity_changes_with_role_rules_order_or_implementation(contract_data):
    api = module()
    baseline = api.ModelInputContract.model_validate(contract_data)
    changed = baseline.model_copy(update={"implementation_revision": "other"})
    assert api.canonical_id(baseline) != api.canonical_id(changed)
    rule = baseline.rules[0].model_copy(update={"minimum_coverage": 0.6})
    assert api.canonical_id(baseline) != api.canonical_id(
        baseline.model_copy(update={"rules": (rule,)})
    )
    assert api.canonical_id(baseline) == api.canonical_id(
        api.ModelInputContract.model_validate(dict(reversed(list(contract_data.items()))))
    )


def test_minimum_evaluable_folds_cannot_be_below_eight(config_data):
    api = module()
    config_data["folds"]["minimum_evaluable_folds"] = 7
    with pytest.raises(ValidationError):
        api.ExperimentConfig.model_validate(config_data)
