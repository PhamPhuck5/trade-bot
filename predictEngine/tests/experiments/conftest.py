from datetime import UTC, datetime
from importlib import import_module
from importlib.util import find_spec

import pytest


def module(name="contracts"):
    assert find_spec("predict_engine.experiments") is not None, "phase 4 platform missing"
    assert find_spec(f"predict_engine.experiments.{name}") is not None, f"{name} missing"
    return import_module(f"predict_engine.experiments.{name}")


@pytest.fixture
def contract_data():
    return {
        "task": "direction",
        "horizon_minutes": 5,
        "model_family": "LR",
        "role": "PRIMARY",
        "feature_version": "market_v1",
        "implementation_revision": "producer-revision",
        "source_time_policy": "global_cutoff_v1",
        "proposal_id": "test-proposal",
        "predictor_columns": ["f__range_1m"],
        "rules": [
            {
                "name": "range_1m",
                "allow_missing": False,
                "minimum_coverage": 0.95,
                "maximum_age_seconds": 120,
            }
        ],
        "maximum_anchor_age_seconds": 120,
        "paired_primary_id": None,
        "supported_conditions": [],
        "mandatory_classes": ["partial_core_window", "bounded_delay"],
    }


@pytest.fixture
def config_data(contract_data):
    return {
        "protocol_id": "test-protocol",
        "dataset_id": "test-dataset",
        "folds": {
            "minimum_train_days": 90,
            "validation_days": 14,
            "step_days": 14,
            "minimum_evaluable_folds": 8,
            "locked_oos_start": datetime(2026, 8, 5, 15, 32, tzinfo=UTC),
            "locked_oos_end": datetime(2026, 9, 4, 15, 32, tzinfo=UTC),
            "minimum_train_rows": 5000,
            "minimum_eval_rows": 1000,
            "minimum_slice_rows": 100,
            "minimum_condition_train_rows": 500,
            "minimum_condition_eval_rows": 100,
        },
        "anomaly": {
            "robust_warning": 6,
            "robust_unsafe": 12,
            "warning_quantile": 0.99,
            "unsafe_quantile": 0.999,
            "seed": 42,
        },
        "costs": {
            "version": "research_cost_v1",
            "round_trip_cost_bps": "10",
            "safety_margin_bps": "5",
        },
        "contracts": [contract_data],
        "seed": 42,
        "risk_persistence_mapping": {},
        "risk_persistence_units_confirmed": False,
        "deferred_comparators": ["RiskPersistence"],
        "balanced_logistic_diagnostic": True,
        "max_output_bytes": 2_000_000_000,
        "operator_scope_bytes": 30_000_000_000,
    }
