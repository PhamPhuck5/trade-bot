from datetime import timedelta

import numpy as np
import pyarrow as pa
import pytest

from .conftest import module
from .support import START, row_at


def data():
    return pa.Table.from_pylist(
        [
            row_at(
                START + timedelta(minutes=i),
                f__range_1m=float(i),
                sample_weight=1.0,
                role="PRIMARY",
            )
            for i in range(20)
        ]
    )


def detector(contract_data, config_data):
    api = module("anomaly")
    contract = module().ModelInputContract.model_validate(contract_data)
    cfg = module().AnomalyConfig.model_validate(config_data["anomaly"])
    return api, api.fit_anomaly(data(), contract, cfg)


def test_dedup_cross_horizon_detects_feature_mismatch():
    api = module("anomaly")
    rows = data().to_pylist()[:2]
    duplicated = pa.Table.from_pylist(
        [dict(r, horizon_minutes=h) for r in rows for h in (5, 15, 60)]
    )
    assessment = duplicated.select(["base_example_id", "feature_variant_id", "role"])
    assert api.anomaly_view(duplicated, assessment, "PRIMARY").num_rows == 2
    broken = duplicated.to_pylist()
    broken[1]["f__range_1m"] = 999.0
    with pytest.raises(ValueError, match="ANOMALY_VIEW_HORIZON_MISMATCH"):
        api.anomaly_view(pa.Table.from_pylist(broken), assessment, "PRIMARY")


def test_anomaly_weights_normalize_by_instrument_decision_not_base_id():
    api = module("anomaly")
    rows = data().to_pylist()[:1]
    rows.append(
        dict(rows[0], base_example_id="other", feature_variant_id="variant2", role="FALLBACK")
    )
    rows[0]["role"] = "FALLBACK"
    table = pa.Table.from_pylist(rows)
    view = api.anomaly_view(
        table, table.select(["base_example_id", "feature_variant_id", "role"]), "FALLBACK"
    )
    assert view["sample_weight"].to_pylist() == [0.5, 0.5]


def test_primary_fallback_detectors_and_thresholds_fit_separately(contract_data, config_data):
    api, first = detector(contract_data, config_data)
    _, second = detector(contract_data, config_data)
    assert first.preprocessor is not second.preprocessor
    assert first.detector.get_params()["n_estimators"] == 200
    np.testing.assert_allclose(
        api.score_anomaly(first, data())["anomaly_score"].to_numpy(),
        api.score_anomaly(second, data())["anomaly_score"].to_numpy(),
    )


def test_hard_rule_precedes_unsafe_then_warning_scores(contract_data, config_data):
    api, artifact = detector(contract_data, config_data)
    broken = data().to_pylist()[:1]
    broken[0]["c__range_1m"] = -1.0
    assert api.score_anomaly(artifact, pa.Table.from_pylist(broken))[
        "anomaly_state"
    ].to_pylist() == ["UNSAFE"]


def test_corruption_copies_never_enter_training(contract_data, config_data):
    api, artifact = detector(contract_data, config_data)
    before = data().to_pylist()
    report = api.benchmark_corruptions(artifact, data())
    assert len(report.scenarios) == 5
    assert data().to_pylist() == before
    assert artifact.training_rows == 20


def test_no_unavailable_rows_are_scored(contract_data, config_data):
    api, artifact = detector(contract_data, config_data)
    unavailable = data().set_column(
        data().schema.get_field_index("role"), "role", pa.array(["UNAVAILABLE"] * 20)
    )
    with pytest.raises(ValueError, match="ANOMALY_INPUT_UNAVAILABLE"):
        api.score_anomaly(artifact, unavailable)


def test_corruptions_are_distinct_valid_and_versioned(contract_data, config_data):
    api, artifact = detector(contract_data, config_data)
    rows = data()
    jump, jump_mask = api.inject_corruption(artifact, rows, "bad_tick_scale_jump")
    extreme, extreme_mask = api.inject_corruption(artifact, rows, "single_family_extreme")
    coverage, coverage_mask = api.inject_corruption(artifact, rows, "coverage_collapse")
    assert jump_mask.all() and extreme_mask.all() and coverage_mask.all()
    assert not jump.equals(extreme)
    np.testing.assert_allclose(jump["f__range_1m"].to_numpy(), np.arange(20) * 1e6 + 1e6)
    np.testing.assert_allclose(extreme["f__range_1m"].to_numpy(), np.arange(20) + 1e3)
    values = coverage["c__range_1m"].to_numpy()
    assert ((values >= 0) & (values < 0.95)).all()
    assert rows.equals(data())
    assert api.benchmark_corruptions(artifact, rows).benchmark_version == "corruption_v2"


def test_missing_features_are_not_counted_as_injected_support(contract_data, config_data):
    api, artifact = detector(contract_data, config_data)
    broken = data().to_pylist()
    for row in broken[:5]:
        row.update(f__range_1m=None, m__range_1m=True, a__range_1m=None, c__range_1m=0)
    rows = pa.Table.from_pylist(broken)
    _, affected = api.inject_corruption(artifact, rows, "single_family_extreme")
    assert affected.sum() == 15
    report = api.benchmark_corruptions(artifact, rows)
    scenario = next(s for s in report.scenarios if s["scenario_id"] == "single_family_extreme")
    assert scenario["n"] == 15
    assert scenario["unsupported_rows"] == 5
    assert scenario["weighted_support"] == 15.0


def test_all_missing_corruption_has_no_fabricated_detection_rate(contract_data, config_data):
    api, artifact = detector(contract_data, config_data)
    broken = data().to_pylist()
    for row in broken:
        row.update(f__range_1m=None, m__range_1m=True, a__range_1m=None, c__range_1m=0)
    report = api.benchmark_corruptions(artifact, pa.Table.from_pylist(broken))
    scenario = next(s for s in report.scenarios if s["scenario_id"] == "single_family_extreme")
    assert scenario["status"] == "INSUFFICIENT_INJECTION_SUPPORT"
    assert scenario["detection_rate"] is None
