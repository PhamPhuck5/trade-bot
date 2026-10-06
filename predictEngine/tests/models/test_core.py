from datetime import timedelta
from importlib import import_module
from importlib.util import find_spec

import numpy as np
import pyarrow as pa
import pytest

from predict_engine.experiments.contracts import ExperimentError, ModelInputContract
from tests.experiments.support import START, row_at


def api(name):
    assert find_spec("predict_engine.models") is not None, "Phase 5 models missing"
    assert find_spec(f"predict_engine.models.{name}") is not None, f"{name} missing"
    return import_module(f"predict_engine.models.{name}")


def contract(task="direction"):
    return ModelInputContract(
        task=task,
        horizon_minutes=5,
        model_family="LR",
        role="PRIMARY",
        feature_version="market_v1",
        implementation_revision="producer-revision",
        source_time_policy="global_cutoff_v1",
        proposal_id="test-proposal",
        predictor_columns=("f__range_1m",),
        rules=(
            {
                "name": "range_1m",
                "allow_missing": False,
                "minimum_coverage": 0.95,
                "maximum_age_seconds": 120,
            },
        ),
        maximum_anchor_age_seconds=120,
        paired_primary_id=None,
        supported_conditions=(),
        mandatory_classes=(),
    )


def rows(n=90):
    values = []
    for i in range(n):
        row = row_at(
            START + timedelta(minutes=i),
            target_direction=("down", "flat", "up")[i % 3],
            target_forward_return=(i % 3 - 1) * 0.002,
            target_realized_risk=(i % 3 + 1) * 0.001,
            **{"f__range_1m": float(i % 3)},
        )
        row.update(
            sample_weight=1.0, condition="complete", partial_core_window=False, bounded_delay=False
        )
        values.append(row)
    return pa.Table.from_pylist(values)


def test_projection_preserves_native_nan_and_feature_order():
    matrix = api("inputs").project(
        pa.table({"f__x": [0.0, None], "m__x": [False, True]}), ("m__x", "f__x")
    )
    assert matrix[0].tolist() == [0.0, 0.0]
    assert matrix[1, 0] == 1.0 and np.isnan(matrix[1, 1])


def test_inner_split_purges_outcomes_without_outer_validation():
    table = pa.Table.from_pylist([row_at(START + timedelta(days=d)) for d in range(90)])
    fit, tail = api("inputs").inner_split(table, START + timedelta(days=90), 14, 61)
    assert min(tail["decision_time"].to_pylist()) == START + timedelta(days=76)
    assert max(fit["label_end_time"].to_pylist()) <= START + timedelta(days=76, minutes=-61)
    assert not set(fit["base_example_id"].to_pylist()) & set(tail["base_example_id"].to_pylist())


@pytest.mark.parametrize("family", ["lightgbm", "xgboost"])
@pytest.mark.parametrize("task", ["direction", "forward_return", "realized_risk"])
def test_native_cpu_roundtrip_and_task_semantics(family, task, tmp_path):
    module, c, table = api("adapters"), contract(task), rows()
    model = module.fit(
        table,
        c,
        family,
        {"max_depth": 2, "min_data_in_leaf": 2, "min_child_weight": 1},
        rounds=8,
        seed=42,
    )
    before = module.predict(model, table)
    module.save_native(model, tmp_path)
    after = module.predict(module.load_native(tmp_path), table)
    names = (
        ("prob_down", "prob_flat", "prob_up", "logit_down", "logit_flat", "logit_up")
        if task == "direction"
        else ("raw_prediction", "evaluated_prediction")
    )
    for name in names:
        np.testing.assert_allclose(
            before[name].to_numpy(), after[name].to_numpy(), atol=1e-10, rtol=1e-8
        )
    if task == "direction":
        probs = np.column_stack([before[name].to_numpy() for name in names[:3]])
        np.testing.assert_allclose(probs.sum(1), 1.0)
        assert probs[0].argmax() == 0 and probs[2].argmax() == 2
    elif task == "forward_return":
        assert min(before["evaluated_prediction"].to_pylist()) < 0
    else:
        assert min(before["evaluated_prediction"].to_pylist()) >= 0
        np.testing.assert_allclose(
            before["evaluated_prediction"].to_numpy(),
            np.maximum(0, np.expm1(before["raw_prediction"].to_numpy())),
        )
    assert np.isfinite(module.contributions(model, table.slice(0, 2))).all()


def test_direction_does_not_invent_absent_class():
    with pytest.raises(ExperimentError, match="INSUFFICIENT_TRAIN_SUPPORT"):
        api("adapters").fit(
            rows().filter(pa.array([i % 3 != 0 for i in range(90)])),
            contract(),
            "lightgbm",
            {},
            rounds=2,
            seed=42,
        )


def test_native_loader_rejects_tampered_model(tmp_path):
    module = api("adapters")
    model = module.fit(rows(), contract(), "lightgbm", {}, rounds=2, seed=42)
    module.save_native(model, tmp_path)
    (tmp_path / "model.txt").write_bytes(b"corrupt")
    with pytest.raises(ExperimentError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        module.load_native(tmp_path)


def test_temperature_improves_overconfident_probabilities():
    module = api("calibration")
    logits = np.tile([[5.0, 0.0, 0.0], [0.0, 5.0, 0.0], [0.0, 0.0, 5.0]], (30, 1))
    labels = np.tile([0, 1, 2, 1, 2, 0, 0, 1, 2], 10)
    result = module.fit_temperature(logits, labels, np.ones(90))
    assert result > 1
    probs = module.probabilities(logits, result)
    np.testing.assert_allclose(probs.sum(1), 1.0)
    assert np.array_equal(probs.argmax(1), logits.argmax(1))


def test_future_logits_cannot_change_earlier_cross_calibration():
    module = api("calibration")
    table = pa.concat_tables(
        [
            rows()
            .append_column("fold_id", pa.array([str(i)] * 90))
            .append_column("logit_down", pa.array([2.0] * 90))
            .append_column("logit_flat", pa.array([0.0] * 90))
            .append_column("logit_up", pa.array([-2.0] * 90))
            for i in range(9)
        ]
    )
    original = module.cross_calibrate(table, tuple(str(i) for i in range(9)), min_rows=90)
    changed = table.set_column(
        table.schema.get_field_index("logit_up"),
        "logit_up",
        pa.array([100.0 if i >= 720 else -2.0 for i in range(810)]),
    )
    repeated = module.cross_calibrate(changed, tuple(str(i) for i in range(9)), min_rows=90)
    assert original["folds"][2] == repeated["folds"][2]


def test_fusion_is_hand_computed_and_anomaly_blocks():
    module = api("fusion")
    policy = {
        "return_scale": 0.01,
        "risk_reference": 0.002,
        "risk_floor": 0.0001,
        "minimum_risk_multiplier": 0.1,
        "role": "PRIMARY",
    }
    result = module.fuse((0.1, 0.2, 0.7), 0.0, 0.004, "NORMAL", policy)
    assert result["score"] == pytest.approx(0.15)
    assert module.fuse((0.1, 0.2, 0.7), 0.0, 0.0, "NORMAL", policy)["score"] == pytest.approx(0.3)
    assert (
        module.fuse((0.1, 0.2, 0.7), 0.0, 0.004, "UNSAFE", policy)["status"]
        == "ANOMALY_GATE_BLOCKED"
    )
    assert module.fuse(None, 0.0, 0.004, "NORMAL", policy)["status"] == "FUSION_UNAVAILABLE"
    warning = module.fuse((0.1, 0.2, 0.7), 0.0, 0.004, "SUSPICIOUS", policy)
    assert warning["score"] == pytest.approx(0.15) and warning["warnings"]


def test_gate_rejects_win_rate_and_catastrophic_fold():
    module = api("selection")
    gates = module.GateConfig(maximum_relative_degradation=0.1)
    assert module.paired_gate([0.9] * 9, [1.0] * 9, gates, 8)["status"] == "PASS"
    assert module.paired_gate([0.8] * 4 + [1.01] * 5, [1.0] * 9, gates, 8)["status"] != "PASS"
    assert module.paired_gate([0.8] * 8 + [1.11], [1.0] * 9, gates, 8)["status"] != "PASS"
    assert module.paired_gate([0.8] * 7, [1.0] * 7, gates, 8)["status"] != "PASS"


def test_missing_mandatory_class_and_empty_conditions_are_not_vacuous_pass():
    module = api("selection")
    assert (
        module.supported_set({}, ("bounded_delay",))["status"] == "INSUFFICIENT_CONDITION_SUPPORT"
    )
    assert (
        module.supported_set({"partial_core_window": True}, ("bounded_delay",))["status"]
        == "INSUFFICIENT_CONDITION_SUPPORT"
    )


def test_inner_split_uses_manifest_lookahead_without_double_purge():
    module = api("inputs")
    boundary = START + timedelta(days=76)
    table = pa.Table.from_pylist(
        [
            row_at(boundary - timedelta(minutes=61)),
            row_at(boundary - timedelta(minutes=60)),
            row_at(boundary),
        ]
    )
    fit, tail = module.inner_split(table, START + timedelta(days=90), 14, 61)
    assert fit.num_rows == 1
    assert fit["decision_time"][0].as_py() == boundary - timedelta(minutes=61)
    assert tail.num_rows == 1


def test_three_seed_policy_rejects_duplicate_seeds():
    with pytest.raises(ValueError, match="SEED_POLICY_INVALID"):
        api("contracts").CandidateConfig(seeds=(42, 42, 42))


def test_later_seed_slice_failure_cannot_pass_stability():
    module = api("selection")
    evidence = [
        {
            "gate": {"status": "PASS"},
            "fold_losses": [0.9] * 9,
            "conditions": {"bounded_delay": {"passes": True}},
        }
        for _ in range(3)
    ]
    evidence[2] = {**evidence[2], "gate": {"status": "CANDIDATE_GATE_FAILED"}}
    assert (
        module.seed_stability(evidence, module.GateConfig(), 8, ("bounded_delay",))["status"]
        != "PASS"
    )
    evidence[2]["gate"]["status"] = "PASS"
    evidence[2]["conditions"]["bounded_delay"]["passes"] = False
    assert (
        module.seed_stability(evidence, module.GateConfig(), 8, ("bounded_delay",))["status"]
        != "PASS"
    )


def test_missing_core_comparison_cannot_complete_candidate_unit():
    module = api("selection")
    families = [
        {"family": "lightgbm", "status": "RESOURCE_BUDGET_EXCEEDED"},
        {
            "family": "xgboost",
            "status": "PASS",
            "study": {"status": "PASS"},
            "evidence": {"fold_losses": [0.9] * 9},
        },
    ]
    assert module.family_completion(families, 8) != "PASS"


def test_family_coverage_predictor_is_in_typed_interface():
    module = api("bundles")
    c = contract().model_copy(update={"predictor_columns": ("fc__range_1m",)})
    interface = module.input_interface((c,))
    assert interface["requirements"]["fc__range_1m"]["dtype"] == "float64"
    assert interface["requirements"]["fc__range_1m"]["meaning"] == "family_coverage"


def test_logical_bundle_identity_ignores_timing_and_output_location():
    module = api("packaging")
    first = [
        {
            "task": "direction",
            "role": "PRIMARY",
            "horizon_minutes": 5,
            "params": {"max_depth": 3},
            "contract_id": "contract",
            "family": "lightgbm",
            "calibration": {"temperature": 1.0, "status": "UNCALIBRATED"},
            "capabilities": {"supported": []},
            "seeds": [{"seed": 42}],
            "selected_evidence": {"fits": [{"resources": {"elapsed_seconds": 1.0}}]},
            "final_checkpoint": "C:/first/checkpoint",
        }
    ]
    second = [
        {
            **first[0],
            "selected_evidence": {"fits": [{"resources": {"elapsed_seconds": 999.0}}]},
            "final_checkpoint": "D:/other/checkpoint",
        }
    ]
    assert module.logical_identity(first, 5) == module.logical_identity(second, 5)


def test_shared_temperature_cannot_hide_bad_supported_condition(monkeypatch):
    module = api("calibration")
    monkeypatch.setattr(module, "fit_temperature", lambda *args: 2.0)
    records = []
    for fold in range(9):
        for i in range(99):
            label = i % 3
            correct = i < 6
            logits = [0.0] * 3
            logits[label if correct else (label + 1) % 3] = 4.0
            records.append(
                {
                    "fold_id": str(fold),
                    "target_direction": ("down", "flat", "up")[label],
                    "sample_weight": 1.0,
                    "bounded_delay": correct,
                    "quality_tier": "minimal",
                    "gap_profile": "delayed",
                    "symbol": "BTCUSDT",
                    **dict(zip(module.LOGITS, logits, strict=True)),
                }
            )
    result = module.cross_calibrate(
        pa.Table.from_pylist(records),
        tuple(str(i) for i in range(9)),
        min_rows=90,
        required_conditions=("bounded_delay",),
        minimum_slice_weight=1,
    )
    assert result["calibrated_metrics"]["log_loss"] < result["raw_metrics"]["log_loss"]
    assert result["slices"]["bounded_delay"]["status"] == "CALIBRATION_GATE_FAILED"
    assert result["status"] == "UNCALIBRATED" and result["temperature"] == 1.0
    assert "symbol=BTCUSDT" in result["slices"]


def test_horizon_population_intersects_all_task_roles(monkeypatch):
    module = api("evaluation")
    table = rows(3)
    pairs = ((contract(), contract()), (contract("forward_return"), contract("forward_return")))

    def assess(table, primary, fallback):
        roles = (
            ["PRIMARY", "PRIMARY", "PRIMARY"]
            if primary.task == "direction"
            else ["PRIMARY", "UNAVAILABLE", "FALLBACK"]
        )
        return pa.table(
            {
                "base_example_id": table["base_example_id"],
                "feature_variant_id": table["feature_variant_id"],
                "role": roles,
                "condition": ["complete"] * 3,
                "partial_core_window": [False] * 3,
                "bounded_delay": [False] * 3,
            }
        )

    monkeypatch.setattr(module, "assess_inputs", assess)
    # Source rows do not yet contain population-derived columns.
    table = table.drop(["condition", "partial_core_window", "bounded_delay", "sample_weight"])
    selected = module.common_population(table, pairs, "PRIMARY", [])
    assert selected.num_rows == 1
    assert selected["base_example_id"][0] == table["base_example_id"][0]


def test_empty_horizon_fallback_intersection_is_unavailable():
    module = api("bundles")
    units = [
        {"role": "FALLBACK", "capabilities": {"supported": [name]}}
        for name in ("partial_core_window", "bounded_delay", "partial_core_window")
    ]
    assert module.common_conditions(units) == []


def test_bundle_sources_include_anomaly_and_native_contents(tmp_path):
    import json
    from types import SimpleNamespace

    module = api("packaging")
    store = api("artifacts").Checkpoints(tmp_path / "checkpoints")
    with store.stage("final") as staged:
        native = staged / "development-final"
        native.mkdir()
        (native / "model.txt").write_bytes(b"model-content")
        (native / "native.json").write_text(
            json.dumps({"model_file": "model.txt", "best_iteration": 3})
        )
        store.publish("final", staged, {"status": "PASS"})
    records = [
        {"role": role, "status": "PASS", "fold_id": "fold", "artifact_path": f"{role}.joblib"}
        for role in ("PRIMARY", "FALLBACK")
    ]
    anomaly_path = tmp_path / "anomaly.json"
    anomaly_path.write_text(json.dumps(records))
    handoff = SimpleNamespace(
        checked_path=lambda name: anomaly_path,
        folds=SimpleNamespace(folds=[SimpleNamespace(fold_id="fold")]),
        checksums={
            "experiment-manifest.json": "baseline",
            "PRIMARY.joblib": "first",
            "FALLBACK.joblib": "second",
        },
    )
    units = [
        {"task": "direction", "role": "PRIMARY", "horizon_minutes": 5, "final_checkpoint": "final"}
    ]
    before = module.bundle_sources(handoff, 5, units, tmp_path)
    handoff.checksums["PRIMARY.joblib"] = "different-detector"
    after = module.bundle_sources(handoff, 5, units, tmp_path)
    assert before != after
    assert before["native"]["direction/PRIMARY"]["best_iteration"] == 3
    assert before["native"]["direction/PRIMARY"]["sha256"]


def test_phase_four_storage_budget_maps_to_phase_five_resource_outcome(monkeypatch):
    module = api("runner")

    def exhausted(*args, **kwargs):
        raise ExperimentError("EXPERIMENT_STORAGE_BUDGET_EXCEEDED")

    monkeypatch.setattr(module, "_storage_guard", exhausted, raising=False)
    with pytest.raises(ExperimentError, match="^RESOURCE_BUDGET_EXCEEDED$"):
        module.bounded_storage(None, None, None, None)


def test_processing_identity_is_role_owned_and_declares_both_orders():
    module = api("bundles")
    primary = contract()
    fallback = primary.model_copy(
        update={
            "role": "FALLBACK",
            "paired_primary_id": "primary",
            "mandatory_classes": ("bounded_delay",),
        }
    )
    first = module.processing_manifest(primary)
    second = module.processing_manifest(fallback)
    assert first["processing_id"] != second["processing_id"]
    assert first["input_order"] == first["output_order"] == list(primary.predictor_columns)
    assert second["mandatory_degradation_classes"] == ["bounded_delay"]
    assert (
        first["fitted_state"] is None and first["preprocessing"] == "dense_native_nan_identity_v1"
    )
