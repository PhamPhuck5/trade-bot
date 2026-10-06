from hashlib import sha256
from importlib import import_module
from importlib.util import find_spec

import numpy as np
import pyarrow as pa
import pytest

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.anomaly import fit_anomaly, score_anomaly
from predict_engine.experiments.contracts import AnomalyConfig, ExperimentError
from tests.models.test_core import contract, rows


def api(name):
    assert find_spec(f"predict_engine.models.{name}") is not None, f"{name} missing"
    return import_module(f"predict_engine.models.{name}")


def test_hpo_selector_uses_support_order_and_refuses_under_three():
    module = api("search")
    assert module.representative_folds(tuple(range(9)), {i: True for i in range(9)}) == (0, 4, 8)
    with pytest.raises(ExperimentError, match="INSUFFICIENT_HPO_FOLDS"):
        module.representative_folds(tuple(range(9)), {0: True, 8: True})


def test_checkpoint_reuses_immutable_complete_units_and_rejects_tamper(tmp_path):
    module = api("artifacts")
    store = module.Checkpoints(tmp_path)
    with store.stage("abc") as root:
        (root / "model.txt").write_bytes(b"native model")
        store.publish("abc", root, {"status": "PASS"})
    assert store.load("abc")["status"] == "PASS"
    (tmp_path / "abc" / "model.txt").write_bytes(b"changed")
    with pytest.raises(ExperimentError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        store.load("abc")


def test_checkpoint_does_not_publish_after_interruption(tmp_path):
    module = api("artifacts")
    store = module.Checkpoints(tmp_path)
    with pytest.raises(RuntimeError), store.stage("abc") as root:
        (root / "model.txt").write_bytes(b"partial")
        raise RuntimeError("interrupted")
    assert store.load("abc") is None


def test_hard_worker_timeout_leaves_no_completion(tmp_path):
    module = api("resources")
    config = api("contracts").ResourceConfig(trial_timeout_seconds=0.2)
    with pytest.raises(ExperimentError, match="RESOURCE_BUDGET_EXCEEDED"):
        module.run_process(["-c", "import time; time.sleep(10)"], tmp_path, config)


def test_native_anomaly_export_preserves_existing_gate_without_retraining():
    module = api("anomaly")
    table = rows(90)
    artifact = fit_anomaly(
        table,
        contract(),
        AnomalyConfig(
            robust_warning=6,
            robust_unsafe=12,
            warning_quantile=0.99,
            unsafe_quantile=0.999,
            seed=42,
        ),
    )
    expected = score_anomaly(artifact, table)
    actual = module.score_export(module.export(artifact), table)
    np.testing.assert_allclose(
        actual["anomaly_score"], expected["anomaly_score"].to_numpy(), atol=1e-10, rtol=1e-8
    )
    assert actual["anomaly_state"] == expected["anomaly_state"].to_pylist()


def test_native_anomaly_bad_health_stays_unsafe():
    module = api("anomaly")
    table = rows()
    artifact = fit_anomaly(
        table,
        contract(),
        AnomalyConfig(
            robust_warning=6,
            robust_unsafe=12,
            warning_quantile=0.99,
            unsafe_quantile=0.999,
            seed=42,
        ),
    )
    table = table.set_column(
        table.schema.get_field_index("c__range_1m"), "c__range_1m", pa.array([0.1] * 90)
    )
    assert set(module.score_export(module.export(artifact), table)["anomaly_state"]) == {"UNSAFE"}


def test_generated_interface_preserves_health_and_has_no_transport_details():
    module = api("bundles")
    result = module.input_interface((contract(),))
    assert result["ordered_predictors"][0] == "f__range_1m"
    assert {"f__range_1m", "m__range_1m", "a__range_1m", "c__range_1m"} <= set(
        result["requirements"]
    )
    assert result["requirements"]["m__range_1m"]["dtype"] == "bool"
    assert result["requirements"]["a__range_1m"]["time_semantics"] == "age_seconds_at_decision"


def test_bundle_refuses_primary_only_and_paths_outside_bundle(tmp_path):
    module = api("bundles")
    with pytest.raises(ExperimentError, match="FUSION_UNAVAILABLE"):
        module.validate_horizon({"tasks": {"direction": {"PRIMARY": "unit"}}})
    with pytest.raises(ExperimentError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        module.resolve_reference(tmp_path, "../outside", "a" * 64)


def test_preflight_uses_saved_2026_folds_without_replanning(tmp_path):
    module = api("handoff")
    from tests.models.support import accepted_package

    dataset, package = accepted_package(tmp_path)
    handoff = module.load_handoff(dataset, package)
    assert len(handoff.folds.folds) == 9
    assert handoff.folds.folds[0].train_start.year == 2026
    assert handoff.seal.state == "SEALED/NOT_EVALUATED"
    original = (package / "fold-manifest.json").read_bytes()
    handoff.reader.scan(
        handoff.ref.manifest.decision_start,
        handoff.config.folds.locked_oos_start,
        ("decision_time",),
    )
    assert (package / "fold-manifest.json").read_bytes() == original
    with pytest.raises(ExperimentError, match="LOCKED_OOS_ACCESS_DENIED"):
        handoff.reader.scan(handoff.seal.start, handoff.seal.end, ("decision_time",))


def test_cli_real_fixture_completes_research_and_keeps_oos_sealed(tmp_path):
    module = api("runner")
    from tests.models.support import accepted_package

    dataset, package = accepted_package(tmp_path)
    config = api("contracts").CandidateConfig(
        lightgbm_trials=1,
        xgboost_trials=1,
        maximum_rounds=3,
        early_stop_patience=2,
        calibration_minimum_weight=10,
        resources={"trial_timeout_seconds": 120},
    )
    config_path = tmp_path / "candidate.json"
    config_path.write_bytes(_json_bytes(config.model_dump(mode="json")))
    result = module.run(dataset, package, config_path, tmp_path / "outputs", tmp_path / "tracking")
    assert result["oos_state"] == "SEALED/NOT_EVALUATED"
    assert result["status"] in {"RESEARCH_COMPLETE_NO_ELIGIBLE_BUNDLES", "PRODUCTION_CANDIDATE"}
    assert result["completed_units"] == 6
    assert result["family_evaluations"] == 12
    sealed = sha256((package / "oos-seal.json").read_bytes()).hexdigest()
    resumed = module.run(dataset, package, config_path, tmp_path / "outputs", tmp_path / "tracking")
    assert resumed == result
    assert sha256((package / "oos-seal.json").read_bytes()).hexdigest() == sealed


def test_horizon_loader_rejects_unhashed_fusion_policy(tmp_path):
    module = api("bundles")
    manifest = {
        "status": "PRODUCTION_CANDIDATE",
        "horizon_minutes": 5,
        "tasks": {
            task: {"PRIMARY": {}, "FALLBACK": {}}
            for task in ("direction", "forward_return", "realized_risk")
        },
        "anomaly": {"PRIMARY": {}, "FALLBACK": {}},
        "fusion": {},
    }
    (tmp_path / "horizon.json").write_bytes(_json_bytes(manifest))
    (tmp_path / "checksums.json").write_bytes(_json_bytes({"horizon.json": "0" * 64}))
    with pytest.raises(ExperimentError, match="CHECKSUM_MISMATCH"):
        module.load_horizon(tmp_path)


def test_tampered_cache_is_not_used_for_fit(tmp_path):
    module = api("worker")
    from tests.models.test_core import contract

    data = tmp_path / "train.parquet"
    data.write_bytes(b"corrupt")
    request = {
        "contract": contract().model_dump(mode="json"),
        "folds": [{"train": str(data), "train_sha256": "0" * 64}],
    }
    with pytest.raises(ExperimentError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        module.execute(request, tmp_path)


def test_paired_native_horizon_loads_and_preserves_role_contracts(tmp_path):
    module = api("packaging")
    from predict_engine.experiments.assessment import assess_inputs
    from predict_engine.experiments.populations import contract_pairs, select_population
    from predict_engine.models import adapters, bundles, fusion
    from tests.models.support import accepted_package

    dataset, package = accepted_package(tmp_path)
    handoff = api("handoff").load_handoff(dataset, package)
    root = tmp_path / "generation"
    store = api("artifacts").Checkpoints(root / "checkpoints")
    primary, fallback = contract_pairs(handoff.config)[0]
    all_rows = handoff.reader.scan(
        handoff.ref.manifest.decision_start, handoff.seal.start, handoff.ref.manifest.columns
    )
    samples, policies, units = {}, {}, []
    for role in ("PRIMARY", "FALLBACK"):
        selected = select_population(all_rows, assess_inputs(all_rows, primary, fallback), role)
        samples[role] = selected.slice(0, 12)
        policies[role] = fusion.fit_policy(selected, role)
    for c in handoff.config.contracts:
        key = f"final-{c.task}-{c.role}"
        with store.stage(key) as staged:
            model = adapters.fit(
                samples[c.role], c, "lightgbm", {"min_data_in_leaf": 2}, rounds=3, seed=42
            )
            adapters.save_native(model, staged / "development-final")
            store.publish(key, staged, {"status": "PASS"})
        units.append(
            {
                "task": c.task,
                "horizon_minutes": 5,
                "role": c.role,
                "status": "PASS",
                "final_checkpoint": key,
                "gate": {"status": "PASS"},
                "seeds": [42, 43, 44],
                "capabilities": {"supported": list(c.supported_conditions)},
                "calibration": {"status": "UNCALIBRATED", "temperature": 1.0},
            }
        )
    config = api("contracts").CandidateConfig(
        resources={"single_latency_p95_ms": 2000, "batch_latency_p95_ms": 4000, "batch_size": 8}
    )
    key = module.package_horizon(
        handoff, 5, units, policies, root, config, {"canonical_code": True}, samples
    )
    assert key is not None
    loaded = bundles.load_horizon(root / "bundles" / key)
    for roles in loaded.metadata.values():
        assert roles["PRIMARY"]["processing_id"] != roles["FALLBACK"]["processing_id"]
        for metadata in roles.values():
            assert metadata["transform"]["path"] == "transform.json"
            assert metadata["processing"]["sha256"]
    result = loaded.predict(samples["PRIMARY"].slice(0, 2), "PRIMARY")
    assert set(result["tasks"]) == {"direction", "forward_return", "realized_risk"}
    assert len(result["fusion"]) == 2
    with pytest.raises(ExperimentError, match="MODEL_INPUT_CONTRACT_MISMATCH"):
        loaded.predict(samples["FALLBACK"].slice(0, 2), "PRIMARY")
    path = root / "bundles" / key / "horizon.json"
    manifest = __import__("json").loads(path.read_bytes())
    manifest["fusion"]["PRIMARY"]["return_scale"] = 999.0
    path.write_bytes(_json_bytes(manifest))
    with pytest.raises(ExperimentError, match="CHECKSUM_MISMATCH"):
        bundles.load_horizon(root / "bundles" / key)


def test_worker_contract_failure_aborts_parent_instead_of_becoming_failed_trial(tmp_path):
    from tests.models.test_core import contract

    module = api("search")
    config = api("contracts").CandidateConfig(resources={"trial_timeout_seconds": 60})
    store = api("artifacts").Checkpoints(tmp_path / "checkpoints")
    corrupt = tmp_path / "corrupt.parquet"
    corrupt.write_bytes(b"corrupted data")
    request = {
        "contract": contract().model_dump(mode="json"),
        "folds": [{"train": str(corrupt), "train_sha256": "0" * 64}],
    }
    with pytest.raises(ExperimentError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        module.execute_unit(request, store, "contract-violation", config)
    assert store.load("contract-violation") is None


def test_partial_summary_is_resumable_until_completion_marker_exists(tmp_path):
    module = api("artifacts")
    (tmp_path / "summary.json").write_bytes(_json_bytes({"status": "interrupted"}))
    assert module.completed(tmp_path) is None
    module.publish_completion(tmp_path, {"status": "RESEARCH_COMPLETE_NO_ELIGIBLE_BUNDLES"})
    assert module.completed(tmp_path)["status"] == "RESEARCH_COMPLETE_NO_ELIGIBLE_BUNDLES"
    (tmp_path / "summary.json").write_bytes(b"corrupt")
    with pytest.raises(ExperimentError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        module.completed(tmp_path)


def test_failed_final_tracking_does_not_mark_generation_complete(tmp_path):
    module = api("artifacts")

    def interrupted():
        assert module.completed(tmp_path) is None
        raise RuntimeError("tracking interrupted")

    with pytest.raises(RuntimeError):
        module.publish_completion(tmp_path, {"status": "research"}, before_commit=interrupted)
    assert module.completed(tmp_path) is None
    module.publish_completion(tmp_path, {"status": "research"}, before_commit=lambda: None)
    assert module.completed(tmp_path)["status"] == "research"


def test_interrupted_cache_write_preserves_old_complete_cache(tmp_path, monkeypatch):
    module = api("artifacts")
    path = tmp_path / "cache.parquet"
    module.write_cache(path, pa.table({"x": [1, 2]}))
    previous = path.read_bytes()

    def partial(table, target, **kwargs):
        target.write_bytes(b"incomplete")
        raise RuntimeError("interrupted")

    monkeypatch.setattr(module.pq, "write_table", partial)
    with pytest.raises(RuntimeError):
        module.write_cache(path, pa.table({"x": [3]}))
    assert path.read_bytes() == previous
    assert not list(tmp_path.glob(".cache-*"))


def test_global_resource_exhaustion_is_persisted_research_outcome(tmp_path, monkeypatch):
    from tests.models.support import accepted_package

    module = api("runner")
    dataset, package = accepted_package(tmp_path)
    config = api("contracts").CandidateConfig(lightgbm_trials=1, xgboost_trials=1)
    config_path = tmp_path / "candidate.json"
    config_path.write_bytes(_json_bytes(config.model_dump(mode="json")))

    def exhausted(*args):
        raise ExperimentError("RESOURCE_BUDGET_EXCEEDED")

    monkeypatch.setattr(module.search, "search", exhausted)
    result = module.run(dataset, package, config_path, tmp_path / "output", tmp_path / "tracking")
    assert result["status"] == "PARTIAL_RESEARCH"
    assert len(result["units"]) == 6
    assert all(u["status"] == "RESOURCE_BUDGET_EXCEEDED" for u in result["units"])
    assert result["oos_state"] == "SEALED/NOT_EVALUATED"


def test_mlflow_fit_logs_complete_fold_evidence_as_one_artifact(tmp_path):
    import json

    module = api("tracking")
    tracker = module.CandidateTracker(
        tmp_path / "mlruns", "compact-tracking-test", {"canonical_code": False}
    )
    receipt = {
        "status": "PASS",
        "resources": {"elapsed_seconds": 1.0, "peak_rss_bytes": 1024},
        "folds": [
            {"fold_id": "first", "status": "PASS", "loss": 1.0, "best_iteration": 3},
            {"fold_id": "last", "status": "PASS", "loss": 0.9, "best_iteration": 4},
        ],
    }
    tracker.fit("direction-h5-PRIMARY-lightgbm", "fit-test", receipt)
    runs = tracker.client.search_runs(
        [tracker.experiment], filter_string="tags.checkpoint_id = 'fit-test'"
    )
    assert len(runs) == 1
    paths = tracker.client.list_artifacts(runs[0].info.run_id)
    assert [p.path for p in paths] == ["fit.json"]
    downloaded = tracker.client.download_artifacts(runs[0].info.run_id, "fit.json")
    assert json.loads(__import__("pathlib").Path(downloaded).read_bytes()) == receipt


def test_mlflow_resume_repairs_interrupted_checkpoint_logging(tmp_path):
    module = api("tracking")
    first = module.CandidateTracker(
        tmp_path / "mlruns", "resume-logging", {"canonical_code": False}
    )
    first.record("direction-h5-PRIMARY-lightgbm", "first", "PASS", {}, {})
    interrupted = first.client.create_run(
        first.experiment,
        tags={
            "mlflow.parentRunId": first.units["direction-h5-PRIMARY-lightgbm"],
            "checkpoint_id": "interrupted",
            "generation_run_id": first.parent,
            "status": "PASS",
        },
    ).info.run_id
    resumed = module.CandidateTracker(
        tmp_path / "mlruns", "resume-logging", {"canonical_code": False}
    )
    assert resumed.parent == first.parent
    resumed.record(
        "direction-h5-PRIMARY-lightgbm", "interrupted", "PASS", {"seed": 42}, {"loss": 0.9}
    )
    repaired = resumed.client.get_run(interrupted)
    assert repaired.info.status == "FINISHED"
    assert repaired.data.params["seed"] == "42" and repaired.data.metrics["loss"] == 0.9


def test_mlflow_finish_closes_prior_generation_parents_without_refitting(tmp_path):
    module = api("tracking")
    first = module.CandidateTracker(tmp_path / "mlruns", "resume-finish", {"canonical_code": False})
    first.record("direction-h5-PRIMARY-lightgbm", "complete", "PASS", {}, {})
    old_parent = first.units["direction-h5-PRIMARY-lightgbm"]
    assert first.client.get_run(old_parent).info.status == "RUNNING"
    resumed = module.CandidateTracker(
        tmp_path / "mlruns", "resume-finish", {"canonical_code": False}
    )
    assert not resumed.units
    root = tmp_path / "generation"
    root.mkdir()
    for name in (
        "summary.json",
        "report.md",
        "checksums.json",
        "config.json",
        "lineage.json",
        "identity.json",
        "fold-manifest.json",
        "contracts.json",
        "processing.json",
        "oos-seal.json",
    ):
        (root / name).write_text("{}")
    resumed.finish(root)
    assert resumed.client.get_run(old_parent).info.status == "FINISHED"


def test_worker_resource_receipt_includes_windows_python_descendants(tmp_path):
    module = api("resources")
    receipt = module.run_process(
        ["-c", "import time; payload = bytearray(64 * 1024 * 1024); time.sleep(0.5)"],
        tmp_path,
        api("contracts").ResourceConfig(trial_timeout_seconds=10),
    )
    assert receipt["peak_rss_bytes"] >= 64 * 1024 * 1024
