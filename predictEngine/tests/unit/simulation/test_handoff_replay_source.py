from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest

from predict_engine.simulation.contracts import SimulationError
from predict_engine.simulation.handoff import checked_file, selected_checkpoint
from predict_engine.simulation.replay_source import (
    checked_population,
    direction_probabilities,
    execution_bars,
    path_identity,
)

T = datetime(2026, 1, 1, tzinfo=UTC)


def test_checked_file_detects_changed_and_unlisted_artifact(tmp_path: Path) -> None:
    import hashlib

    (tmp_path / "oof.parquet").write_bytes(b"accepted")
    checksums = {"oof.parquet": hashlib.sha256(b"accepted").hexdigest()}
    assert checked_file(tmp_path, checksums, "oof.parquet").is_file()
    (tmp_path / "oof.parquet").write_bytes(b"changed")
    for ref in ("oof.parquet", "../escape", "final-model.parquet"):
        with pytest.raises(SimulationError, match="ARTIFACT_CHECKSUM_MISMATCH"):
            checked_file(tmp_path, checksums, ref)


def test_canonical_seed_selected_and_final_prediction_rejected() -> None:
    fits = [{"checkpoint": "fit-first"}]
    assert selected_checkpoint({"selected_evidence": {"fits": fits}}) == "fit-first"
    with pytest.raises(SimulationError, match="BUNDLE_MANIFEST_MISMATCH"):
        selected_checkpoint({"selected_evidence": {"fits": [{"checkpoint": "final-model"}]}})


def test_calibration_acceptance_controls_replay_and_warmup_is_explicit() -> None:
    row = {
        "prob_down": 0.2,
        "prob_flat": 0.3,
        "prob_up": 0.5,
        "logit_down": 0.0,
        "logit_flat": 0.0,
        "logit_up": 1.0,
    }
    p, warning = direction_probabilities(row, {"status": "UNCALIBRATED"}, None)
    assert p == (0.2, 0.3, 0.5) and warning == ()
    p, warning = direction_probabilities(
        row, {"status": "CALIBRATED"}, {"status": "CALIBRATION_WARMUP"}
    )
    assert sum(p) == pytest.approx(1)
    assert warning == ("CALIBRATION_WARMUP",)
    with pytest.raises(SimulationError, match="BUNDLE_MANIFEST_MISMATCH"):
        direction_probabilities(row, {"status": "CALIBRATED"}, {"status": "PASS"})


def test_exact_population_rejects_targets_weights_and_role_swaps() -> None:
    row = {
        "base_example_id": "base",
        "feature_variant_id": "variant",
        "decision_time": T,
        "label_end_time": T + timedelta(minutes=6),
        "target_direction": "up",
        "target_forward_return": 0.1,
        "target_realized_risk": 0.2,
        "sample_weight": 1.0,
        "role": "PRIMARY",
        "fold_id": "fold",
        "contract_id": "contract",
        "task": "direction",
    }
    source = pa.Table.from_pylist([row])
    checked_population(
        source,
        source,
        "fold",
        "PRIMARY",
        "direction",
        "contract",
        T,
        T + timedelta(hours=1),
        T + timedelta(days=1),
    )
    for key, value in [
        ("sample_weight", 0.5),
        ("target_forward_return", 0.9),
        ("role", "FALLBACK"),
        ("fold_id", "future"),
        ("contract_id", "other"),
    ]:
        with pytest.raises(SimulationError):
            checked_population(
                pa.Table.from_pylist([{**row, key: value}]),
                source,
                "fold",
                "PRIMARY",
                "direction",
                "contract",
                T,
                T + timedelta(hours=1),
                T + timedelta(days=1),
            )
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        checked_population(
            source, source, "fold", "PRIMARY", "direction", "contract", T, T + timedelta(hours=1), T
        )


def test_execution_observations_require_duplicate_agreement_and_no_interpolation() -> None:
    rows = [
        {
            "symbol": "BTCUSDT",
            "decision_time": T,
            "horizon_minutes": 5,
            "entry_price": "100",
            "exit_price": "101",
        }
    ]
    bars = execution_bars(rows, T + timedelta(days=1))
    assert [b.bar_start for b in bars] == [T, T + timedelta(minutes=5)]
    with pytest.raises(SimulationError, match="EXECUTION_POLICY_UNSUPPORTED"):
        execution_bars(rows + [{**rows[0], "entry_price": "102"}], T + timedelta(days=1))
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        execution_bars(rows, T + timedelta(minutes=6))


def test_synthetic_paths_are_separate_and_unknown_scenario_rejected() -> None:
    assert path_identity({"variant_kind": "natural_gap"}) == "natural"
    a = path_identity(
        {
            "variant_kind": "simulated_gap",
            "missingness_scenario_id": "a",
            "feature_variant_id": "one",
        }
    )
    b = path_identity(
        {
            "variant_kind": "simulated_gap",
            "missingness_scenario_id": "b",
            "feature_variant_id": "two",
        }
    )
    assert a != b and a != "natural"
    with pytest.raises(SimulationError, match="BUNDLE_MANIFEST_MISMATCH"):
        path_identity({"variant_kind": "simulated_gap"})


def test_oof_footer_blocks_sealed_rows_before_materialization(tmp_path, monkeypatch):
    from types import SimpleNamespace

    import pyarrow.parquet as pq

    from predict_engine.simulation.replay_source import _read_oof

    table = pa.Table.from_pylist(
        [
            {
                "fold_id": "fold",
                "role": "PRIMARY",
                "task": "direction",
                "contract_id": "contract",
                "decision_time": T,
                "label_end_time": T + timedelta(minutes=6),
            }
        ]
    )
    path = tmp_path / "oof.parquet"
    pq.write_table(table, path)
    handoff = SimpleNamespace(
        checked_path=lambda _: path, phase04=SimpleNamespace(seal=SimpleNamespace(start=T))
    )
    monkeypatch.setattr(
        "predict_engine.simulation.replay_source.ds.dataset",
        lambda *_a, **_k: pytest.fail("sealed rows materialized"),
    )
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        _read_oof(handoff, "oof.parquet", SimpleNamespace(fold_id="fold"))


def test_unsupported_horizon_preserves_checked_gate_outcome():
    from types import SimpleNamespace

    from predict_engine.simulation.contracts import SimulationConfig
    from predict_engine.simulation.handoff import ResearchHandoff
    from predict_engine.simulation.replay_source import prepare_replay

    source = SimpleNamespace(
        ref=SimpleNamespace(
            manifest=SimpleNamespace(target_instruments=["binance:usd_m_perpetual:BTCUSDT"])
        )
    )
    handoff = ResearchHandoff(
        source,
        Path("."),
        {},
        None,
        "generation",
        {},
        {15: {"status": "FUSION_UNAVAILABLE", "reason": "TASK_PAIR_GATE_NOT_PASSED"}},
        (),
    )
    assert handoff.outcome(15)["reason"] == "TASK_PAIR_GATE_NOT_PASSED"
    with pytest.raises(SimulationError, match="FUSION_UNAVAILABLE"):
        prepare_replay(handoff, SimulationConfig(horizon_minutes=15, universe=("BTCUSDT",)))


def test_independent_verifier_detects_arithmetic_tamper(tmp_path, monkeypatch):
    import importlib.util

    import pyarrow.parquet as pq

    from predict_engine.simulation.artifacts import load_policy_artifact
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    script = Path(__file__).parents[3] / "scripts/verify_phase055_acceptance.py"
    spec = importlib.util.spec_from_file_location("phase055_verifier", script)
    verifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(verifier)
    inputs, policy = case()
    root = run_simulation((inputs,), policy.config, tmp_path, {})
    assert verifier.verify_artifact(root, (inputs,))["source_prices_verified"]
    manifest = load_policy_artifact(root)
    monkeypatch.setattr(verifier, "load_policy_artifact", lambda _: manifest)
    path = root / "development_ledger.parquet"
    table = pq.read_table(path)
    altered = table.to_pylist()
    altered[0]["cost"] += 0.25
    pq.write_table(pa.Table.from_pylist(altered, schema=table.schema), path)
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        verifier.verify_artifact(root, (inputs,))


def test_missing_funding_and_rejected_source_remain_diagnostic(tmp_path):
    from predict_engine.simulation.artifacts import load_policy_artifact
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    inputs = inputs.model_copy(
        update={
            "lineage": inputs.lineage.model_copy(
                update={"source_status": "RESOURCE_BUDGET_EXCEEDED"}
            )
        }
    )
    root = run_simulation((inputs,), policy.config, tmp_path, {})
    manifest = load_policy_artifact(root)
    assert not manifest["phase6_eligible"]
    assert "UPSTREAM_SOURCE_DIAGNOSTIC" in manifest["eligibility_reasons"]
    assert "FUNDING_DATA_UNAVAILABLE" in (root / "omissions.jsonl").read_text()


def test_fold_policy_cannot_accept_future_validation_targets():
    from predict_engine.simulation.replay_source import fit_fold_policy

    train = pa.Table.from_pylist(
        [
            {
                "decision_time": T,
                "label_end_time": T + timedelta(minutes=6),
                "sample_weight": 1.0,
                "target_forward_return": 0.01,
                "target_realized_risk": 0.02,
            }
        ]
    )
    cutoff = T + timedelta(hours=1)
    policy = fit_fold_policy(train, "PRIMARY", cutoff)
    assert policy["return_scale"] == 0.01
    future = pa.Table.from_pylist(
        [
            {
                "decision_time": cutoff,
                "label_end_time": cutoff + timedelta(minutes=6),
                "sample_weight": 1.0,
                "target_forward_return": 999.0,
                "target_realized_risk": 999.0,
            }
        ]
    )
    with pytest.raises(SimulationError, match="FOLD_MANIFEST_MISMATCH"):
        fit_fold_policy(pa.concat_tables([train, future]), "PRIMARY", cutoff)


@pytest.fixture
def checked_handoff_fixture(tmp_path, monkeypatch):
    """Metadata-only publication fixture: no model fitting or inference."""
    from hashlib import sha256
    from types import SimpleNamespace

    from predict_engine.datasets.artifacts import _json_bytes
    from predict_engine.experiments.contracts import ExperimentConfig, canonical_id
    from predict_engine.models.bundles import (
        identity_transform,
        input_interface,
        processing_manifest,
    )
    from predict_engine.models.contracts import CandidateConfig
    from predict_engine.simulation.artifacts import file_digest

    project = Path(__file__).parents[3]
    config = ExperimentConfig.model_validate_json(
        (project / "config/phase04_2026_short_history_v1.json").read_bytes()
    )
    candidate = CandidateConfig()
    root = tmp_path / "candidate"
    root.mkdir()

    def write(relative, value):
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(_json_bytes(value))
        return file_digest(path)

    folds = {"folds": [{"fold_id": "fold"}]}
    seal = {"state": "SEALED/NOT_EVALUATED"}
    source = SimpleNamespace(
        ref=SimpleNamespace(
            manifest=SimpleNamespace(dataset_id="dataset", parquet_sha256="a" * 64)
        ),
        config=config,
        folds=SimpleNamespace(
            model_dump=lambda **_: folds, folds=(SimpleNamespace(fold_id="fold"),)
        ),
        seal=SimpleNamespace(model_dump=lambda **_: seal),
        checksums={"experiment-manifest.json": "b" * 64, "fold-manifest.json": "c" * 64},
    )
    anomaly_path = tmp_path / "anomaly.json"
    anomaly_path.write_text("[]")
    source.checked_path = lambda _: anomaly_path
    monkeypatch.setattr("predict_engine.simulation.handoff.load_handoff", lambda *_: source)
    identity = {
        "dataset_id": "dataset",
        "parquet_sha256": "a" * 64,
        "config_id": canonical_id(candidate),
        "baseline_manifest_sha256": "b" * 64,
        "fold_manifest_sha256": "c" * 64,
    }
    generation = sha256(_json_bytes(identity)).hexdigest()[:24]
    write("config.json", candidate.model_dump(mode="json"))
    write("identity.json", identity)
    write("fold-manifest.json", folds)
    write("oos-seal.json", seal)
    write(
        "summary.json",
        {
            "generation_id": generation,
            "dataset_id": "dataset",
            "lineage": {"canonical_code": True},
            "oos_state": "SEALED/NOT_EVALUATED",
            "horizon_outcomes": [{"horizon_minutes": 5, "status": "NOT_PACKAGED"}],
        },
    )
    bundle = "bundles/horizon-fixture"
    selected = [c for c in config.contracts if c.horizon_minutes == 5]
    contracts = []
    tasks = {}
    for task in ("direction", "forward_return", "realized_risk"):
        tasks[task] = {}
        for role in ("PRIMARY", "FALLBACK"):
            contract = next(c for c in selected if (c.task, c.role) == (task, role))
            contracts.append(contract)
            cid = canonical_id(contract)
            directory = f"{bundle}/{task}/{role}"
            processing = processing_manifest(contract)
            refs = {
                "contract.json": write(
                    f"{directory}/contract.json", contract.model_dump(mode="json")
                ),
                "processing.json": write(f"{directory}/processing.json", processing),
                "transform.json": write(
                    f"{directory}/transform.json", identity_transform(contract)
                ),
            }
            calibration = {
                "status": "UNCALIBRATED",
                "temperature": 1.0,
                "folds": [{"fold_id": "fold", "status": "CALIBRATION_WARMUP", "prior_weight": 0.0}],
            }
            request = {
                "seed": candidate.seeds[0],
                "family": "lightgbm",
                "contract_id": cid,
                "contract": contract.model_dump(mode="json"),
                "generation_id": generation,
                "retain": True,
            }
            request_id = sha256(_json_bytes(request)).hexdigest()
            checkpoint = f"fit-{request_id}"
            write(f"checkpoints/{checkpoint}/request.json", request)
            write(
                f"checkpoints/{checkpoint}/receipt.json",
                {"request_id": request_id, "status": "PASS", "folds": [{"fold_id": "fold"}]},
            )
            write(f"checkpoints/{checkpoint}/fold/oof.parquet", {})
            selection = {
                "contract_id": cid,
                "status": "PASS",
                "task": task,
                "role": role,
                "horizon_minutes": 5,
                "family": "lightgbm",
                "capabilities": {"supported": ["bounded_delay", "partial_core_window"]},
                "selected_evidence": {"fits": [{"checkpoint": checkpoint}]},
            }
            if task == "direction":
                selection["calibration"] = calibration
                write(f"analysis/{task}-h5-{role}/cross-calibrated-oof.parquet", {})
            write(f"analysis/{task}-h5-{role}/selection.json", selection)
            refs["task.json"] = write(
                f"{directory}/task.json",
                {
                    "contract_id": cid,
                    "processing_id": processing["processing_id"],
                    "processing": {"path": "processing.json", "sha256": refs["processing.json"]},
                    "transform": {"path": "transform.json", "sha256": refs["transform.json"]},
                    "calibration": calibration
                    if task == "direction"
                    else {"status": "NOT_APPLICABLE", "temperature": 1.0},
                },
            )
            tasks[task][role] = {"path": f"{task}/{role}", "checksums": refs}
    anomalies = {}
    for role in ("PRIMARY", "FALLBACK"):
        c = next(c for c in selected if c.task == "direction" and c.role == role)
        relative = f"anomaly/{role}.json"
        digest = write(f"{bundle}/{relative}", {"contract": c.model_dump(mode="json")})
        anomalies[role] = {"path": relative, "sha256": digest}
        contracts.append(c)
    write(
        f"{bundle}/horizon.json",
        {
            "dataset_id": "dataset",
            "parquet_sha256": "a" * 64,
            "fold_manifest_sha256": "c" * 64,
            "config_id": identity["config_id"],
            "oos_state": "SEALED/NOT_EVALUATED",
            "horizon_minutes": 5,
            "status": "RESOURCE_BUDGET_EXCEEDED",
            "bundle_id": "horizon-fixture",
            "supported_conditions": ["bounded_delay", "partial_core_window"],
            "tasks": tasks,
            "anomaly": anomalies,
        },
    )
    write(f"{bundle}/input-interface.json", input_interface(tuple(contracts)))
    write(f"{bundle}/input-interface.md", {"checked": True})

    def reseal():
        checksums = {
            p.relative_to(root).as_posix(): file_digest(p)
            for p in root.rglob("*")
            if p.is_file() and p.name not in ("checksums.json", "completion.json")
        }
        write("checksums.json", checksums)
        write(
            "completion.json",
            {"state": "COMPLETED", "checksums_sha256": file_digest(root / "checksums.json")},
        )

    reseal()
    return root, write, reseal


def test_handoff_preserves_resource_rejection_and_all_paired_refs(checked_handoff_fixture):
    from predict_engine.simulation.handoff import load_research_handoff

    root, _, _ = checked_handoff_fixture
    handoff = load_research_handoff(Path("unused"), Path("unused"), root)
    assert len(handoff.units) == 6
    assert handoff.outcome(5)["status"] == "RESOURCE_BUDGET_EXCEEDED"
    assert handoff.units[5, "direction", "PRIMARY"].contract.role == "PRIMARY"


@pytest.mark.parametrize("swap", ["fold", "contract", "processing", "calibration", "interface"])
def test_checked_handoff_rejects_resealed_identity_swaps(checked_handoff_fixture, swap):
    import json

    from predict_engine.simulation.artifacts import file_digest
    from predict_engine.simulation.handoff import load_research_handoff

    root, write, reseal = checked_handoff_fixture
    directory = "bundles/horizon-fixture/direction/PRIMARY"
    if swap == "fold":
        write("fold-manifest.json", {"folds": [{"fold_id": "other"}]})
    elif swap == "contract":
        value = json.loads((root / f"{directory}/contract.json").read_bytes())
        value["implementation_revision"] = "swapped"
        write(f"{directory}/contract.json", value)
    elif swap == "processing":
        value = json.loads((root / f"{directory}/processing.json").read_bytes())
        value["role"] = "FALLBACK"
        write(f"{directory}/processing.json", value)
        task = json.loads((root / f"{directory}/task.json").read_bytes())
        task["processing"]["sha256"] = file_digest(root / f"{directory}/processing.json")
        write(f"{directory}/task.json", task)
    elif swap == "calibration":
        value = json.loads((root / "analysis/direction-h5-PRIMARY/selection.json").read_bytes())
        value["calibration"]["status"] = "CALIBRATED"
        write("analysis/direction-h5-PRIMARY/selection.json", value)
    else:
        value = json.loads((root / "bundles/horizon-fixture/input-interface.json").read_bytes())
        value["contract_ids"].reverse()
        write("bundles/horizon-fixture/input-interface.json", value)
    # Re-sign byte checksums to ensure semantic checks catch a coherently resealed swap.
    manifest = json.loads((root / "bundles/horizon-fixture/horizon.json").read_bytes())
    for name in manifest["tasks"]["direction"]["PRIMARY"]["checksums"]:
        manifest["tasks"]["direction"]["PRIMARY"]["checksums"][name] = file_digest(
            root / f"{directory}/{name}"
        )
    write("bundles/horizon-fixture/horizon.json", manifest)
    reseal()
    with pytest.raises(SimulationError):
        load_research_handoff(Path("unused"), Path("unused"), root)
