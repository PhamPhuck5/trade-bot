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


def verifier_module():
    import importlib.util

    script = Path(__file__).parents[3] / "scripts/verify_phase055_acceptance.py"
    spec = importlib.util.spec_from_file_location("phase055_verifier_fix", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def payment_publication(tmp_path, inputs, *, coverage_complete=True):
    import json
    from hashlib import sha256

    import pyarrow.parquet as pq

    from predict_engine.simulation.artifacts import canonical, file_digest

    root = tmp_path / "payments"
    root.mkdir()
    events_schema = pa.schema(
        [
            pa.field("instrument", pa.string(), nullable=False),
            pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("available_time", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("rate", pa.float64(), nullable=False),
            pa.field("source_ref", pa.string(), nullable=False),
        ],
        metadata={b"schema_version": b"1", b"kind": b"funding_events_v1"},
    )
    coverage_schema = pa.schema(
        [
            pa.field("instrument", pa.string(), nullable=False),
            pa.field("start", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("end", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("complete", pa.bool_(), nullable=False),
            pa.field("source_ref", pa.string(), nullable=False),
            pa.field("event_count", pa.int64(), nullable=False),
        ],
        metadata={b"schema_version": b"1", b"kind": b"funding_coverage_v1"},
    )
    events = [
        dict(
            instrument="BTC",
            event_time=inputs.fold.validation_start + timedelta(minutes=1),
            available_time=inputs.fold.validation_start + timedelta(minutes=1),
            rate=0.001,
            source_ref="payments-fixture",
        )
    ]
    coverage = [
        dict(
            instrument="BTC",
            start=inputs.fold.validation_start,
            end=inputs.fold.validation_end,
            complete=coverage_complete,
            source_ref="payments-fixture",
            event_count=1,
        )
    ]
    pq.write_table(pa.Table.from_pylist(events, schema=events_schema), root / "events.parquet")
    pq.write_table(
        pa.Table.from_pylist(coverage, schema=coverage_schema), root / "coverage.parquet"
    )
    body = dict(
        schema_version=1,
        dataset_id=inputs.lineage.dataset_id,
        dataset_sha256=inputs.lineage.dataset_sha256,
        fold_manifest_sha256=inputs.lineage.fold_manifest_sha256,
        universe=list(inputs.universe),
        source_ref="payments-fixture",
        start=inputs.fold.validation_start.isoformat(),
        end=inputs.fold.validation_end.isoformat(),
        locked_oos_state="SEALED/NOT_EVALUATED",
        files={name: file_digest(root / name) for name in ("events.parquet", "coverage.parquet")},
    )

    def reseal():
        value = (
            json.loads((root / "manifest.json").read_bytes())
            if (root / "manifest.json").exists()
            else body
        )
        value.pop("artifact_id", None)
        value["files"] = {
            name: file_digest(root / name) for name in ("events.parquet", "coverage.parquet")
        }
        value["artifact_id"] = sha256(canonical(value)).hexdigest()
        (root / "manifest.json").write_bytes(canonical(value))
        checksums = {
            name: file_digest(root / name)
            for name in ("manifest.json", "events.parquet", "coverage.parquet")
        }
        (root / "checksums.json").write_bytes(canonical(checksums))

    reseal()
    return root, reseal


def funding_handoff(inputs):
    from types import SimpleNamespace

    return SimpleNamespace(
        phase04=SimpleNamespace(
            ref=SimpleNamespace(
                manifest=SimpleNamespace(
                    dataset_id=inputs.lineage.dataset_id,
                    parquet_sha256=inputs.lineage.dataset_sha256,
                )
            ),
            seal=SimpleNamespace(start=inputs.fold.sealed_start),
            checksums={"fold-manifest.json": inputs.lineage.fold_manifest_sha256},
        ),
        evidence=[],
    )


def test_payment_publication_injected_with_checked_lineage(tmp_path, monkeypatch):
    from predict_engine.simulation.replay_source import prepare_replay
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    root, _ = payment_publication(tmp_path, inputs)
    monkeypatch.setattr(
        "predict_engine.simulation.replay_source._prepare_replay", lambda *_: (inputs,)
    )
    prepared = prepare_replay(funding_handoff(inputs), policy.config, funding_artifact=root)
    assert len(prepared[0].funding) == 1 and prepared[0].funding_coverage[0].complete
    assert prepared[0].lineage.funding_artifact_id
    assert prepared[0].lineage.funding_artifact_sha256
    assert not prepare_replay(funding_handoff(inputs), policy.config)[0].funding_coverage


@pytest.mark.parametrize(
    "bad", ["checksum", "identity", "schema", "utc", "seal", "coverage", "ref", "duplicate"]
)
def test_payment_publication_rejections(tmp_path, bad):
    import json

    import pyarrow.parquet as pq

    from predict_engine.simulation.replay_source import load_funding_artifact
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    root, reseal = payment_publication(tmp_path, inputs)
    if bad == "checksum":
        (root / "events.parquet").write_bytes(b"changed")
    elif bad == "identity":
        value = json.loads((root / "manifest.json").read_bytes())
        value["dataset_sha256"] = "d" * 64
        (root / "manifest.json").write_text(json.dumps(value))
        reseal()
    elif bad == "coverage":
        table = pq.read_table(root / "coverage.parquet")
        values = table.to_pylist()
        values[0]["event_count"] = 0
        pq.write_table(pa.Table.from_pylist(values, schema=table.schema), root / "coverage.parquet")
        reseal()
    else:
        table = pq.read_table(root / "events.parquet")
        values = table.to_pylist()
        if bad == "ref":
            values[0]["source_ref"] = "other"
        if bad == "duplicate":
            values.append(values[0])
        if bad == "seal":
            values[0]["event_time"] = inputs.fold.sealed_start
        if bad == "schema":
            table = table.set_column(
                table.schema.get_field_index("rate"), "rate", pa.array([".001"])
            )
        elif bad == "utc":
            table = table.set_column(
                table.schema.get_field_index("event_time"),
                "event_time",
                pa.array([values[0]["event_time"].replace(tzinfo=None)], type=pa.timestamp("us")),
            )
        else:
            table = pa.Table.from_pylist(values, schema=table.schema)
        pq.write_table(table, root / "events.parquet")
        reseal()
    with pytest.raises(SimulationError):
        load_funding_artifact(root, funding_handoff(inputs), policy.config)


@pytest.mark.parametrize(
    "change", ["dataset", "bundle", "prediction", "fold", "universe", "horizon"]
)
def test_independent_verifier_binds_declared_sources(tmp_path, change):
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case()
    root = run_simulation((inputs,), policy.config, tmp_path, {})
    if change in ("dataset", "bundle", "prediction"):
        field = {
            "dataset": "dataset_sha256",
            "bundle": "bundle_sha256",
            "prediction": "prediction_source_ref",
        }[change]
        altered = inputs.model_copy(
            update={"lineage": inputs.lineage.model_copy(update={field: "d" * 64})}
        )
    elif change == "fold":
        altered = inputs.model_copy(
            update={
                "fold": inputs.fold.model_copy(
                    update={"train_end": inputs.fold.train_end - timedelta(days=1)}
                )
            }
        )
    elif change == "universe":
        altered = inputs.model_copy(update={"universe": ("BTC", "ETH")})
    else:
        altered = inputs.model_copy(update={"horizon_minutes": 2})
    with pytest.raises(SimulationError):
        verifier_module().verify_artifact(root, (altered,))


@pytest.mark.parametrize("missing", ["funding", "valuation"])
def test_verifier_rejects_false_complete_missing_economics(tmp_path, monkeypatch, missing):
    import json

    import pyarrow.parquet as pq

    from predict_engine.simulation.artifacts import load_policy_artifact
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(
        coverage=missing != "funding",
        prices=(100.0, None, 110.0, 110.0, 110.0)
        if missing == "valuation"
        else (100.0, 110.0, 110.0, 110.0, 110.0),
    )
    root = run_simulation((inputs,), policy.config, tmp_path, {})
    verifier = verifier_module()
    manifest = load_policy_artifact(root)
    assert verifier.verify_artifact(root, (inputs,))["source_prices_verified"]
    monkeypatch.setattr(verifier, "load_policy_artifact", lambda _: manifest)
    for name in ("development_ledger.parquet", "development_equity.parquet"):
        path = root / name
        table = pq.read_table(path)
        values = table.to_pylist()
        for row in values:
            row["economic_complete"] = True
            if name == "development_ledger.parquet":
                row["reasons"] = []
                row["evidence_context"] = []
            else:
                row["equity"] = row["known_equity"]
                row["net_pnl"] = row["market_pnl"] - row["cost"] + row["funding_pnl"]
        pq.write_table(pa.Table.from_pylist(values, schema=table.schema), path)
    path = root / "accounting_reconciliation.json"
    value = json.loads(path.read_bytes())
    for row in value["paths"]:
        row["economic_complete"] = True
        row["market_pnl"] = row["known_market_pnl"]
        row["funding_pnl"] = row["known_funding_pnl"]
        row["net_pnl"] = row["known_market_pnl"] - row["cost"] + row["known_funding_pnl"]
    path.write_text(json.dumps(value))
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        verifier.verify_artifact(root, (inputs,))


def test_prepare_replay_checks_all_returned_boundaries(monkeypatch):
    from predict_engine.simulation.replay_source import prepare_replay
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case()
    next_bar = inputs.bars[-1].model_copy(
        update={
            "bar_start": inputs.fold.validation_end,
            "available_time": inputs.fold.validation_end + timedelta(minutes=1),
        }
    )
    altered = inputs.model_copy(update={"bars": (*inputs.bars, next_bar)})
    monkeypatch.setattr(
        "predict_engine.simulation.replay_source._prepare_replay", lambda *_: (altered,)
    )
    with pytest.raises(SimulationError, match="FOLD_MANIFEST_MISMATCH"):
        prepare_replay(funding_handoff(inputs), policy.config)


def test_zero_payment_schedule_requires_explicit_complete_attestation(tmp_path, monkeypatch):
    import pyarrow.parquet as pq

    from predict_engine.simulation.replay_source import prepare_replay
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    root, reseal = payment_publication(tmp_path, inputs)
    table = pq.read_table(root / "events.parquet")
    pq.write_table(table.slice(0, 0), root / "events.parquet")
    table = pq.read_table(root / "coverage.parquet")
    values = table.to_pylist()
    values[0]["event_count"] = 0
    pq.write_table(pa.Table.from_pylist(values, schema=table.schema), root / "coverage.parquet")
    reseal()
    monkeypatch.setattr(
        "predict_engine.simulation.replay_source._prepare_replay", lambda *_: (inputs,)
    )
    prepared = prepare_replay(funding_handoff(inputs), policy.config, funding_artifact=root)
    assert not prepared[0].funding and prepared[0].funding_coverage[0].complete


def test_funded_verifier_preserves_fill_then_half_open_payments(tmp_path, monkeypatch):
    import pyarrow.parquet as pq

    from predict_engine.simulation.replay_source import prepare_replay
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    root, reseal = payment_publication(tmp_path, inputs)
    table = pq.read_table(root / "events.parquet")
    values = table.to_pylist()
    for offset in (timedelta(minutes=1, seconds=30), timedelta(minutes=2)):
        time = inputs.fold.validation_start + offset
        values.append({**values[0], "event_time": time, "available_time": time, "rate": 0.002})
    pq.write_table(pa.Table.from_pylist(values, schema=table.schema), root / "events.parquet")
    table = pq.read_table(root / "coverage.parquet")
    cover = table.to_pylist()
    cover[0]["event_count"] = 3
    pq.write_table(pa.Table.from_pylist(cover, schema=table.schema), root / "coverage.parquet")
    reseal()
    monkeypatch.setattr(
        "predict_engine.simulation.replay_source._prepare_replay", lambda *_: (inputs,)
    )
    prepared = prepare_replay(funding_handoff(inputs), policy.config, funding_artifact=root)
    artifact = run_simulation(prepared, policy.config, tmp_path / "sim", {})
    assert verifier_module().verify_artifact(artifact, prepared)["source_economics_verified"]
    ledger = pq.read_table(artifact / "development_ledger.parquet").to_pylist()
    assert sum(r["funding_pnl"] for r in ledger if r["threshold"] == 0.2) == pytest.approx(-0.003)
    closing = [
        r
        for r in ledger
        if r["threshold"] == 0.2
        and r["event_time"] == inputs.fold.validation_start + timedelta(minutes=2)
    ]
    assert all(r["funding_pnl"] == 0 for r in closing)


def test_partial_payment_coverage_stays_unknown_in_independent_verifier(tmp_path, monkeypatch):
    from predict_engine.simulation.replay_source import prepare_replay
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    root, _ = payment_publication(tmp_path, inputs, coverage_complete=False)
    monkeypatch.setattr(
        "predict_engine.simulation.replay_source._prepare_replay", lambda *_: (inputs,)
    )
    prepared = prepare_replay(funding_handoff(inputs), policy.config, funding_artifact=root)
    artifact = run_simulation(prepared, policy.config, tmp_path / "sim", {})
    assert verifier_module().verify_artifact(artifact, prepared)["source_economics_verified"]
    assert "FUNDING_DATA_UNAVAILABLE" in (artifact / "omissions.jsonl").read_text()


def test_terminal_bar_retained_without_next_fold_observation():
    from predict_engine.simulation.replay_source import execution_bars
    from tests.unit.simulation.test_simulator import case

    inputs, _ = case()
    end = inputs.fold.validation_end
    bars = execution_bars(
        [
            {
                "symbol": "BTC",
                "decision_time": end - timedelta(minutes=1),
                "horizon_minutes": 1,
                "entry_price": "100",
                "exit_price": "101",
            }
        ],
        inputs.fold.sealed_start,
        maximum_start=end - timedelta(minutes=1),
    )
    assert len(bars) == 1
    assert bars[0].bar_start == end - timedelta(minutes=1) and bars[0].available_time == end


def test_verifier_requires_missing_economics_omission(tmp_path, monkeypatch):
    from predict_engine.simulation.artifacts import load_policy_artifact
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    artifact = run_simulation((inputs,), policy.config, tmp_path, {})
    manifest = load_policy_artifact(artifact)
    verifier = verifier_module()
    monkeypatch.setattr(verifier, "load_policy_artifact", lambda _: manifest)
    (artifact / "omissions.jsonl").write_text("")
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        verifier.verify_artifact(artifact, (inputs,))


def test_missing_funding_equity_stays_incomplete_after_position_closes(tmp_path, monkeypatch):
    import pyarrow.parquet as pq

    from predict_engine.simulation.artifacts import load_policy_artifact
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    artifact = run_simulation((inputs,), policy.config, tmp_path, {})
    verifier = verifier_module()
    manifest = load_policy_artifact(artifact)
    monkeypatch.setattr(verifier, "load_policy_artifact", lambda _: manifest)
    path = artifact / "development_equity.parquet"
    table = pq.read_table(path)
    values = table.to_pylist()
    for row in values:
        if row["event_time"] >= inputs.fold.validation_start + timedelta(minutes=2):
            row["economic_complete"] = True
            row["equity"] = row["known_equity"]
            row["net_pnl"] = row["market_pnl"] - row["cost"] + row["funding_pnl"]
    pq.write_table(pa.Table.from_pylist(values, schema=table.schema), path)
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        verifier.verify_artifact(artifact, (inputs,))


def test_spot_does_not_require_or_accrue_perpetual_payment_evidence(tmp_path):
    import json

    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False, funding=((1, 0.001),))
    inputs = inputs.model_copy(
        update={
            "predictions": tuple(
                p.model_copy(update={"market_type": "spot"}) for p in inputs.predictions
            )
        }
    )
    artifact = run_simulation((inputs,), policy.config, tmp_path, {})
    assert verifier_module().verify_artifact(artifact, (inputs,))["source_economics_verified"]
    reconciliations = json.loads((artifact / "accounting_reconciliation.json").read_bytes())[
        "paths"
    ]
    assert all(r["economic_complete"] and r["funding_pnl"] == 0 for r in reconciliations)


@pytest.mark.parametrize("target", ["equity", "reconciliation", "candidate"])
def test_unknown_economics_rejects_numeric_net_claims(tmp_path, monkeypatch, target):
    import json

    import pyarrow.parquet as pq

    from predict_engine.simulation.artifacts import load_policy_artifact
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    artifact = run_simulation((inputs,), policy.config, tmp_path, {})
    verifier = verifier_module()
    manifest = load_policy_artifact(artifact)
    monkeypatch.setattr(verifier, "load_policy_artifact", lambda _: manifest)
    if target == "reconciliation":
        path = artifact / "accounting_reconciliation.json"
        value = json.loads(path.read_bytes())
        for row in value["paths"]:
            if not row["economic_complete"]:
                row["net_pnl"] = row["known_market_pnl"] - row["cost"] + row["known_funding_pnl"]
        path.write_text(json.dumps(value))
    else:
        path = artifact / (
            "development_equity.parquet"
            if target == "equity"
            else "policy_candidate_metrics.parquet"
        )
        table = pq.read_table(path)
        values = table.to_pylist()
        for row in values:
            if not row["economic_complete"]:
                if target == "equity":
                    row["net_pnl"] = row["market_pnl"] - row["cost"] + row["funding_pnl"]
                else:
                    row["primary_score"] = 0.0
        pq.write_table(pa.Table.from_pylist(values, schema=table.schema), path)
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        verifier.verify_artifact(artifact, (inputs,))


def test_payment_spans_clipped_to_each_fold_without_cross_fold_events(tmp_path, monkeypatch):
    import json

    import pyarrow.parquet as pq

    from predict_engine.simulation.replay_source import prepare_replay
    from tests.unit.simulation.test_simulator import case

    first, policy = case(coverage=False)
    shift = timedelta(minutes=5)
    second = first.model_copy(
        update={
            "fold": first.fold.model_copy(
                update={
                    "fold_id": "second",
                    "validation_start": first.fold.validation_start + shift,
                    "validation_end": first.fold.validation_end + shift,
                }
            ),
            "predictions": tuple(
                p.model_copy(
                    update={
                        "fold_id": "second",
                        "decision_time": p.decision_time + shift,
                        "available_time": p.available_time + shift,
                    }
                )
                for p in first.predictions
            ),
            "bars": tuple(
                b.model_copy(
                    update={
                        "bar_start": b.bar_start + shift,
                        "available_time": b.available_time + shift,
                    }
                )
                for b in first.bars
            ),
        }
    )
    root, reseal = payment_publication(tmp_path, first)
    value = json.loads((root / "manifest.json").read_bytes())
    value["end"] = second.fold.validation_end.isoformat()
    (root / "manifest.json").write_text(json.dumps(value))
    table = pq.read_table(root / "coverage.parquet")
    rows = table.to_pylist()
    rows[0]["end"] = second.fold.validation_end
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), root / "coverage.parquet")
    reseal()
    monkeypatch.setattr(
        "predict_engine.simulation.replay_source._prepare_replay", lambda *_: (first, second)
    )
    prepared = prepare_replay(funding_handoff(first), policy.config, funding_artifact=root)
    assert len(prepared[0].funding) == 1 and not prepared[1].funding
    assert prepared[0].funding_coverage[0].end == first.fold.validation_end
    assert prepared[1].funding_coverage[0].start == second.fold.validation_start


def test_clipped_multi_instrument_coverage_is_resorted(tmp_path, monkeypatch):
    import json

    import pyarrow.parquet as pq

    from predict_engine.simulation.replay_source import load_funding_artifact, prepare_replay
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    inputs = inputs.model_copy(update={"universe": ("BTC", "ETH")})
    config = policy.config.model_copy(update={"universe": inputs.universe})
    root, reseal = payment_publication(tmp_path, inputs)
    start = inputs.fold.validation_start
    value = json.loads((root / "manifest.json").read_bytes())
    value["start"] = (start - timedelta(minutes=10)).isoformat()
    (root / "manifest.json").write_text(json.dumps(value))
    table = pq.read_table(root / "coverage.parquet")
    btc = table.to_pylist()[0]
    btc["start"] = start - timedelta(minutes=5)
    eth = {**btc, "instrument": "ETH", "start": start - timedelta(minutes=10), "event_count": 0}
    pq.write_table(pa.Table.from_pylist([eth, btc], schema=table.schema), root / "coverage.parquet")
    reseal()
    handoff = funding_handoff(inputs)
    checked = load_funding_artifact(root, handoff, config)
    assert [c.instrument for c in checked.coverage] == ["ETH", "BTC"]
    assert all(c.complete for c in checked.coverage)
    assert len(checked.events) == 1 and checked.events[0].instrument == "BTC"
    monkeypatch.setattr(
        "predict_engine.simulation.replay_source._prepare_replay", lambda *_: (inputs,)
    )
    prepared = prepare_replay(handoff, config, funding_artifact=root)[0]
    assert [(c.start, c.instrument) for c in prepared.funding_coverage] == [
        (start, "BTC"),
        (start, "ETH"),
    ]
    assert all(c.complete for c in prepared.funding_coverage)
    assert prepared.funding == checked.events


def test_independent_verifier_bounds_retained_typed_omission_objects(tmp_path, monkeypatch):
    import weakref

    from predict_engine.simulation.ledger import LedgerRow
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(
        scores=tuple((m, 0.3, "PASS") for m in range(80)),
        prices=(100.0,) * 80,
        coverage=False,
    )
    artifact = run_simulation((inputs,), policy.config, tmp_path, {})
    verifier = verifier_module()
    retained = weakref.WeakSet()

    class RetentionBudget:
        @staticmethod
        def model_validate(value):
            actual = LedgerRow.model_validate(value)
            retained.add(actual)
            if len(retained) > 32:
                raise MemoryError("independent verifier retained too many full omission objects")
            return actual

    # Bound full Pydantic object retention while preserving real typed rows and accounting.
    monkeypatch.setattr(verifier, "LedgerRow", RetentionBudget)
    result = verifier.verify_artifact(artifact, (inputs,))
    assert result["source_prices_verified"] and result["source_economics_verified"]


@pytest.mark.parametrize("defaults", ["explicit", "omitted_zero"])
def test_compact_omission_evidence_preserves_signed_zero_and_utc_equivalence(
    tmp_path, monkeypatch, defaults
):
    import json
    from datetime import timezone

    from predict_engine.simulation.artifacts import load_policy_artifact
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    artifact = run_simulation((inputs,), policy.config, tmp_path, {})
    manifest = load_policy_artifact(artifact)
    verifier = verifier_module()
    monkeypatch.setattr(verifier, "load_policy_artifact", lambda _: manifest)
    changed = []
    for line in (artifact / "omissions.jsonl").read_text().splitlines():
        value = json.loads(line)
        if defaults == "omitted_zero":
            for name in ("turnover", "cost", "market_pnl", "funding_pnl", "net_pnl"):
                if value[name] == 0:
                    value.pop(name)
        for name, number in value.items():
            if isinstance(number, float) and number == 0:
                value[name] = -0.0
        for name in ("event_time", "expiry", "affected_start", "affected_end"):
            if value[name] is not None:
                value[name] = (
                    datetime.fromisoformat(value[name])
                    .astimezone(timezone(timedelta(hours=7)))
                    .isoformat()
                )
        changed.append(json.dumps(value))
    (artifact / "omissions.jsonl").write_text("\n".join(changed) + "\n")
    assert verifier.verify_artifact(artifact, (inputs,))["source_economics_verified"]


@pytest.mark.parametrize("damage", ["threshold", "context", "numeric"])
def test_compact_omission_evidence_still_binds_entire_required_row(tmp_path, monkeypatch, damage):
    import json

    from predict_engine.simulation.artifacts import load_policy_artifact
    from predict_engine.simulation.runner import run_simulation
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    artifact = run_simulation((inputs,), policy.config, tmp_path, {})
    manifest = load_policy_artifact(artifact)
    verifier = verifier_module()
    monkeypatch.setattr(verifier, "load_policy_artifact", lambda _: manifest)
    changed = []
    for line in (artifact / "omissions.jsonl").read_text().splitlines():
        value = json.loads(line)
        if damage == "threshold":
            value["threshold"] = 0.5
        elif damage == "context":
            value["evidence_context"] = []
        else:
            value["market_pnl"] += 0.01
        changed.append(json.dumps(value))
    (artifact / "omissions.jsonl").write_text("\n".join(changed) + "\n")
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        verifier.verify_artifact(artifact, (inputs,))
