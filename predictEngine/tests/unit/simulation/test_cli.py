import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from predict_engine.simulation import cli
from predict_engine.simulation.artifacts import load_policy_artifact
from predict_engine.simulation.contracts import SimulationError
from tests.unit.simulation.test_handoff_replay_source import (
    checked_handoff_fixture as source_fixture,
)
from tests.unit.simulation.test_simulator import case

checked_handoff_fixture = source_fixture


def arguments(tmp_path, config, stage="run", artifact=None):
    path = tmp_path / "config.json"
    path.write_text(config.model_dump_json())
    args = [
        "--dataset",
        "dataset",
        "--phase04",
        "phase4",
        "--phase05",
        "phase5",
        "--config",
        str(path),
        "--output-root",
        str(tmp_path / "outputs"),
        "--stage",
        stage,
        "--code-revision",
        "fixture-revision",
    ]
    if artifact:
        args += ["--artifact", str(artifact)]
    return args


def source_double(monkeypatch, inputs, outcome=None):
    handoff = SimpleNamespace(
        generation_id="generation",
        evidence=[],
        phase04=SimpleNamespace(
            ref=SimpleNamespace(
                manifest=SimpleNamespace(
                    dataset_id=inputs.lineage.dataset_id,
                    target_instruments=["binance:usd_m_perpetual:BTC"],
                )
            )
        ),
        outcome=lambda _: outcome or {"status": "RESOURCE_BUDGET_EXCEEDED"},
    )
    monkeypatch.setattr(cli, "load_research_handoff", lambda *_: handoff)
    monkeypatch.setattr(cli, "prepare_replay", lambda *_args, **_kwargs: (inputs,))
    return handoff


def test_help_and_missing_required_arguments(capsys):
    with pytest.raises(SystemExit) as error:
        cli.main(["--help"])
    assert error.value.code == 0
    assert "--funding-artifact" in capsys.readouterr().out
    with pytest.raises(SystemExit) as error:
        cli.main([])
    assert error.value.code == 2


@pytest.mark.parametrize("value", ['{"horizon_minutes":5}', "{bad", '{"horizon_minutes":true}'])
def test_invalid_config_returns_stable_json_failure(tmp_path, capsys, value):
    _, policy = case()
    args = arguments(tmp_path, policy.config)
    (tmp_path / "config.json").write_text(value)
    assert cli.main(args) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "FAILED",
        "reason": "POLICY_GATE_FAILED",
    }
    assert not (tmp_path / "outputs").exists()


def test_preflight_checks_real_metadata_and_persists_rejection(
    checked_handoff_fixture, tmp_path, capsys, monkeypatch
):
    root, _, _ = checked_handoff_fixture
    _, policy = case()
    args = arguments(tmp_path, policy.config.model_copy(update={"horizon_minutes": 5}), "preflight")
    args[args.index("--phase05") + 1] = str(root)
    from predict_engine.simulation.handoff import load_handoff

    source = load_handoff(Path("unused"), Path("unused"))
    source.ref.manifest.target_instruments = ("binance:usd_m_perpetual:BTC",)
    assert cli.main(args) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["status"] == "DIAGNOSTIC_PARTIAL"
    assert receipt["source_status"] == "RESOURCE_BUDGET_EXCEEDED"
    assert receipt["phase6_eligible"] is False
    assert (
        json.loads(Path(receipt["artifact_path"]).read_bytes())["source_status"]
        == receipt["source_status"]
    )
    assert not list((tmp_path / "outputs").glob("*/development_ledger.parquet"))


def test_tampered_source_is_nonzero_before_publication(checked_handoff_fixture, tmp_path, capsys):
    root, _, _ = checked_handoff_fixture
    (root / "config.json").write_bytes(b"tampered")
    _, policy = case()
    args = arguments(tmp_path, policy.config, "preflight")
    args[args.index("--phase05") + 1] = str(root)
    assert cli.main(args) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "ARTIFACT_CHECKSUM_MISMATCH"
    assert not (tmp_path / "outputs").exists()


def test_run_and_packaged_replay_preserve_diagnostic_missing_net(tmp_path, monkeypatch, capsys):
    inputs, policy = case(coverage=False)
    source_double(monkeypatch, inputs)
    assert cli.main(arguments(tmp_path, policy.config)) == 0
    receipt = json.loads(capsys.readouterr().out)
    root = Path(receipt["artifact_path"])
    manifest = load_policy_artifact(root)
    assert receipt["status"] == manifest["status"] == "DIAGNOSTIC_PARTIAL"
    assert manifest["selected_policy"] is None
    assert manifest["code_revision"] == "fixture-revision"
    assert cli.main(arguments(tmp_path, policy.config, "replay", root)) == 0
    replay = json.loads(capsys.readouterr().out)
    assert replay["replay_verified"] is True
    assert replay["status"] == "DIAGNOSTIC_PARTIAL"
    assert len(list((tmp_path / "outputs").iterdir())) == 1


def test_replay_rejects_changed_checked_input_identity(tmp_path, monkeypatch, capsys):
    inputs, policy = case()
    source_double(monkeypatch, inputs)
    assert cli.main(arguments(tmp_path, policy.config)) == 0
    root = Path(json.loads(capsys.readouterr().out)["artifact_path"])
    changed = inputs.model_copy(
        update={"lineage": inputs.lineage.model_copy(update={"dataset_sha256": "d" * 64})}
    )
    source_double(monkeypatch, changed)
    assert cli.main(arguments(tmp_path, policy.config, "replay", root)) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "DATASET_MANIFEST_MISMATCH"


def test_oos_failure_keeps_exact_code(tmp_path, monkeypatch, capsys):
    inputs, policy = case()
    source_double(monkeypatch, inputs)

    def denied(*args, **kwargs):
        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")

    monkeypatch.setattr(cli, "prepare_replay", denied)
    assert cli.main(arguments(tmp_path, policy.config)) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "LOCKED_OOS_ACCESS_DENIED"
    assert not (tmp_path / "outputs").exists()


@pytest.mark.parametrize("stage", ["run", "replay"])
def test_unavailable_horizon_never_fabricates_empty_strategy_artifact(
    tmp_path, monkeypatch, capsys, stage
):
    inputs, policy = case()
    source_double(
        monkeypatch,
        inputs,
        {"status": "FUSION_UNAVAILABLE", "reason": "TASK_PAIR_GATE_NOT_PASSED"},
    )
    artifact = tmp_path / "unavailable" if stage == "replay" else None
    assert cli.main(arguments(tmp_path, policy.config, stage, artifact)) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "FUSION_UNAVAILABLE"
    assert not (tmp_path / "outputs").exists()


def test_unavailable_horizon_preflight_persists_checked_rejection(tmp_path, monkeypatch, capsys):
    inputs, policy = case()
    source_double(
        monkeypatch,
        inputs,
        {"status": "FUSION_UNAVAILABLE", "reason": "TASK_PAIR_GATE_NOT_PASSED"},
    )
    assert cli.main(arguments(tmp_path, policy.config, "preflight")) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["source_status"] == "FUSION_UNAVAILABLE"
    persisted = json.loads(Path(receipt["artifact_path"]).read_bytes())
    assert persisted["source_reason"] == "TASK_PAIR_GATE_NOT_PASSED"
    assert persisted["status"] == "DIAGNOSTIC_PARTIAL"
    assert not list((tmp_path / "outputs").glob("*/development_ledger.parquet"))


@pytest.mark.parametrize(
    "stage, extra",
    [
        ("replay", []),
        ("run", ["--artifact", "unused"]),
        ("preflight", ["--funding-artifact", "unused"]),
    ],
)
def test_invalid_stage_arguments_rejected_before_sources(tmp_path, stage, extra):
    _, policy = case()
    with pytest.raises(SystemExit) as error:
        cli.main(arguments(tmp_path, policy.config, stage) + extra)
    assert error.value.code == 2


def test_replay_rejects_tampered_publication(tmp_path, monkeypatch, capsys):
    inputs, policy = case()
    source_double(monkeypatch, inputs)
    assert cli.main(arguments(tmp_path, policy.config)) == 0
    root = Path(json.loads(capsys.readouterr().out)["artifact_path"])
    (root / "omissions.jsonl").write_bytes(b"tampered")
    assert cli.main(arguments(tmp_path, policy.config, "replay", root)) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "ARTIFACT_CHECKSUM_MISMATCH"


def test_replay_rejects_changed_prices(tmp_path, monkeypatch, capsys):
    inputs, policy = case()
    source_double(monkeypatch, inputs)
    assert cli.main(arguments(tmp_path, policy.config)) == 0
    root = Path(json.loads(capsys.readouterr().out)["artifact_path"])
    changed = inputs.model_copy(
        update={"bars": tuple(b.model_copy(update={"vwap": 150.0}) for b in inputs.bars)}
    )
    source_double(monkeypatch, changed)
    assert cli.main(arguments(tmp_path, policy.config, "replay", root)) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "ACCOUNTING_RECONCILIATION_FAILED"


def test_supplied_payment_artifact_is_checked_by_run_boundary(tmp_path, monkeypatch, capsys):
    inputs, policy = case()
    source_double(monkeypatch, inputs)

    def checked(*args, funding_artifact=None):
        if funding_artifact != tmp_path / "missing-payment-publication":
            raise AssertionError("lost payment artifact")
        raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")

    monkeypatch.setattr(cli, "prepare_replay", checked)
    args = arguments(tmp_path, policy.config) + [
        "--funding-artifact",
        str(tmp_path / "missing-payment-publication"),
    ]
    assert cli.main(args) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "ARTIFACT_CHECKSUM_MISMATCH"


def test_preflight_rejects_context_universe(tmp_path, monkeypatch, capsys):
    inputs, policy = case()
    source_double(monkeypatch, inputs)
    config = policy.config.model_copy(update={"universe": ("BTC", "ETH")})
    assert cli.main(arguments(tmp_path, config, "preflight")) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "DATASET_MANIFEST_MISMATCH"


def test_replay_binds_checked_fold_fusion_and_calibration_evidence(tmp_path, monkeypatch, capsys):
    inputs, policy = case()
    source = source_double(monkeypatch, inputs)
    assert cli.main(arguments(tmp_path, policy.config)) == 0
    root = Path(json.loads(capsys.readouterr().out)["artifact_path"])
    source.evidence.append({"fold_id": "changed-training-population"})
    assert cli.main(arguments(tmp_path, policy.config, "replay", root)) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "BUNDLE_MANIFEST_MISMATCH"
