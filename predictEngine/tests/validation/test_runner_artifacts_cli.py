from __future__ import annotations

import json

import pyarrow as pa
import pytest

from predict_engine.validation.contracts import EvaluationResult, LockedOOSReceipt
from tests.validation.support import fixture_manifest, fixture_prediction, utc
from tests.validation.test_preflight_lifecycle import eligible as eligible


def test_final_destination_conflict_is_rejected_before_unlock_or_scan(
    eligible, tmp_path, monkeypatch
):
    from predict_engine.validation import runner
    from tests.validation.support import ENV_SHA, REVISION
    from tests.validation.test_preflight_lifecycle import frozen

    manifest = frozen(eligible)
    output = tmp_path / "output"
    (output / manifest.evaluation_id).mkdir(parents=True)
    monkeypatch.setattr(runner, "freeze_comparators", lambda *a, **k: eligible.comparators)
    monkeypatch.setattr(
        runner, "unlock", lambda *a, **k: pytest.fail("known publication conflict consumed OOS")
    )
    with pytest.raises(ValueError, match="ARTIFACT_ALREADY_EXISTS"):
        runner.run_evaluation(
            eligible.request,
            eligible.roots,
            tmp_path / "registry",
            output,
            current_revision=REVISION,
            environment_checksum=ENV_SHA,
            revision_clean=True,
        )


def test_installed_environment_identity_uses_explicit_lock_not_module_ancestor(
    tmp_path, monkeypatch
):
    from predict_engine.validation import cli

    lock = tmp_path / "uv.lock"
    lock.write_bytes(b"declared-test-lock")
    monkeypatch.setattr(
        cli, "__file__", str(tmp_path / "site-packages/predict_engine/validation/cli.py")
    )
    assert len(cli.current_environment(lock)) == 64


def test_wheel_cli_preflight_from_non_git_directory_checks_explicit_source_and_lock(tmp_path):
    import os
    import subprocess
    import sys
    from pathlib import Path

    from tests.validation.support import fixture_request

    project = Path(__file__).resolve().parents[2]
    distribution = tmp_path / "dist"
    built = subprocess.run(
        ["uv", "build", "--offline", "--wheel", "--out-dir", str(distribution)],
        cwd=project,
        capture_output=True,
        text=True,
    )
    assert built.returncode == 0, built.stderr
    (wheel,) = distribution.glob("*.whl")
    target = tmp_path / "installed"
    installed = subprocess.run(
        ["uv", "pip", "install", "--offline", "--no-deps", "--target", str(target), str(wheel)],
        capture_output=True,
        text=True,
    )
    assert installed.returncode == 0, installed.stderr
    config = tmp_path / "request.json"
    config.write_text(fixture_request().model_dump_json())
    environment = dict(os.environ, PYTHONPATH=str(target))
    command = [
        sys.executable,
        "-m",
        "predict_engine.validation.cli",
        "--stage",
        "preflight",
        "--dataset",
        str(tmp_path / "dataset"),
        "--phase04",
        str(tmp_path / "p4"),
        "--phase05",
        str(tmp_path / "p5"),
        "--policy",
        str(tmp_path / "policy"),
        "--config",
        str(config),
        "--registry",
        str(tmp_path / "registry"),
        "--output-root",
        str(tmp_path / "outputs"),
        "--source-root",
        str(project),
        "--environment-lock",
        str(project / "uv.lock"),
    ]
    completed = subprocess.run(
        command, cwd=tmp_path, env=environment, capture_output=True, text=True
    )
    assert completed.returncode == 1, completed.stderr
    assert json.loads(completed.stdout)["status"] == "BLOCKED"
    assert list((tmp_path / "outputs").glob("preflight-*/preflight.json"))


def result_fixture():
    manifest = fixture_manifest()
    receipt = LockedOOSReceipt(
        receipt_id="a" * 64,
        evaluation_id=manifest.evaluation_id,
        manifest_sha256="a" * 64,
        locked_oos=manifest.locked_oos,
        source_checksums=manifest.source_snapshots,
        timestamp=utc(3),
        prior_state="SEALED/NOT_EVALUATED",
        new_state="CONSUMED",
        consumed_scopes=[
            dict(
                source=manifest.source_snapshots[0],
                universe=manifest.universe,
                start=manifest.locked_oos.start,
                end=manifest.locked_oos.end,
            )
        ],
    )
    from predict_engine.validation.lifecycle import _digest

    receipt_payload = receipt.model_dump(mode="json", exclude={"receipt_id"})
    receipt_payload["manifest_sha256"] = _digest(manifest.model_dump(mode="json"))
    receipt = LockedOOSReceipt.model_validate(
        receipt_payload | {"receipt_id": _digest(receipt_payload)}
    )
    names = (
        "oos_predictions",
        "predictive_metrics",
        "event_study_metrics",
        "backtest_ledger",
        "equity_daily",
        "contracted_degradation_comparison",
        "stress_results",
    )
    tables = {
        n: pa.Table.from_pylist([dict(horizon_minutes=7, status="OOS_INCONCLUSIVE")]) for n in names
    }
    tables["oos_predictions"] = pa.Table.from_pylist([fixture_prediction().model_dump(mode="json")])
    return EvaluationResult(
        manifest=manifest,
        receipt=receipt,
        tables=tables,
        decisions=dict(status="OOS_INCONCLUSIVE", economic=[]),
        omissions=(),
        provenance="FIRST_LOCKED_OOS",
        original_receipt_id=receipt.receipt_id,
    )


def test_exact_seventeen_immutable_files_and_checked_roundtrip(tmp_path):
    from predict_engine.validation.artifacts import (
        EXPECTED_FILES,
        load_evaluation,
        write_evaluation,
    )

    result = result_fixture()
    root = write_evaluation(result, tmp_path)
    assert {p.name for p in root.iterdir()} == EXPECTED_FILES
    actual = load_evaluation(root)
    assert actual.manifest == result.manifest
    assert (
        actual.tables["oos_predictions"].to_pylist() == result.tables["oos_predictions"].to_pylist()
    )
    assert actual.provenance == "FIRST_LOCKED_OOS"
    with pytest.raises(ValueError, match="ARTIFACT_ALREADY_EXISTS"):
        write_evaluation(result, tmp_path)
    (root / "report.html").write_text("tamper")
    with pytest.raises(ValueError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        load_evaluation(root)


def test_preflight_receipt_has_no_fabricated_oos_package(tmp_path):
    from predict_engine.validation.artifacts import write_preflight_receipt
    from predict_engine.validation.preflight import preflight
    from tests.validation.support import ENV_SHA, REVISION, fixture_request

    request = fixture_request()
    result = preflight(
        request, {}, current_revision=REVISION, environment_checksum=ENV_SHA, revision_clean=True
    )
    root = write_preflight_receipt(result, request, tmp_path)
    receipt = json.loads((root / "preflight.json").read_bytes())
    assert receipt["locked_oos_state"] == "SEALED/NOT_EVALUATED"
    assert not list(root.glob("*.parquet"))
    assert not (root / "locked_oos_receipt.json").exists()


def test_cli_argument_misuse_is_exit_two_and_blocked_request_is_explicit(tmp_path, capsys):
    from predict_engine.validation.cli import main
    from tests.validation.support import ENV_SHA, REVISION, fixture_request

    with pytest.raises(SystemExit) as exc:
        main([])
    assert exc.value.code == 2
    request = tmp_path / "request.json"
    request.write_text(fixture_request().model_dump_json())
    result = main(
        [
            "--stage",
            "preflight",
            "--dataset",
            str(tmp_path / "dataset"),
            "--phase04",
            str(tmp_path / "p4"),
            "--phase05",
            str(tmp_path / "p5"),
            "--policy",
            str(tmp_path / "policy"),
            "--config",
            str(request),
            "--registry",
            str(tmp_path / "registry"),
            "--output-root",
            str(tmp_path / "output"),
            "--code-revision",
            REVISION,
            "--environment-checksum",
            ENV_SHA,
        ]
    )
    assert result == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "BLOCKED"
    assert payload["locked_oos_state"] == "SEALED/NOT_EVALUATED"
    assert not (tmp_path / "registry").exists()


def test_writer_rejects_receipt_content_identity_before_publication(tmp_path):
    from predict_engine.validation.artifacts import write_evaluation

    result = result_fixture()
    result = result.model_copy(
        update={
            "receipt": result.receipt.model_copy(update={"receipt_id": "f" * 64}),
            "original_receipt_id": "f" * 64,
        }
    )
    with pytest.raises(ValueError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        write_evaluation(result, tmp_path)
    assert not (tmp_path / result.manifest.evaluation_id).exists()
