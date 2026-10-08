import json

import pyarrow.parquet as pq
import pytest

from predict_engine.simulation.artifacts import (
    EXPECTED_EIGHT_FILES,
    canonical,
    digest,
    load_policy_artifact,
)
from predict_engine.simulation.contracts import SimulationError
from predict_engine.simulation.runner import run_simulation
from tests.unit.simulation.test_selection_artifacts import permissive
from tests.unit.simulation.test_simulator import case


def test_replay_publication_roundtrip_and_immutable(tmp_path):
    inputs, policy = case()
    root = run_simulation((inputs,), policy.config, tmp_path, {"code_revision": "test"})
    loaded = load_policy_artifact(root)
    assert loaded["locked_oos_state"] == "SEALED/NOT_EVALUATED"
    assert loaded["selected_policy"] is None
    assert set(p.name for p in root.iterdir()) == EXPECTED_EIGHT_FILES
    with pytest.raises(ValueError, match="ARTIFACT_ALREADY_EXISTS"):
        run_simulation((inputs,), policy.config, tmp_path, {"code_revision": "test"})
    (root / "omissions.jsonl").write_text("tampered", encoding="utf-8")
    with pytest.raises(ValueError, match="ARTIFACT"):
        load_policy_artifact(root)


def test_diagnostic_source_can_select_but_never_become_eligible(tmp_path):
    inputs, policy = case()
    inputs = inputs.model_copy(
        update={"lineage": inputs.lineage.model_copy(update={"source_status": "RESOURCE_REJECTED"})}
    )
    root = run_simulation((inputs,), permissive(policy), tmp_path, {"code_revision": "test"})
    manifest = load_policy_artifact(root)
    assert manifest["selected_policy"]["threshold"] == 0.3
    assert manifest["phase6_eligible"] is False
    assert "UPSTREAM_SOURCE_DIAGNOSTIC" in manifest["eligibility_reasons"]
    candidates = pq.read_table(root / "policy_candidate_metrics.parquet").to_pylist()
    assert len(candidates) == 5
    assert {row["threshold"] for row in candidates} == set(policy.config.threshold_grid)


def test_missing_economics_cannot_choose_diagnostic_winner(tmp_path):
    inputs, policy = case(coverage=False)
    root = run_simulation((inputs,), permissive(policy), tmp_path, {"code_revision": "test"})
    manifest = load_policy_artifact(root)
    assert manifest["selected_policy"] is None
    rows = pq.read_table(root / "policy_candidate_metrics.parquet").to_pylist()
    assert all(not r["economic_complete"] for r in rows if r["threshold"] <= 0.3)
    assert all(r["primary_score"] is None for r in rows if r["threshold"] <= 0.3)


def test_identity_changes_with_lineage_and_outputs(tmp_path):
    inputs, policy = case()
    first = run_simulation((inputs,), policy.config, tmp_path, {"code_revision": "one"})
    second = run_simulation((inputs,), policy.config, tmp_path, {"code_revision": "two"})
    changed, _ = case(prices=(100.0, 120.0, 120.0, 120.0, 120.0))
    third = run_simulation((changed,), policy.config, tmp_path, {"code_revision": "one"})
    assert len({first.name, second.name, third.name}) == 3


def test_empty_outputs_have_explicit_schemas(tmp_path):
    _, policy = case()
    root = run_simulation((), policy.config, tmp_path, {})
    assert load_policy_artifact(root)["selected_policy"] is None
    for name in (
        "development_ledger.parquet",
        "development_equity.parquet",
        "event_study_metrics.parquet",
    ):
        table = pq.read_table(root / name)
        assert len(table) == 0
        assert table.schema.metadata[b"schema_version"] == b"1"
        assert "threshold" in table.schema.names


@pytest.mark.parametrize(
    "lineage",
    [{"source_url": "bad"}, {"nested": {"query": "bad"}}, {"code_revision": "https://bad"}],
)
def test_transport_lineage_rejected(tmp_path, lineage):
    inputs, policy = case()
    with pytest.raises(SimulationError, match="BUNDLE_MANIFEST_MISMATCH"):
        run_simulation((inputs,), policy.config, tmp_path, lineage)


def test_load_rejects_unsealed_state_even_when_byte_checksum_is_updated(tmp_path):
    inputs, policy = case()
    root = run_simulation((inputs,), policy.config, tmp_path, {})
    manifest_path = root / "strategy_policy_manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    manifest["locked_oos_state"] = "OPEN"
    manifest_path.write_bytes(canonical(manifest))
    checksums = json.loads((root / "checksums.json").read_bytes())
    checksums[manifest_path.name] = digest(manifest_path.read_bytes())
    (root / "checksums.json").write_bytes(canonical(checksums))
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        load_policy_artifact(root)


def test_fully_paired_checked_source_eligible(tmp_path):
    inputs, policy = case(scores=((0, 0.3, "PASS"), (1, 0.3, "PASS"), (2, 0.3, "PASS")))
    predictions = list(inputs.predictions)
    predictions[1] = predictions[1].model_copy(update={"role": "fallback", "condition": ("gap",)})
    refs = {
        name: "checked"
        for name in (
            "primary_bundle_ref",
            "fallback_bundle_ref",
            "processing_ref",
            "calibration_ref",
            "interface_ref",
        )
    }
    inputs = inputs.model_copy(
        update={
            "predictions": tuple(predictions),
            "lineage": inputs.lineage.model_copy(update=refs),
        }
    )
    config = permissive(policy).model_copy(
        update={"require_role_transitions": True, "mandatory_conditions": ("gap",)}
    )
    root = run_simulation((inputs,), config, tmp_path, {})
    manifest = load_policy_artifact(root)
    assert manifest["phase6_eligible"] is True
    assert manifest["selected_policy"] is not None


def test_manifest_includes_file_checksums(tmp_path):
    inputs, policy = case()
    root = run_simulation((inputs,), policy.config, tmp_path, {})
    manifest = load_policy_artifact(root)
    for name in EXPECTED_EIGHT_FILES - {"checksums.json", "strategy_policy_manifest.json"}:
        assert manifest["output_checksums"][name] == digest((root / name).read_bytes())


def test_loader_rejects_materialized_sealed_row_with_valid_checksums(tmp_path):
    from predict_engine.simulation.artifacts import write_policy_artifact

    inputs, policy = case()
    root = run_simulation((inputs,), policy.config, tmp_path, {})
    manifest = load_policy_artifact(root)
    tables = {}
    for name, kind in (
        ("policy_candidate_metrics.parquet", "candidates"),
        ("development_ledger.parquet", "ledger"),
        ("development_equity.parquet", "equity"),
        ("event_study_metrics.parquet", "events"),
    ):
        rows = pq.read_table(root / name).to_pylist()
        if kind == "ledger":
            rows[0]["event_time"] = inputs.fold.sealed_start
        tables[name] = (kind, rows)
    reconciliation = json.loads((root / "accounting_reconciliation.json").read_bytes())
    omissions = [json.loads(line) for line in (root / "omissions.jsonl").read_bytes().splitlines()]
    manifest = {
        k: v
        for k, v in manifest.items()
        if k not in ("content_id", "logical_output_sha256", "output_checksums", "schemas")
    }
    changed = write_policy_artifact(tmp_path, manifest, tables, reconciliation, omissions)
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        load_policy_artifact(changed)


@pytest.mark.parametrize(
    "field",
    ["event_time", "expiry", "affected_start", "affected_end", "missing_fold", "extra_field"],
)
def test_loader_checks_omission_structure_and_all_sealed_clocks(tmp_path, field):
    from predict_engine.simulation.artifacts import write_policy_artifact

    inputs, policy = case()
    root = run_simulation((inputs,), policy.config, tmp_path, {})
    manifest = load_policy_artifact(root)
    tables = {
        name: (kind, pq.read_table(root / name).to_pylist())
        for name, kind in (
            ("policy_candidate_metrics.parquet", "candidates"),
            ("development_ledger.parquet", "ledger"),
            ("development_equity.parquet", "equity"),
            ("event_study_metrics.parquet", "events"),
        )
    }
    reconciliation = json.loads((root / "accounting_reconciliation.json").read_bytes())
    omissions = [json.loads(line) for line in (root / "omissions.jsonl").read_bytes().splitlines()]
    if field == "missing_fold":
        omissions[0].pop("fold_id")
    elif field == "extra_field":
        omissions[0]["unrecognized_time"] = "2026-01-03T00:00:00+00:00"
    else:
        omissions[0][field] = inputs.fold.sealed_start.isoformat()
    manifest = {
        k: v
        for k, v in manifest.items()
        if k not in ("content_id", "logical_output_sha256", "output_checksums", "schemas")
    }
    changed = write_policy_artifact(tmp_path, manifest, tables, reconciliation, omissions)
    code = (
        "ARTIFACT_CHECKSUM_MISMATCH"
        if field in ("missing_fold", "extra_field")
        else "LOCKED_OOS_ACCESS_DENIED"
    )
    with pytest.raises(SimulationError, match=code):
        load_policy_artifact(changed)


@pytest.mark.parametrize("first_score", [0.0, 0.3])
def test_expiry_gap_cannot_certify_phase6_handoff(tmp_path, first_score):
    inputs, policy = case(scores=((0, first_score, "PASS"), (2, 0.3, "PASS"), (3, 0.3, "PASS")))
    packets = list(inputs.predictions)
    packets[1] = packets[1].model_copy(update={"role": "fallback", "condition": ("gap",)})
    refs = {
        name: "checked"
        for name in (
            "primary_bundle_ref",
            "fallback_bundle_ref",
            "processing_ref",
            "calibration_ref",
            "interface_ref",
        )
    }
    inputs = inputs.model_copy(
        update={"predictions": tuple(packets), "lineage": inputs.lineage.model_copy(update=refs)}
    )
    config = permissive(policy).model_copy(
        update={"require_role_transitions": False, "mandatory_conditions": ("gap",)}
    )
    manifest = load_policy_artifact(run_simulation((inputs,), config, tmp_path, {}))
    assert manifest["selected_policy"] is not None
    assert manifest["phase6_eligible"] is False
    assert "PAIRED_EVIDENCE_PARTIAL" in manifest["eligibility_reasons"]
