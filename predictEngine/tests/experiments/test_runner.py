import json
from datetime import timedelta

import pytest

from .conftest import module
from .support import START, row_at, write_dataset
from .test_assessment import pair


@pytest.fixture
def run_args(tmp_path, contract_data, config_data):
    primary, fallback = pair(contract_data)
    config_data["contracts"] = [primary.model_dump(mode="json"), fallback.model_dump(mode="json")]
    for key in (
        "minimum_train_rows",
        "minimum_eval_rows",
        "minimum_slice_rows",
        "minimum_condition_train_rows",
        "minimum_condition_eval_rows",
    ):
        config_data["folds"][key] = 1
    times = [START + timedelta(days=i) for i in (0, 1, 30)]
    times += [START + timedelta(days=90 + 14 * i, minutes=61) for i in range(9)]
    times += [config_data["folds"]["locked_oos_end"] - timedelta(minutes=1)]
    root = write_dataset(
        tmp_path / "data",
        [
            row_at(t, f__range_1m=float(i), target_direction="up" if i % 2 else "down")
            for i, t in enumerate(times)
        ],
    )
    path = tmp_path / "config.json"
    cfg = module().ExperimentConfig.model_validate(config_data)
    path.write_text(cfg.model_dump_json(), encoding="utf-8")
    return root, path, tmp_path / "outputs", tmp_path / "mlruns"


def freeze(api, args):
    api.run_experiment(*args, stage="review-inputs")
    return api.run_experiment(
        *args,
        stage="freeze-inputs",
        review_note="ACCEPT unchanged fixture inputs; insufficient fallback remains visible",
    )


def test_runner_requires_review_freeze_before_fit(run_args):
    api = module("runner")
    with pytest.raises(ValueError, match="INPUT_REVIEW_NOT_FROZEN"):
        api.run_experiment(*run_args, stage="run")
    api.run_experiment(*run_args, stage="review-inputs")
    with pytest.raises(ValueError, match="INPUT_REVIEW_DISPOSITION_REQUIRED"):
        api.run_experiment(*run_args, stage="freeze-inputs")


def test_runner_reproduces_ids_and_logs_support_failures(run_args, monkeypatch):
    api = module("runner")
    original_guard = api.storage_guard

    def checked_guard(*args, **kwargs):
        if len(args) >= 5:
            assert "tracking_start_bytes" in kwargs
        return original_guard(*args, **kwargs)

    monkeypatch.setattr(api, "storage_guard", checked_guard)
    freeze(api, run_args)
    receipt = api.run_experiment(*run_args, stage="run")
    replay = api.run_experiment(*run_args, stage="run")
    assert receipt == replay
    folder = receipt.output_path
    assert "INSUFFICIENT_FOLD_COUNT" in (folder / "report.md").read_text()
    seal = json.loads((folder / "oos-seal.json").read_text())
    assert seal["state"] == "SEALED/NOT_EVALUATED"
    assert (folder / "checksums.json").exists()
    (folder / "report.md").write_text("tampered report", encoding="utf-8")
    with pytest.raises(ValueError, match="EXPERIMENT_CHECKSUM_MISMATCH"):
        api.run_experiment(*run_args, stage="run")


def test_dirty_revision_not_canonical_and_patch_hash_recorded(monkeypatch):
    api = module("tracking")
    original = api.subprocess.run

    def dirty(command, **kwargs):
        result = original(command, **kwargs)
        if "status" in command:
            result.stdout = b" M predictEngine/src/synthetic-test.py\n"
        if "diff" in command:
            result.stdout += b"synthetic test-only dirty patch"
        return result

    monkeypatch.setattr(api.subprocess, "run", dirty)
    lineage = api.code_lineage()
    assert lineage["git_dirty"]
    assert lineage["patch_sha256"]
    assert not lineage["canonical_code"]


def test_tracker_failure_or_path_collision_does_not_publish_complete_result(run_args, monkeypatch):
    api = module("runner")
    freeze(api, run_args)

    def broken(*a, **kw):
        raise RuntimeError("tracker unavailable")

    monkeypatch.setattr(api, "LocalTracker", broken)
    with pytest.raises(RuntimeError, match="tracker unavailable"):
        api.run_experiment(*run_args, stage="run")
    assert not list(run_args[2].glob("*/experiment-manifest.json"))


def test_cli_exposes_no_network_or_oos_unlock(capsys):
    with pytest.raises(SystemExit) as result:
        module("cli").main(["--help"])
    assert result.value.code == 0
    help_text = capsys.readouterr().out
    assert "review-inputs" in help_text
    assert "unlock" not in help_text and "credentials" not in help_text


def test_frozen_processing_tampering_fails_before_fit(run_args):
    api = module("runner")
    receipt = freeze(api, run_args)
    path = receipt.output_path / "frozen-review.json"
    value = json.loads(path.read_text())
    value["processing"][0]["implementation_revision"] = "tampered"
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(ValueError, match="MODEL_INPUT_CONTRACT_INVALID"):
        api.run_experiment(*run_args, stage="run")


def test_unsupported_enabled_persistence_is_not_silently_skipped(run_args):
    api = module("runner")
    config = json.loads(run_args[1].read_text())
    config.update(
        deferred_comparators=[],
        risk_persistence_mapping={"5": "f__vol_5m"},
        risk_persistence_units_confirmed=True,
    )
    run_args[1].write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(ValueError, match="RISK_PERSISTENCE_FEATURE_INVALID"):
        api.run_experiment(*run_args, stage="review-inputs")


def test_naive_reference_cannot_hide_insufficient_linear_folds(config_data):
    api = module("runner")
    cfg = module().ExperimentConfig.model_validate(config_data)
    cid = module().canonical_id(cfg.contracts[0])
    reports = []
    support = []
    for name, count in (("AlwaysFlat", 9), ("TrainPrior", 9), ("LogisticRegression", 7)):
        for i in range(count):
            unit = dict(
                task="direction",
                horizon_minutes=5,
                role="PRIMARY",
                contract_id=cid,
                baseline=name,
                fold_id=str(i),
                diagnostic=False,
            )
            support.append({**unit, "status": "PASS"})
            reports.append(
                module("metrics").MetricReport(
                    unit=unit,
                    records=(
                        {
                            "slice": "combined",
                            "metric": "log_loss",
                            "value": 0.1,
                            "status": "PASS",
                            "n": 5000,
                            "weighted_support": 5000,
                            "evaluable_folds": 1,
                        },
                    ),
                    diagnostics=(),
                )
            )
    refs = module("metrics").select_references(tuple(reports), cfg)
    assert refs[0].status == "REFERENCE_ONLY"
    units = api.aggregate_baseline_support(support, reports, cfg)
    linear = next(u for u in units if u["baseline"] == "LogisticRegression")
    assert linear["status"] == "INSUFFICIENT_FOLD_COUNT"
    assert linear["evaluable_folds"] == 7
    assert not api.supervised_acceptance(refs, units)
    assert "LogisticBalanced" not in {u["baseline"] for u in units}


def test_allocated_usage_rounds_small_files_and_reserves_output(tmp_path, config_data, monkeypatch):
    api = module("runner")
    monkeypatch.setattr(api, "allocation_unit_bytes", lambda root: 131072)
    roots = [tmp_path / name for name in ("dataset", "outputs", "tracking")]
    for root in roots:
        root.mkdir()
        (root / "tiny.json").write_bytes(b"1")
    cfg = module().ExperimentConfig.model_validate(
        {
            **config_data,
            "max_allocated_output_bytes": 1_000_000,
            "operator_scope_bytes": 1_500_000,
        }
    )
    assert api.tree_allocated_bytes(roots[0]) >= 131072
    with pytest.raises(ValueError, match="EXPERIMENT_STORAGE_BUDGET_EXCEEDED"):
        api.storage_guard(cfg, *roots)


def test_tracking_allocation_counts_against_generated_budget(tmp_path, config_data, monkeypatch):
    api = module("runner")
    monkeypatch.setattr(api, "allocation_unit_bytes", lambda root: 131072)
    roots = [tmp_path / name for name in ("dataset", "outputs", "tracking")]
    for root in roots:
        root.mkdir()
    staged = roots[1] / ".pending"
    staged.mkdir()
    baseline = api.tree_allocated_bytes(roots[2])
    for i in range(4):
        (roots[2] / f"tiny-{i}.json").write_bytes(b"1")
    cfg = module().ExperimentConfig.model_validate(
        {
            **config_data,
            "max_allocated_output_bytes": 1_000_000,
        }
    )
    with pytest.raises(ValueError, match="EXPERIMENT_STORAGE_BUDGET_EXCEEDED"):
        api.storage_guard(cfg, *roots, staged, tracking_start_bytes=baseline)
