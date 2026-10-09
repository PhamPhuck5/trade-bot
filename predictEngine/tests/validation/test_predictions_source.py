import json
from hashlib import sha256
from importlib.util import find_spec

import joblib
import numpy as np
import pytest

from predict_engine.experiments.baselines import BaselineConfig, fit_predict_baseline
from predict_engine.validation.contracts import ArtifactRef, ComparatorSelection, FrozenComparator
from tests.models.test_core import contract, rows
from tests.validation.test_preflight_lifecycle import checked, claim, frozen
from tests.validation.test_preflight_lifecycle import eligible as eligible


def test_observed_and_simulated_variants_have_distinct_stable_pair_and_replay_paths():
    from predict_engine.validation.predictions import _record, _row_identity
    from tests.experiments.support import row_at
    from tests.validation.support import fixture_manifest, utc

    natural = row_at(utc(2), horizon_minutes=7, feature_variant_id="original")
    simulated = natural | dict(
        variant_kind="simulated_gap",
        feature_variant_id="masked",
        missingness_scenario_id="raw-missing",
    )
    manifest = fixture_manifest()
    p = _record(natural, manifest, "direction", "UNAVAILABLE", "candidate", ())
    q = _record(simulated, manifest, "direction", "UNAVAILABLE", "candidate", ())
    assert p.path_id == "natural"
    assert q.path_id != p.path_id
    assert _row_identity(simulated)[-1] == q.path_id
    repeated = _record(simulated, manifest, "direction", "UNAVAILABLE", "candidate", ())
    assert repeated.path_id == q.path_id


def test_frozen_comparator_adapter_exists():
    assert find_spec("predict_engine.validation.comparators") is not None


def test_native_prediction_adapter_exists():
    assert find_spec("predict_engine.validation.predictions") is not None


def fitted_reference(tmp_path, task="direction"):
    c, table = contract(task), rows()
    config = BaselineConfig(
        task=task, name="TrainPrior" if task == "direction" else "TrainMedianRisk"
    )
    result = fit_predict_baseline(table, table, c, config)
    path = tmp_path / "pipeline.joblib"
    joblib.dump(result.pipeline, path)
    artifact = ArtifactRef(
        artifact_id="pipeline",
        sha256=sha256(path.read_bytes()).hexdigest(),
        kind="baseline-pipeline",
        schema_version=1,
    )
    selection = ComparatorSelection(
        horizon_minutes=5,
        task=task,
        role="PRIMARY",
        config=config,
        contract=ArtifactRef(
            artifact_id="contract", sha256="a" * 64, kind="contract", schema_version=1
        ),
        selection_ref=ArtifactRef(
            artifact_id="selection", sha256="b" * 64, kind="selection", schema_version=1
        ),
    )
    processing = dict(
        schema_version=1,
        selection=selection.model_dump(mode="json"),
        artifact=artifact.model_dump(mode="json"),
        training_cutoff=table["label_end_time"][-1].as_py().isoformat(),
        available_classes=list(result.available_classes),
        dropped_columns=list(result.pipeline.named_steps["preprocessing"].dropped_columns_),
        fit_population="purged_full_development",
        fitted=True,
        contract=c.model_dump(mode="json"),
        input_order=list(c.predictor_columns),
        output_order=list(result.pipeline.named_steps["preprocessing"].output_columns_),
    )
    metadata = tmp_path / "processing.json"
    metadata.write_text(json.dumps(processing), encoding="utf8")
    ref = FrozenComparator(
        selection=selection,
        comparator_id="reference",
        artifact=artifact,
        processing=ArtifactRef(
            artifact_id="processing",
            sha256=sha256(metadata.read_bytes()).hexdigest(),
            kind="baseline-processing",
            schema_version=1,
        ),
        training_cutoff=processing["training_cutoff"],
        available_classes=result.available_classes,
        dropped_columns=tuple(processing["dropped_columns"]),
    )
    return ref, {"pipeline": path, "processing": metadata}, table, result


@pytest.mark.parametrize("task", ["direction", "realized_risk"])
def test_frozen_comparator_predict_never_fits(tmp_path, monkeypatch, task):
    from predict_engine.validation.comparators import load_comparators, predict_comparator

    ref, roots, table, expected = fitted_reference(tmp_path, task)
    (frozen,) = load_comparators((ref,), roots)
    monkeypatch.setattr(
        type(frozen.pipeline), "fit", lambda *a, **k: pytest.fail("inference refit")
    )
    actual = predict_comparator(frozen, table)
    names = (
        ("prob_down", "prob_flat", "prob_up")
        if task == "direction"
        else ("raw_prediction", "evaluated_prediction")
    )
    for name in names:
        np.testing.assert_allclose(actual[name].to_numpy(), expected.predictions[name].to_numpy())


def test_comparator_checksum_and_fitted_contract_swap_rejected(tmp_path):
    from predict_engine.validation.comparators import load_comparators

    ref, roots, _, _ = fitted_reference(tmp_path)
    roots["pipeline"].write_bytes(b"swapped")
    with pytest.raises(ValueError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        load_comparators((ref,), roots)


@pytest.fixture(scope="module")
def real_native(tmp_path_factory):
    from tests.validation.native_fixture import tiny_native_package

    return tiny_native_package(tmp_path_factory.mktemp("real-six-native"))


def test_real_six_native_candidate_preserves_raw_calibrated_and_risk_scales(
    real_native, monkeypatch
):
    from predict_engine.models import adapters
    from predict_engine.validation.predictions import predict_candidate

    monkeypatch.setattr(adapters, "fit", lambda *a, **k: pytest.fail("candidate refit"))
    actual = predict_candidate(real_native.loaded, real_native.rows, real_native.manifest)
    assert len(actual) == real_native.rows.num_rows * 3
    assert {p.role for p in actual} == {"PRIMARY", "FALLBACK"}
    direction = next(p for p in actual if p.task == "direction" and p.role == "PRIMARY")
    assert direction.raw_probabilities != direction.calibrated_probabilities
    risk = next(p for p in actual if p.task == "realized_risk" and p.role == "PRIMARY")
    assert risk.inverse_regression == pytest.approx(np.expm1(risk.raw_regression))
    assert risk.evaluated_regression == pytest.approx(max(0, risk.inverse_regression))


def test_native_primary_failure_never_routes_to_fallback(real_native, monkeypatch):
    from predict_engine.models import adapters
    from predict_engine.validation.predictions import predict_candidate

    def fail_primary(model, table):
        if model.contract.role == "PRIMARY":
            raise RuntimeError("controlled primary failure")
        pytest.fail("fallback invoked after primary failure")

    monkeypatch.setattr(adapters, "predict", fail_primary)
    with pytest.raises(RuntimeError, match="controlled primary failure"):
        predict_candidate(real_native.loaded, real_native.samples["PRIMARY"], real_native.manifest)


def test_unsupported_condition_stays_explicit_unavailable(real_native):
    from predict_engine.validation.predictions import predict_candidate

    table = real_native.samples["FALLBACK"]
    table = table.set_column(
        table.schema.get_field_index("quality_tier"),
        "quality_tier",
        __import__("pyarrow").array(["unavailable"] * table.num_rows),
    )
    output = predict_candidate(real_native.loaded, table, real_native.manifest)
    assert output and all(
        p.role == "UNAVAILABLE" and p.raw_probabilities is None and p.raw_regression is None
        for p in output
    )


def test_receipt_verified_before_scanner_and_source_bytes_rechecked(
    eligible, tmp_path, monkeypatch
):
    from predict_engine.validation.source import read_oos

    checked_case = checked(eligible)
    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    monkeypatch.setattr(
        "pyarrow.dataset.dataset", lambda *a, **k: pytest.fail("scanner before authorization")
    )
    with pytest.raises(ValueError):
        read_oos(
            checked_case, manifest, receipt.model_copy(update={"receipt_id": "f" * 64}), registry
        )
    eligible.roots["dataset"].write_bytes(b"swapped source")
    with pytest.raises(ValueError, match="CHECKSUM_MISMATCH"):
        read_oos(checked_case, manifest, receipt, registry)


def test_bounded_reader_excludes_development_and_retains_observed_outcomes(eligible, tmp_path):
    from predict_engine.validation.source import read_oos

    checked_case = checked(eligible)
    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    rows = read_oos(checked_case, manifest, receipt, registry)
    assert rows.num_rows == 1
    assert all(
        manifest.locked_oos.start <= t < manifest.locked_oos.end
        for t in rows["decision_time"].to_pylist()
    )
    assert rows["target_forward_return"][0].as_py() == 0.003


def test_missing_declared_strategy_ablation_blocks_before_fit(eligible):
    from predict_engine.validation.preflight import preflight
    from tests.validation.support import ENV_SHA, REVISION

    request = eligible.request.model_copy(update={"enabled_comparators": ("candidate", "baseline")})
    result = preflight(
        request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"
    assert "COMPARATOR_NOT_FROZEN" in {i.code for i in result.issues}


def integrated_source(tmp_path, monkeypatch, real_native, *, unsupported=False):
    from datetime import timedelta

    from tests.experiments.support import START, row_at
    from tests.validation.test_preflight_lifecycle import make_eligible

    values = []
    for i in range(30):
        for role in ("PRIMARY", "FALLBACK"):
            row = row_at(
                START + timedelta(minutes=i),
                feature_variant_id=f"dev-{i}-{role}",
                target_direction=("down", "flat", "up")[i % 3],
                target_forward_return=(i % 3 - 1) * 0.002,
                target_realized_risk=(i % 3 + 1) * 0.001,
                entry_price="100",
                exit_price=str(100 * (1 + (i % 3 - 1) * 0.002)),
            )
            for name in row:
                if name.startswith("f__"):
                    row[name] = 0.01 + (i % 3) * 0.02 + (i // 3) * 0.001
            if role == "FALLBACK":
                row.update(
                    c__range_1m=0.8, anchor_time=row["decision_time"] - timedelta(seconds=180)
                )
            values.append(row)
    for i in range(12):
        time = START + timedelta(days=247, minutes=i)
        # Two natural role variants share exactly the same strict observed outcome.
        for role in ("PRIMARY", "FALLBACK"):
            row = row_at(
                time,
                feature_variant_id=f"oos-{i}-{role}",
                target_direction="flat",
                target_forward_return=0.0,
                target_realized_risk=0.002,
                entry_price="100",
                exit_price="100",
            )
            for name in row:
                if name.startswith("f__"):
                    row[name] = 0.03 + (i % 3) * 0.001
            if role == "FALLBACK":
                row.update(c__range_1m=0.8, anchor_time=time - timedelta(seconds=180))
            values.append(row)
    if unsupported:
        values[-1]["quality_tier"] = "unavailable"
    return make_eligible(
        tmp_path,
        monkeypatch,
        dataset_rows=values,
        fixture_minimum_rows=3,
        native_root=real_native.root,
    )


def test_genuine_native_frozen_comparator_receipt_paired_integration(
    tmp_path, monkeypatch, real_native
):
    from predict_engine.validation.comparators import freeze_comparators
    from predict_engine.validation.lifecycle import check_unconsumed
    from predict_engine.validation.predictions import paired_predictions
    from predict_engine.validation.preflight import freeze_manifest

    case = integrated_source(tmp_path, monkeypatch, real_native)
    checked_case = checked(case)
    registry = tmp_path / "registry"
    check_unconsumed(checked_case, registry)
    comparators = freeze_comparators(checked_case, tmp_path / "frozen-references")
    manifest = freeze_manifest(checked_case, comparators)
    receipt = claim(manifest, registry)
    monkeypatch.setattr(
        "predict_engine.models.adapters.fit", lambda *a, **k: pytest.fail("native refit")
    )
    monkeypatch.setattr(
        "predict_engine.validation.comparators.fit_predict_baseline",
        lambda *a, **k: pytest.fail("reference refit after unlock"),
    )
    predictions = paired_predictions(checked_case, manifest, receipt, registry, comparators)
    candidates = [p for p in predictions if p.comparator_id == "candidate"]
    assert len(candidates) == 24 * 3
    assert {p.role for p in candidates} == {"PRIMARY", "FALLBACK"}
    assert {"direction_only", "return_only", "NO_PREDICTION"}.issubset(
        {p.comparator_id for p in predictions}
    )
    references = [p for p in predictions if p.comparator_id.startswith("reference-")]
    assert len(references) == len(candidates)
    native_by_key = {
        (p.base_example_id, p.feature_variant_id, p.task, p.role): p for p in candidates
    }
    for ref in references:
        native = native_by_key[ref.base_example_id, ref.feature_variant_id, ref.task, ref.role]
        assert (ref.target_direction, ref.target_value, ref.sample_weight) == (
            native.target_direction,
            native.target_value,
            native.sample_weight,
        )
    assert all(c.training_cutoff < manifest.locked_oos.start for c in comparators.comparators)
    assert all(
        "OUTCOME_OUTSIDE_EVALUATION_WINDOW" in p.reasons
        for p in predictions
        if p.label_end_time > manifest.locked_oos.end
    )
    assert all(p.processing_ref is not None for p in references)
    assert paired_predictions(checked_case, manifest, receipt, registry, comparators) == predictions


@pytest.mark.parametrize("swap", ["contract", "fitted_state", "input_order"])
def test_comparator_authenticated_processing_envelope_rejects_swaps(tmp_path, swap):
    from predict_engine.validation.comparators import load_comparators

    ref, roots, _, _ = fitted_reference(tmp_path)
    metadata = json.loads(roots["processing"].read_bytes())
    pipeline = joblib.load(roots["pipeline"])
    processor = pipeline.named_steps["preprocessing"]
    for name in ("indices", "medians", "means", "scales"):
        metadata[name] = getattr(processor, name + "_").tolist()
    if swap == "contract":
        processor.contract = processor.contract.model_copy(update={"proposal_id": "swapped"})
    elif swap == "fitted_state":
        processor.means_[0] += 99
    else:
        metadata["input_order"] = []
    joblib.dump(pipeline, roots["pipeline"])
    artifact = ref.artifact.model_copy(
        update={"sha256": sha256(roots["pipeline"].read_bytes()).hexdigest()}
    )
    metadata["artifact"] = artifact.model_dump(mode="json")
    roots["processing"].write_text(json.dumps(metadata), encoding="utf8")
    ref = ref.model_copy(
        update={
            "artifact": artifact,
            "processing": ref.processing.model_copy(
                update={"sha256": sha256(roots["processing"].read_bytes()).hexdigest()}
            ),
        }
    )
    with pytest.raises(ValueError, match="COMPARATOR_NOT_FROZEN"):
        load_comparators((ref,), roots)


def test_native_loaded_contract_memory_swap_rejected(real_native):
    from dataclasses import replace

    from predict_engine.validation.predictions import predict_candidate

    models = {t: dict(roles) for t, roles in real_native.loaded.models.items()}
    model = models["forward_return"]["PRIMARY"]
    models["forward_return"]["PRIMARY"] = replace(
        model, contract=model.contract.model_copy(update={"proposal_id": "swapped"})
    )
    loaded = replace(real_native.loaded, models=models)
    with pytest.raises(ValueError, match="MODEL_INPUT_CONTRACT_MISMATCH"):
        predict_candidate(loaded, real_native.rows, real_native.manifest)


def test_candidate_lineage_serializes_actual_frozen_refs(real_native):
    from predict_engine.validation.predictions import predict_candidate

    output = predict_candidate(real_native.loaded, real_native.rows, real_native.manifest)
    direction = next(p for p in output if p.task == "direction")
    payload = direction.model_dump(mode="json")
    assert all(
        payload[name] is not None
        for name in (
            "processing_ref",
            "transform_ref",
            "interface_ref",
            "calibration_ref",
            "fusion_ref",
            "anomaly_ref",
        )
    )
    assert direction.processing_ref in real_native.manifest.horizon_evidence[0].processing
    assert direction.interface_ref == real_native.manifest.horizon_evidence[0].generated_interface


def test_outcome_tail_retained_and_tagged_without_inference_fallback(real_native):
    from datetime import timedelta

    from predict_engine.validation.contracts import EvaluationManifest, evaluation_id
    from predict_engine.validation.predictions import predict_candidate
    from tests.experiments.support import START

    payload = real_native.manifest.model_dump(mode="json")
    payload["locked_oos"]["end"] = (
        (START + timedelta(minutes=12)).isoformat().replace("+00:00", "Z")
    )
    payload["evaluation_id"] = evaluation_id(payload)
    manifest = EvaluationManifest.from_payload(payload)
    output = predict_candidate(
        real_native.loaded,
        real_native.samples["PRIMARY"]
        .slice(0, 8)
        .drop(["condition", "partial_core_window", "bounded_delay", "sample_weight"]),
        manifest,
    )
    tail = [p for p in output if p.label_end_time > manifest.locked_oos.end]
    endpoint = [p for p in output if p.label_end_time == manifest.locked_oos.end]
    assert tail and endpoint
    assert all(
        p.role == "PRIMARY"
        and p.prediction_status == "AVAILABLE"
        and "OUTCOME_OUTSIDE_EVALUATION_WINDOW" in p.reasons
        for p in tail
    )
    assert all("OUTCOME_OUTSIDE_EVALUATION_WINDOW" not in p.reasons for p in endpoint)


@pytest.mark.parametrize(
    "change,code",
    [
        ("duplicate", "OOS_OUTCOME_INVALID"),
        ("variant_outcome", "PAIRED_OUTCOME_MISMATCH"),
        ("future_anchor", "OOS_OUTCOME_INVALID"),
    ],
)
def test_oos_scanner_strict_duplicate_variant_and_availability_guards(
    tmp_path, monkeypatch, change, code
):
    from datetime import timedelta

    from predict_engine.validation.source import read_oos
    from tests.experiments.support import START, row_at
    from tests.validation.test_preflight_lifecycle import make_eligible

    time = START + timedelta(days=247)
    first = row_at(time, feature_variant_id="oos-1")
    second = row_at(time, feature_variant_id="oos-2")
    if change == "duplicate":
        second["feature_variant_id"] = "oos-1"
    elif change == "variant_outcome":
        second["target_forward_return"] = -0.003
    else:
        second["anchor_time"] = time + timedelta(seconds=1)
    case = make_eligible(
        tmp_path, monkeypatch, dataset_rows=[row_at(START, feature_variant_id="dev"), first, second]
    )
    checked_case = checked(case)
    manifest = frozen(case)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    with pytest.raises(ValueError, match=code):
        read_oos(checked_case, manifest, receipt, registry)


def test_valid_native_calibration_substitution_rejected_before_inference(real_native, monkeypatch):
    from copy import deepcopy
    from dataclasses import replace

    from predict_engine.validation.predictions import predict_candidate

    metadata = deepcopy(real_native.loaded.metadata)
    metadata["direction"]["PRIMARY"]["calibration"]["temperature"] = 1.0
    loaded = replace(real_native.loaded, metadata=metadata)
    monkeypatch.setattr(
        "predict_engine.models.adapters.predict",
        lambda *a, **k: pytest.fail("native called before metadata authentication"),
    )
    with pytest.raises(ValueError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        predict_candidate(loaded, real_native.rows, real_native.manifest)


def test_paired_unavailable_retains_all_selected_reference_counterparts(
    tmp_path, monkeypatch, real_native
):
    from predict_engine.validation.comparators import freeze_comparators
    from predict_engine.validation.predictions import paired_predictions
    from predict_engine.validation.preflight import freeze_manifest

    case = integrated_source(tmp_path, monkeypatch, real_native, unsupported=True)
    checked_case = checked(case)
    comparators = freeze_comparators(checked_case, tmp_path / "references")
    manifest = freeze_manifest(checked_case, comparators)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    predictions = paired_predictions(checked_case, manifest, receipt, registry, comparators)
    missing = [p for p in predictions if p.comparator_id == "candidate" and p.role == "UNAVAILABLE"]
    assert len(missing) == 3
    for native in missing:
        expected = [r for r in comparators.comparators if r.selection.task == native.task]
        counterparts = [
            p
            for p in predictions
            if p.comparator_id in {r.comparator_id for r in expected}
            and p.base_example_id == native.base_example_id
            and p.feature_variant_id == native.feature_variant_id
            and p.task == native.task
        ]
        assert len(counterparts) == len(expected)
        assert all(
            (p.target_direction, p.target_value, p.sample_weight)
            == (native.target_direction, native.target_value, native.sample_weight)
            and p.processing_ref is not None
            and p.prediction_status == "NO_PREDICTION"
            and "MISSING_PAIRED_PREDICTION" in p.reasons
            for p in counterparts
        )
