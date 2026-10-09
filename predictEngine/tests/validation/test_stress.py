from __future__ import annotations

from datetime import timedelta

import pyarrow as pa
import pytest

from predict_engine.validation.contracts import StressScenario
from tests.unit.features.test_quality_pipeline import trade_batch
from tests.validation.support import fixture_manifest, utc
from tests.validation.test_predictions_source import real_native as real_native
from tests.validation.test_preflight_lifecycle import eligible as eligible


def scenario(kind="burst", **changes):
    return StressScenario(
        scenario_id="raw_burst",
        kind=kind,
        families=("price",),
        raw_kinds=("agg_trade",),
        collateral_families=("volume",),
        burst_minutes=2,
        cost_multiplier=None,
        delay_minutes=None,
        funding_mode=None,
        failure_code=None,
        **changes,
    )


def test_transform_only_removes_available_observations_and_retains_old_values():
    from predict_engine.validation.stress import transform_observations

    start = utc(2)
    batch = trade_batch(start, 5)
    as_of = start + timedelta(minutes=4)
    transformed = transform_observations((batch,), scenario(), as_of)[0]
    assert transformed.records == batch.records[:2]
    assert all(record in batch.records for record in transformed.records)
    assert batch.records[-1].event_time > as_of


def test_stale_partial_and_hide_are_distinct_real_observation_masks():
    from predict_engine.validation.stress import transform_observations

    start = utc(2)
    batch = trade_batch(start, 5)
    as_of = start + timedelta(minutes=5)
    hidden = transform_observations((batch,), scenario("hide"), as_of)[0]
    stale = transform_observations((batch,), scenario("stale"), as_of)[0]
    partial = transform_observations((batch,), scenario("partial"), as_of)[0]
    assert len(hidden.records) == 0
    assert len(stale.records) == 3
    assert 0 < len(partial.records) < len(stale.records)


def test_rebuild_runs_canonical_pipeline_and_preserves_strict_outcomes():
    from predict_engine.features.contracts import FeatureSetConfig
    from predict_engine.validation.stress import _rebuild_rows

    start = utc(2)
    batch = trade_batch(start, 70)
    row = dict(
        exchange="binance",
        market_type="usd_m_perpetual",
        symbol="BTCUSDT",
        decision_time=start + timedelta(minutes=65),
        base_example_id="base",
        feature_variant_id="original",
        variant_kind="original",
        horizon_minutes=7,
        target_direction="up",
        target_forward_return=0.1,
        target_realized_risk=0.01,
        entry_price="100",
        exit_price="110",
        label_end_time=start + timedelta(minutes=72),
    )
    table = pa.Table.from_pylist([row])
    rebuilt = _rebuild_rows((batch,), table, scenario(), FeatureSetConfig())
    assert "f__return_5m" in rebuilt.column_names
    assert rebuilt["path_id"][0].as_py() == "raw_burst"
    for name in (
        "base_example_id",
        "target_direction",
        "target_forward_return",
        "target_realized_risk",
        "entry_price",
        "exit_price",
        "label_end_time",
    ):
        assert rebuilt[name].to_pylist() == table[name].to_pylist()


def test_degradation_matrix_keeps_each_class_and_zero_exposure_unscored():
    from predict_engine.validation.contracts import HorizonEvidence
    from predict_engine.validation.stress import degradation_matrix
    from tests.validation.support import artifact_ref, fixture_prediction

    ref = artifact_ref("fixture")
    evidence = HorizonEvidence(
        horizon_minutes=7,
        candidate=ref,
        policy=ref,
        contracts=(ref,),
        generated_interface=ref,
        processing=(ref,),
        transforms=(ref,),
        calibrations=(ref,),
        anomaly=ref,
        fusion=(ref,),
        supported_conditions=("gap",),
        mandatory_classes=("bounded_delay", "partial_core_window"),
    )
    manifest = fixture_manifest(horizon_evidence=[evidence.model_dump(mode="json")])
    candidate = fixture_prediction(
        role="FALLBACK", condition=("gap",), material_class="bounded_delay"
    )
    baseline = candidate.model_copy(update={"comparator_id": "baseline"})
    rows = degradation_matrix((candidate, baseline), manifest).to_pylist()
    fallback = [r for r in rows if r["comparator_id"] == "candidate"]
    assert {r["material_class"] for r in fallback if r["material_class"] is not None} == {
        "bounded_delay",
        "partial_core_window",
    }
    absent = next(r for r in fallback if r["material_class"] == "partial_core_window")
    assert absent["paired_examples"] == 0
    assert absent["status"] == "INSUFFICIENT_SLICE_SUPPORT"
    zero = [r for r in rows if r["comparator_id"] == "NO_PREDICTION"]
    assert all(r["predictive_loss"] is None for r in zero)
    regression = tuple(
        candidate.model_copy(
            update=dict(
                task=task,
                comparator_id=c,
                raw_probabilities=None,
                calibrated_probabilities=None,
                target_direction=None,
                target_value=0.1,
                raw_regression=0.11,
                inverse_regression=0.11,
                evaluated_regression=0.11,
            )
        )
        for task in ("forward_return", "realized_risk")
        for c in ("candidate", "baseline")
    )
    rows = degradation_matrix((candidate, baseline, *regression), manifest).to_pylist()
    scored = [r for r in rows if r["comparator_id"] == "candidate" and r["status"] == "PASS"]
    assert {r["task"] for r in scored} == {"direction", "forward_return", "realized_risk"}


def test_marginal_support_does_not_require_cartesian_intersection_support():
    from predict_engine.validation.contracts import HorizonEvidence
    from predict_engine.validation.stress import degradation_matrix
    from tests.validation.support import artifact_ref, fixture_prediction

    ref = artifact_ref("fixture")
    evidence = HorizonEvidence(
        horizon_minutes=7,
        candidate=ref,
        policy=ref,
        contracts=(ref,),
        generated_interface=ref,
        processing=(ref,),
        transforms=(ref,),
        calibrations=(ref,),
        anomaly=ref,
        fusion=(ref,),
        supported_conditions=("bounded_delay", "partial_core_window"),
        mandatory_classes=("bounded_delay", "partial_core_window"),
    )
    manifest = fixture_manifest(horizon_evidence=[evidence.model_dump(mode="json")])
    predictions = []
    for i in range(201):
        classes = (
            ("bounded_delay",)
            if i < 100
            else ("partial_core_window",)
            if i < 200
            else ("bounded_delay", "partial_core_window")
        )
        for c in ("candidate", "baseline"):
            predictions.append(
                fixture_prediction(
                    base_example_id=f"b{i}",
                    comparator_id=c,
                    role="FALLBACK",
                    condition=classes,
                    material_class=classes[0] if len(classes) == 1 else "multiple",
                )
            )
    rows = degradation_matrix(tuple(predictions), manifest).to_pylist()
    marginals = [
        r
        for r in rows
        if r["comparator_id"] == "candidate"
        and r["task"] == "direction"
        and r.get("row_kind") == "marginal"
    ]
    assert len(marginals) == 4
    assert all(r["paired_examples"] == 101 for r in marginals)
    assert any(r["paired_examples"] == 1 for r in rows if r.get("row_kind") == "intersection")


def test_raw_reader_cannot_expose_locked_snapshot_before_receipt(eligible):
    import pytest

    from predict_engine.validation.stress import load_raw_snapshot
    from tests.validation.test_preflight_lifecycle import frozen

    manifest = frozen(eligible)
    with pytest.raises(ValueError, match="LOCKED_OOS_ACCESS_DENIED"):
        load_raw_snapshot(manifest.request.raw_snapshot, eligible.roots, manifest)


def test_intentionally_missing_funding_passes_behavior_with_null_economics():
    from predict_engine.simulation.simulator import simulate
    from predict_engine.validation.metrics import economic_metrics
    from predict_engine.validation.stress import stress_verdict
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    replay = simulate(inputs, policy)
    metrics = economic_metrics(inputs, replay, policy, fixture_manifest())
    missing = StressScenario(
        scenario_id="funding-missing",
        kind="funding",
        families=(),
        raw_kinds=(),
        collateral_families=(),
        burst_minutes=None,
        cost_multiplier=None,
        delay_minutes=None,
        funding_mode="required_missing",
        failure_code=None,
    )
    result = stress_verdict(missing, metrics, 0.1, fixture_manifest(), {})
    assert result["status"] == "PASS"
    assert result["check_kind"] == "EXPECTED_UNAVAILABLE"
    assert result["net_pnl"] is None
    assert result["degradation"] is None
    assert result["observed_code"] == "FUNDING_DATA_UNAVAILABLE"


@pytest.mark.parametrize(
    "code",
    [
        "MODEL_FAILURE",
        "ARTIFACT_FAILURE",
        "SCHEMA_FAILURE",
        "FUSION_UNAVAILABLE",
        "ANOMALY_GATE_BLOCKED",
    ],
)
def test_failures_exercise_real_native_boundary_not_assigned_expected_values(real_native, code):
    from predict_engine.validation.stress import inject_native_failure

    predictions, evidence = inject_native_failure(
        real_native.loaded, real_native.rows, real_native.manifest, code
    )
    assert evidence["observed"] is True
    assert evidence["observed_code"] == code
    assert evidence["boundary_calls"] > 0
    assert all(p.signal_status != "PASS" for p in predictions)
    if code == "ANOMALY_GATE_BLOCKED":
        assert any(
            p.prediction_status == "AVAILABLE" and p.anomaly_state == "UNSAFE" for p in predictions
        )


def test_raw_reader_and_rebuilder_reject_substituted_paths_and_undeclared_scenario(
    eligible, tmp_path
):
    import pytest

    from predict_engine.validation.source import read_oos
    from predict_engine.validation.stress import (
        authorize_raw_snapshot,
        load_raw_snapshot,
        rebuild_stress_rows,
    )
    from tests.validation.test_preflight_lifecycle import checked, claim, frozen

    manifest = frozen(eligible)
    checked_case = checked(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    authorization = authorize_raw_snapshot(checked_case, manifest, receipt, registry)
    copied = tmp_path / "raw-copy.json"
    copied.write_bytes(eligible.raw.read_bytes())
    roots = dict(eligible.roots) | {manifest.request.raw_snapshot.artifact_id: copied}
    with pytest.raises(ValueError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        load_raw_snapshot(
            manifest.request.raw_snapshot, roots, manifest, authorization=authorization
        )
    batches = load_raw_snapshot(
        manifest.request.raw_snapshot, checked_case.roots, manifest, authorization=authorization
    )
    rows = read_oos(checked_case, manifest, receipt, registry)
    undeclared = manifest.request.stress.scenarios[0].model_copy(
        update={"scenario_id": "undeclared"}
    )
    with pytest.raises(ValueError, match="EVALUATION_MANIFEST_INVALID"):
        rebuild_stress_rows(batches, rows, undeclared, manifest, authorization=authorization)


def test_rebuilt_raw_rows_run_real_frozen_native_and_references(tmp_path, monkeypatch, real_native):
    from predict_engine.validation.comparators import freeze_comparators
    from predict_engine.validation.predictions import _paired_rows
    from predict_engine.validation.preflight import freeze_manifest
    from predict_engine.validation.source import read_oos
    from predict_engine.validation.stress import rebuild_stress_rows
    from tests.integration.test_locked_oos_validation import eligible_runtime
    from tests.validation.test_preflight_lifecycle import checked, claim

    case = eligible_runtime(tmp_path, monkeypatch, real_native)
    checked_case = checked(case)
    comparators = freeze_comparators(checked_case, tmp_path / "comparators")
    manifest = freeze_manifest(checked_case, comparators)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    rows = read_oos(checked_case, manifest, receipt, registry)
    from predict_engine.validation.stress import authorize_raw_snapshot, load_raw_snapshot

    authorization = authorize_raw_snapshot(checked_case, manifest, receipt, registry)
    batches = load_raw_snapshot(
        manifest.request.raw_snapshot, checked_case.roots, manifest, authorization=authorization
    )
    declared = next(s for s in manifest.request.stress.scenarios if s.kind == "burst")
    # Candle-declared scenario leaves aggTrade observations intact; real canonical pipeline
    # still executes and native models/references infer without fitting anything.
    rebuilt = rebuild_stress_rows(batches, rows, declared, manifest, authorization=authorization)
    monkeypatch.setattr(
        "predict_engine.models.adapters.fit",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("OOS refit")),
    )
    result = _paired_rows(checked_case, manifest, comparators, rebuilt)
    assert {p.path_id for p in result} == {declared.scenario_id}
    assert any(p.comparator_id == "candidate" for p in result)
    assert {p.target_value for p in result if p.task == "forward_return"} == {0.0}


def test_authorized_active_perpetual_replay_observed_and_intentionally_missing_funding(
    tmp_path, monkeypatch, real_native
):
    import json
    from hashlib import sha256

    import pyarrow.parquet as pq

    from predict_engine.simulation.artifacts import canonical, file_digest
    from predict_engine.simulation.replay_source import funding_schema
    from predict_engine.simulation.simulator import simulate
    from predict_engine.validation.comparators import freeze_comparators
    from predict_engine.validation.contracts import ArtifactRef
    from predict_engine.validation.metrics import economic_metrics
    from predict_engine.validation.predictions import paired_predictions
    from predict_engine.validation.preflight import freeze_manifest
    from predict_engine.validation.source import (
        authorized_replay_inputs,
        replay_authorization,
        replay_policy,
    )
    from predict_engine.validation.stress import stress_verdict
    from tests.integration.test_locked_oos_validation import eligible_runtime
    from tests.validation.test_preflight_lifecycle import checked, claim, publication, put

    case = eligible_runtime(tmp_path, monkeypatch, real_native)
    seal = json.loads(case.seal.read_bytes())
    from datetime import datetime

    start, end = datetime.fromisoformat(seal["start"]), datetime.fromisoformat(seal["end"])
    root = tmp_path / "funding"
    root.mkdir()
    events = [
        dict(
            instrument="BTCUSDT",
            event_time=start + timedelta(minutes=3),
            available_time=start + timedelta(minutes=3),
            rate=0.001,
            source_ref="observed-payment",
        )
    ]
    coverage = [
        dict(
            instrument="BTCUSDT",
            start=start,
            end=end,
            complete=True,
            source_ref="observed-coverage",
            event_count=1,
        )
    ]
    for name, rows in (("events", events), ("coverage", coverage)):
        pq.write_table(
            pa.Table.from_pylist(rows, schema=funding_schema(name)), root / f"{name}.parquet"
        )
    payload = dict(
        schema_version=1,
        dataset_id=seal["dataset_id"],
        dataset_sha256=seal["dataset_checksum"],
        fold_manifest_sha256=file_digest(case.phase04 / "fold-manifest.json"),
        universe=["BTCUSDT"],
        locked_oos_state="SEALED/NOT_EVALUATED",
        start=start.isoformat(),
        end=end.isoformat(),
        files={f"{n}.parquet": file_digest(root / f"{n}.parquet") for n in ("events", "coverage")},
    )
    identity = sha256(canonical(payload)).hexdigest()
    put(root / "manifest.json", payload | {"artifact_id": identity})
    publication(root)
    ref = ArtifactRef(
        artifact_id=identity,
        sha256=file_digest(root / "manifest.json"),
        kind="funding",
        schema_version=1,
    )
    case.request = case.request.model_copy(update={"funding_artifact": ref})
    case.roots[identity] = root / "manifest.json"
    checked_case = checked(case)
    comparators = freeze_comparators(checked_case, tmp_path / "comparators")
    manifest = freeze_manifest(checked_case, comparators)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    predictions = paired_predictions(checked_case, manifest, receipt, registry, comparators)
    event = next(
        p
        for p in predictions
        if p.comparator_id == "candidate" and p.task == "direction" and p.decision_time == start
    )
    active = (
        event.model_copy(update=dict(fused_score=0.3, signal_status="PASS", anomaly_state="SAFE")),
    )
    metrics_by_mode = {}
    for mode in ("present", "required_missing"):
        scenario = next(
            s
            for s in manifest.request.stress.scenarios
            if s.kind == "funding" and s.funding_mode == mode
        )
        source = tuple(p.model_copy(update={"path_id": scenario.scenario_id}) for p in active)
        inputs = authorized_replay_inputs(
            checked_case,
            manifest,
            receipt,
            registry,
            source,
            path_id=scenario.scenario_id,
            horizon_minutes=5,
            scenario_id=scenario.scenario_id,
        )
        policy = replay_policy(manifest, 5, scenario_id=scenario.scenario_id)
        auth = replay_authorization(
            manifest, receipt, registry, inputs, policy, scenario_id=scenario.scenario_id
        )
        replayed = simulate(inputs, policy, authorization=auth)
        metrics_by_mode[mode] = economic_metrics(
            inputs, replayed, policy, manifest, authorization=auth
        )
        if mode == "required_missing":
            verdict = stress_verdict(scenario, metrics_by_mode[mode], 0.1, manifest, {})
            assert verdict["status"] == "PASS" and verdict["degradation"] is None
            assert verdict["net_pnl"] is None
    assert metrics_by_mode["present"]["funding_pnl"] == pytest.approx(-0.001)
    assert metrics_by_mode["present"]["economic_complete"] is True
    assert metrics_by_mode["required_missing"]["economic_complete"] is False
