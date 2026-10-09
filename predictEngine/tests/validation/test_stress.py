from __future__ import annotations

from datetime import timedelta

import pyarrow as pa

from predict_engine.validation.contracts import StressScenario
from tests.unit.features.test_quality_pipeline import trade_batch
from tests.validation.support import fixture_manifest, utc
from tests.validation.test_predictions_source import real_native as real_native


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
    from predict_engine.validation.stress import rebuild_stress_rows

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
    rebuilt = rebuild_stress_rows((batch,), table, scenario(), fixture_manifest())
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
    assert {r["material_class"] for r in fallback} == {"bounded_delay", "partial_core_window"}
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


def test_rebuilt_raw_rows_run_real_frozen_native_and_references(tmp_path, monkeypatch, real_native):
    from predict_engine.validation.comparators import freeze_comparators
    from predict_engine.validation.predictions import _paired_rows
    from predict_engine.validation.preflight import freeze_manifest
    from predict_engine.validation.source import read_oos
    from predict_engine.validation.stress import rebuild_stress_rows
    from tests.validation.test_predictions_source import integrated_source
    from tests.validation.test_preflight_lifecycle import checked, claim

    case = integrated_source(tmp_path, monkeypatch, real_native)
    checked_case = checked(case)
    comparators = freeze_comparators(checked_case, tmp_path / "comparators")
    manifest = freeze_manifest(checked_case, comparators)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    rows = read_oos(checked_case, manifest, receipt, registry)
    batch = trade_batch(rows["decision_time"][0].as_py() - timedelta(minutes=61), 75)
    declared = next(s for s in manifest.request.stress.scenarios if s.kind == "burst")
    # Candle-declared scenario leaves aggTrade observations intact; real canonical pipeline
    # still executes and native models/references infer without fitting anything.
    rebuilt = rebuild_stress_rows((batch,), rows, declared, manifest)
    monkeypatch.setattr(
        "predict_engine.models.adapters.fit",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("OOS refit")),
    )
    result = _paired_rows(checked_case, manifest, comparators, rebuilt)
    assert {p.path_id for p in result} == {declared.scenario_id}
    assert any(p.comparator_id == "candidate" for p in result)
    assert {p.target_value for p in result if p.task == "forward_return"} == {0.0}
