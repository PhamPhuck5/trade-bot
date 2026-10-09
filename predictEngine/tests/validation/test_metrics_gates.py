from __future__ import annotations

import math

import pytest

from tests.validation.support import fixture_manifest, fixture_prediction


@pytest.mark.parametrize("task", ["direction", "forward_return", "realized_risk"])
def test_real_uncalibrated_reference_status_is_scored_without_refitting(task):
    from predict_engine.validation.metrics import predictive_metrics

    candidate = (
        fixture_prediction(task=task)
        if task == "direction"
        else fixture_prediction(
            task=task,
            target_direction=None,
            target_value=0.1,
            raw_probabilities=None,
            calibrated_probabilities=None,
            raw_regression=0.11,
            evaluated_regression=0.11,
        )
    )
    reference = candidate.model_copy(
        update=dict(
            comparator_id="baseline",
            prediction_status="AVAILABLE_RAW_UNCALIBRATED",
            calibrated_probabilities=None,
        )
    )
    rows = predictive_metrics((candidate, reference), fixture_manifest()).to_pylist()
    combined = [r for r in rows if r["slice_id"] == "combined"]
    assert all(r["paired_examples"] == 1 for r in combined)
    assert all(r["log_loss" if task == "direction" else "mae"] is not None for r in combined)


def test_expected_missing_funding_gate_accepts_only_observed_unavailable_behavior():
    from predict_engine.validation.contracts import StressScenario
    from predict_engine.validation.gates import stress_row_passes

    missing = StressScenario(
        scenario_id="missing",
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
    row = dict(
        status="PASS",
        check_kind="EXPECTED_UNAVAILABLE",
        failure_observed=True,
        safety_pass=True,
        observed_code="FUNDING_DATA_UNAVAILABLE",
        net_pnl=None,
        economic_complete=False,
        degradation=None,
    )
    gates = fixture_manifest().request.gates
    assert stress_row_passes(row, missing, gates)
    assert not stress_row_passes(row | {"failure_observed": False}, missing, gates)
    assert not stress_row_passes(row | {"net_pnl": 0}, missing, gates)
    cost = missing.model_copy(update=dict(kind="cost", cost_multiplier=1.5, funding_mode=None))
    assert not stress_row_passes(row, cost, gates)


def test_weighted_paired_direction_retains_raw_and_calibrated_scores():
    from predict_engine.validation.metrics import predictive_metrics

    manifest = fixture_manifest()
    predictions = tuple(
        fixture_prediction(
            base_example_id=f"base{i}",
            comparator_id=comparator,
            target_direction="up",
            sample_weight=weight,
            raw_probabilities=(0.2, 0.3, 0.5),
            calibrated_probabilities=(0.1, 0.1, probability),
        )
        for i, weight in enumerate((1, 3))
        for comparator, probability in (("candidate", 0.8), ("baseline", 0.8))
    )
    rows = predictive_metrics(predictions, manifest).to_pylist()
    combined = next(
        r for r in rows if r["comparator_id"] == "candidate" and r["slice_id"] == "combined"
    )
    assert combined["raw_log_loss"] == pytest.approx(-math.log(0.5))
    assert combined["log_loss"] == pytest.approx(-math.log(0.8))
    assert combined["paired_examples"] == 2
    assert combined["weighted_support"] == 4


def test_missing_reference_is_unavailable_not_zero_loss():
    from predict_engine.validation.metrics import predictive_metrics

    rows = predictive_metrics((fixture_prediction(),), fixture_manifest()).to_pylist()
    combined = next(r for r in rows if r["slice_id"] == "combined")
    assert combined["paired_examples"] == 0
    assert combined["log_loss"] is None
    assert "MISSING_PAIRED_PREDICTION" in combined["reasons"]


def test_daily_block_bootstrap_is_seeded_and_insufficient_support_explicit():
    from predict_engine.validation.metrics import block_bootstrap

    gates = fixture_manifest().request.gates
    first = block_bootstrap((0.01, 0.02, -0.01), gates)
    assert first == block_bootstrap((0.01, 0.02, -0.01), gates)
    assert first["effect"] == pytest.approx(0.02 / 3)
    assert first["ci_lower"] <= first["effect"] <= first["ci_upper"]
    assert block_bootstrap((), gates)["status"] == "INSUFFICIENT_LOCKED_OOS_SUPPORT"


@pytest.mark.parametrize(
    "primary,fallback,expected",
    [
        (True, True, "OOS_VALIDATED_CANDIDATE"),
        (True, False, "PRIMARY_ONLY_VALIDATED"),
        (False, True, "HORIZON_BUNDLE_REJECTED"),
        (False, False, "HORIZON_BUNDLE_REJECTED"),
    ],
)
def test_status_matrix_and_missing_classes_fail_closed(primary, fallback, expected):
    from predict_engine.validation.gates import gate_horizon

    manifest = fixture_manifest()
    predictions = tuple(
        fixture_prediction(
            comparator_id=comparator,
            target_direction="up",
            raw_probabilities=prob,
            calibrated_probabilities=prob,
        )
        for comparator, prob in (("candidate", (0.05, 0.05, 0.9)), ("baseline", (0.1, 0.1, 0.8)))
    )
    from predict_engine.validation.metrics import predictive_metrics

    regression = tuple(
        fixture_prediction(
            task=task,
            comparator_id=comparator,
            target_direction=None,
            target_value=0.1,
            raw_probabilities=None,
            calibrated_probabilities=None,
            raw_regression=value,
            evaluated_regression=value,
        )
        for task in ("forward_return", "realized_risk")
        for comparator, value in (("candidate", 0.11), ("baseline", 0.12))
    )
    predictive = predictive_metrics(predictions + regression, manifest)
    economic = dict(
        calendar_days=1,
        completed_trades=1,
        economic_complete=True,
        net_pnl=0.1 if primary else -0.1,
        baseline_net_pnl=0.01,
        max_drawdown=0.01,
        turnover=1.0,
        reconciliation_error=0.0,
        accounting_status="PASS",
        base_cost=True,
        mandatory_slices=[dict(status="PASS", degradation=0.0)],
    )
    # Fixture has no authenticated horizon condition evidence: even supplied conditions
    # cannot create it. Full fallback pass is tested with explicit frozen evidence below.
    decision = gate_horizon(manifest, 7, predictive, economic, [], [])
    assert decision["status"] == (
        "PRIMARY_ONLY_VALIDATED" if primary else "HORIZON_BUNDLE_REJECTED"
    )
    assert "INSUFFICIENT_SLICE_SUPPORT" in decision["fallback_reasons"]
    from predict_engine.validation.contracts import HorizonEvidence
    from tests.validation.support import artifact_ref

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
        mandatory_classes=manifest.request.slices.mandatory_classes,
    )
    complete = fixture_manifest(horizon_evidence=[evidence.model_dump(mode="json")])
    conditions = [
        dict(
            horizon_minutes=7,
            condition="gap",
            material_class=c,
            path_id="natural",
            paired_examples=1,
            status="PASS" if fallback else "FAIL",
            degradation=0.0,
            calibration_degradation=0.0,
            task=task,
            row_kind="marginal",
            net_pnl=0.1,
            baseline_net_pnl=0.09,
            economic_complete=True,
            completed_trades=1,
            economic_paired_examples=1,
            economic_degradation=0.0,
            economic_max_drawdown=0.01,
            economic_turnover=1.0,
            economic_reconciliation_error=0.0,
        )
        for c in complete.request.slices.mandatory_classes
        for task in ("direction", "forward_return", "realized_risk")
    ]
    conditions.extend(
        [
            conditions[0]
            | dict(task=task, condition=None, material_class=None, row_kind="aggregate")
            for task in ("direction", "forward_return", "realized_risk")
        ]
    )
    stress = [dict(horizon_minutes=7, scenario_id="fixture", status="PASS", degradation=0.0)]
    if primary:
        assert (
            gate_horizon(
                complete,
                7,
                predictive,
                economic,
                [r for r in conditions if r["task"] == "direction"],
                stress,
            )["status"]
            == "PRIMARY_ONLY_VALIDATED"
        )
    assert gate_horizon(complete, 7, predictive, economic, conditions, stress)["status"] == expected
    if primary and fallback:
        poisoned = [r | dict(net_pnl=-1000.0, economic_complete=False) for r in conditions]
        assert (
            gate_horizon(complete, 7, predictive, economic, poisoned, stress)["status"]
            == "PRIMARY_ONLY_VALIDATED"
        )


def test_weighted_return_risk_metrics_pair_outcomes_and_tail_support():
    from predict_engine.validation.contracts import EvaluationError
    from predict_engine.validation.metrics import predictive_metrics

    manifest = fixture_manifest()
    rows = tuple(
        fixture_prediction(
            base_example_id=f"b{i}",
            task="realized_risk",
            comparator_id=c,
            raw_probabilities=None,
            calibrated_probabilities=None,
            target_direction=None,
            target_value=y,
            sample_weight=w,
            raw_regression=p,
            inverse_regression=p,
            evaluated_regression=p,
        )
        for i, (y, p, w) in enumerate(((1.0, 2.0, 1.0), (3.0, 1.0, 3.0)))
        for c in ("candidate", "baseline")
    )
    result = next(
        r
        for r in predictive_metrics(rows, manifest).to_pylist()
        if r["comparator_id"] == "candidate" and r["slice_id"] == "combined"
    )
    assert result["mae"] == pytest.approx(1.75)
    assert result["rmse"] == pytest.approx(math.sqrt(3.25))
    assert result["bias"] == pytest.approx(-1.25)
    poisoned = rows[:-1] + (rows[-1].model_copy(update={"target_value": 4.0}),)
    with pytest.raises(EvaluationError):
        predictive_metrics(poisoned, manifest)


def test_missing_funding_keeps_all_daily_net_and_ratios_unavailable():
    from predict_engine.simulation.simulator import simulate
    from predict_engine.validation.metrics import economic_metrics
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case(coverage=False)
    result = economic_metrics(inputs, simulate(inputs, policy), policy, fixture_manifest())
    assert not result["economic_complete"]
    assert result["net_pnl"] is None
    assert result["sharpe"] is None
    assert result["cost_gross_ratio"] is None


def test_multiple_material_classes_each_retain_same_paired_evidence():
    from predict_engine.validation.metrics import predictive_metrics

    rows = tuple(
        fixture_prediction(
            comparator_id=c,
            role="FALLBACK",
            condition=("bounded_delay", "partial_core_window"),
            material_class="multiple",
        )
        for c in ("candidate", "baseline")
    )
    result = predictive_metrics(rows, fixture_manifest()).to_pylist()
    slices = {r["slice_id"]: r for r in result if r["comparator_id"] == "candidate"}
    assert slices["class=bounded_delay"]["paired_examples"] == 1
    assert slices["class=partial_core_window"]["paired_examples"] == 1


def test_deflated_sharpe_requires_moments_and_declared_search_count():
    from predict_engine.validation.metrics import deflated_sharpe

    assert deflated_sharpe((0.1,), 5)["value"] is None
    values = tuple((i % 7 - 2) / 100 for i in range(40))
    one = deflated_sharpe(values, 1)
    assert deflated_sharpe(values, 20)["value"] is None
    many = deflated_sharpe(values, 20, trial_sharpe_variance=0.01)
    assert 0 <= many["value"] <= one["value"] <= 1
    assert many["experiment_count"] == 20


def test_frozen_descriptive_risk_interval_coverage_is_weighted_and_explicit():
    from predict_engine.validation.metrics import predictive_metrics

    rows = tuple(
        fixture_prediction(
            task="realized_risk",
            comparator_id=c,
            target_direction=None,
            target_value=0.1,
            raw_probabilities=None,
            calibrated_probabilities=None,
            raw_regression=0.11,
            inverse_regression=0.11,
            evaluated_regression=0.11,
            interval_lower=0.09,
            interval_upper=0.12,
            uncertainty_method="development_oof_descriptive_v1",
        )
        for c in ("candidate", "baseline")
    )
    result = next(
        r
        for r in predictive_metrics(rows, fixture_manifest()).to_pylist()
        if r["comparator_id"] == "candidate" and r["slice_id"] == "combined"
    )
    assert result["interval_coverage"] == 1
    assert result["interval_status"] == "DESCRIPTIVE_FROZEN"


def test_economic_metrics_use_active_shared_accounting_and_daily_returns():
    from predict_engine.simulation.simulator import simulate
    from predict_engine.validation.metrics import economic_metrics
    from tests.unit.simulation.test_simulator import case

    inputs, policy = case()
    replay = simulate(inputs, policy)
    result = economic_metrics(inputs, replay, policy, fixture_manifest())
    assert replay.cost > 0
    assert sum(result["daily_net_returns"].values()) == pytest.approx(replay.net_pnl)
    assert result["net_pnl"] == replay.net_pnl
    assert result["execution_cost"] == replay.cost
    assert result["trade_hit_rate"] == 1
    assert result["average_trade_net"] == pytest.approx(replay.net_pnl)
    assert result["profit_factor"] is None  # No losing trades: undefined denominator.
    assert result["sharpe"] is None  # One daily observation has no variance estimate.
