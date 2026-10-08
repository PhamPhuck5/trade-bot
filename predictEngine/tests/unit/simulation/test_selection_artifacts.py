from dataclasses import replace

import pytest

from predict_engine.simulation.contracts import PolicyConfig, SimulationConfig, SimulationError
from predict_engine.simulation.metrics import CandidateMetrics, candidate_metrics, fold_metrics
from predict_engine.simulation.selection import select_policy
from predict_engine.simulation.simulator import simulate
from tests.unit.simulation.test_simulator import case


def config():
    return SimulationConfig(horizon_minutes=1, universe=("BTC",), equivalence_tolerance=0.01)


def candidate(threshold, score=1.0, drawdown=0.1, turnover=1.0):
    return CandidateMetrics(
        threshold=threshold,
        primary_score=score,
        max_drawdown=drawdown,
        turnover=turnover,
        supported=True,
        economic_complete=True,
    )


def test_equivalence_is_relative_to_maximum_not_transitive():
    rows = (candidate(0.1, 1.0), candidate(0.2, 0.991), candidate(0.5, 0.982))
    assert select_policy(rows, config()).threshold == 0.2


def test_tie_order_drawdown_turnover_and_threshold():
    rows = (
        candidate(0.5, drawdown=0.3),
        candidate(0.4, turnover=2),
        candidate(0.3),
        candidate(0.2),
    )
    assert select_policy(rows, config()).threshold == 0.3


def test_missing_economics_or_failed_support_never_wins():
    row = candidate(0.5, 10)
    assert select_policy((replace(row, economic_complete=False),), config()) is None
    assert select_policy((replace(row, supported=False),), config()) is None


def test_nonfinite_aggregation_rejected():
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        select_policy((candidate(0.2, float("inf")),), config())


def permissive(policy):
    return policy.config.model_copy(
        update={
            "min_folds": 1,
            "min_calendar_days_per_fold": 1,
            "min_predictions_per_fold": 1,
            "min_completed_trades_per_fold": 1,
            "min_predictions_per_instrument": 1,
            "min_predictions_per_condition": 1,
            "require_role_transitions": False,
        }
    )


def test_terminal_boundary_has_no_extra_calendar_day():
    inputs, policy = case()
    shift = inputs.fold.validation_start.replace(hour=23, minute=55) - inputs.fold.validation_start
    inputs = inputs.model_copy(
        update={
            "fold": inputs.fold.model_copy(
                update={
                    name: getattr(inputs.fold, name) + shift
                    for name in ("train_end", "validation_start", "validation_end", "sealed_start")
                }
            ),
            "predictions": tuple(
                p.model_copy(
                    update={
                        "decision_time": p.decision_time + shift,
                        "available_time": p.available_time + shift,
                    }
                )
                for p in inputs.predictions
            ),
            "bars": tuple(
                b.model_copy(
                    update={
                        "bar_start": b.bar_start + shift,
                        "available_time": b.available_time + shift,
                    }
                )
                for b in inputs.bars
            ),
            "funding_coverage": tuple(
                c.model_copy(update={"start": c.start + shift, "end": c.end + shift})
                for c in inputs.funding_coverage
            ),
        }
    )
    metric = fold_metrics(inputs, simulate(inputs, policy), policy)
    assert metric["calendar_days"] == 1
    assert sum(metric["daily_net_returns"].values()) == pytest.approx(0.099)


def test_missing_funding_remains_null_at_every_metric_level():
    inputs, policy = case(coverage=False)
    policy = PolicyConfig(config=permissive(policy), threshold=policy.threshold)
    fold = fold_metrics(inputs, simulate(inputs, policy), policy)
    metric = candidate_metrics((fold,), policy)
    assert list(fold["daily_net_returns"].values()) == [None]
    assert metric.primary_score is None
    assert not metric.economic_complete


def test_paths_use_worst_score_and_do_not_pool_support():
    inputs, policy = case()
    policy = PolicyConfig(config=permissive(policy), threshold=policy.threshold)
    first = fold_metrics(inputs, simulate(inputs, policy), policy)
    second = {**first, "path_id": "simulated", "median_daily_net_return": -0.5}
    metric = candidate_metrics((first, second), policy)
    assert metric.primary_score == -0.5
    assert len(metric.paths) == 2
    assert metric.turnover == 4.0
    bad = {**second, "instrument_support": {}}
    assert "INSUFFICIENT_INSTRUMENT_SUPPORT" in candidate_metrics((first, bad), policy).failures


@pytest.mark.parametrize(
    "field, reason",
    [
        ("min_folds", "INSUFFICIENT_FOLDS"),
        ("min_calendar_days_per_fold", "INSUFFICIENT_CALENDAR_DAYS"),
        ("min_predictions_per_fold", "INSUFFICIENT_PREDICTIONS"),
        ("min_completed_trades_per_fold", "INSUFFICIENT_COMPLETED_TRADES"),
        ("min_predictions_per_instrument", "INSUFFICIENT_INSTRUMENT_SUPPORT"),
    ],
)
def test_support_failures_persist(field, reason):
    inputs, policy = case()
    config = permissive(policy).model_copy(update={field: 1000})
    policy = PolicyConfig(config=config, threshold=0.2)
    fold = fold_metrics(inputs, simulate(inputs, policy), policy)
    metric = candidate_metrics((fold,), policy)
    assert reason in metric.failures
    assert select_policy((metric,), config) is None


def test_bad_accounting_is_contract_error():
    inputs, policy = case()
    replay = simulate(inputs, policy).model_copy(update={"reconciliation_error": 1.0})
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        fold_metrics(inputs, replay, policy)


def test_role_transition_support_requires_successful_execution():
    inputs, policy = case(
        scores=((0, 0.3, "PASS"), (1, 0.3, "PASS"), (2, 0.3, "PASS")),
        prices=(100.0, None, 100.0, 100.0, 100.0),
    )
    predictions = list(inputs.predictions)
    predictions[1] = predictions[1].model_copy(update={"role": "fallback", "condition": ("gap",)})
    inputs = inputs.model_copy(update={"predictions": tuple(predictions)})
    metric = fold_metrics(inputs, simulate(inputs, policy), policy)
    assert metric["role_transitions"] == []
    assert metric["role_support"].get("fallback", 0) == 0


def test_frozen_score_name_and_supported_fold_count():
    inputs, policy = case()
    policy = PolicyConfig(config=permissive(policy), threshold=0.2)
    fold = fold_metrics(inputs, simulate(inputs, policy), policy)
    metric = candidate_metrics((fold,), policy)
    assert metric.paths[0]["supported_fold_count"] == 1


def test_final_tie_is_canonical_config():
    first = replace(candidate(0.2), canonical_config="b")
    second = replace(first, canonical_config="a")
    assert select_policy((first, second), config()).canonical_config == "a"


def test_coverage_and_mandatory_condition_failures_persist():
    inputs, policy = case()
    config = permissive(policy).model_copy(
        update={"min_coverage": 1.0, "mandatory_conditions": ("missing",)}
    )
    policy = PolicyConfig(config=config, threshold=0.2)
    fold = fold_metrics(inputs, simulate(inputs, policy), policy)
    metric = candidate_metrics((fold,), policy)
    assert "INSUFFICIENT_COVERAGE" in metric.failures
    assert "INSUFFICIENT_CONDITION_SUPPORT" in metric.failures


@pytest.mark.parametrize("delay", [0, 1])
def test_unchanged_flat_valid_signals_retain_role_evidence(delay):
    inputs, policy = case(
        scores=((0, 0.0, "PASS"), (1, 0.0, "PASS"), (2, 0.0, "PASS")),
        delay=delay,
    )
    packets = list(inputs.predictions)
    packets[1] = packets[1].model_copy(update={"role": "fallback"})
    inputs = inputs.model_copy(update={"predictions": tuple(packets)})
    fold = fold_metrics(inputs, simulate(inputs, policy), policy)
    assert fold["role_support"] == {"primary": 2, "fallback": 1}
    assert [(t["from"], t["to"]) for t in fold["role_transitions"]] == [
        ("primary", "fallback"),
        ("fallback", "primary"),
    ]
    assert fold["turnover"] == 0
    assert fold["role_duration_seconds"] == {"primary": 120.0, "fallback": 60.0}


def test_metric_boundary_rejects_sealed_rows():
    inputs, policy = case()
    replay = simulate(inputs, policy)
    replay = replay.model_copy(
        update={
            "equity": (
                *replay.equity,
                replay.equity[-1].model_copy(update={"event_time": inputs.fold.sealed_start}),
            )
        }
    )
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        fold_metrics(inputs, replay, policy)


def test_new_aggregation_overflow_has_stable_accounting_code():
    from predict_engine.simulation.metrics import finite_sum

    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        finite_sum([1e308, 1e308])


def test_internal_midnight_splits_prior_mark_and_current_execution_funding():
    from datetime import timedelta

    inputs, policy = case(scores=((0, 0.3, "PASS"), (1, -0.3, "PASS")), funding=((2, 0.02),))
    shift = timedelta(hours=23, minutes=58)
    inputs = inputs.model_copy(
        update={
            "fold": inputs.fold.model_copy(
                update={
                    name: getattr(inputs.fold, name) + shift
                    for name in ("train_end", "validation_start", "validation_end", "sealed_start")
                }
            ),
            "predictions": tuple(
                p.model_copy(
                    update={
                        "decision_time": p.decision_time + shift,
                        "available_time": p.available_time + shift,
                    }
                )
                for p in inputs.predictions
            ),
            "bars": tuple(
                b.model_copy(
                    update={
                        "bar_start": b.bar_start + shift,
                        "available_time": b.available_time + shift,
                    }
                )
                for b in inputs.bars
            ),
            "funding": tuple(
                f.model_copy(
                    update={
                        "event_time": f.event_time + shift,
                        "available_time": f.available_time + shift,
                    }
                )
                for f in inputs.funding
            ),
            "funding_coverage": tuple(
                c.model_copy(update={"start": c.start + shift, "end": c.end + shift})
                for c in inputs.funding_coverage
            ),
        }
    )
    fold = fold_metrics(inputs, simulate(inputs, policy), policy)
    assert fold["daily_net_returns"]["2026-01-02"] == pytest.approx(0.0995)
    assert fold["daily_net_returns"]["2026-01-03"] == pytest.approx(0.0185)


def test_expired_role_gap_does_not_credit_live_transition():
    inputs, policy = case(scores=((0, 0.3, "PASS"), (2, 0.3, "PASS"), (3, 0.3, "PASS")))
    packets = list(inputs.predictions)
    packets[1] = packets[1].model_copy(update={"role": "fallback", "condition": ("gap",)})
    inputs = inputs.model_copy(update={"predictions": tuple(packets)})
    policy = PolicyConfig(
        config=permissive(policy).model_copy(update={"require_role_transitions": True}),
        threshold=0.2,
    )
    fold = fold_metrics(inputs, simulate(inputs, policy), policy)
    assert fold["role_support"] == {"primary": 2, "fallback": 1}
    assert [(t["from"], t["to"]) for t in fold["role_transitions"]] == [("fallback", "primary")]
    assert any(
        g["start"].endswith("00:02:00+00:00") and g["end"].endswith("00:03:00+00:00")
        for g in fold["gaps"]
    )
    metric = candidate_metrics((fold,), policy)
    assert not metric.paired_support
    assert "INSUFFICIENT_ROLE_TRANSITIONS" in metric.failures


@pytest.mark.parametrize("delay", [0, 1])
def test_flat_signal_support_expires_before_later_role(delay):
    inputs, policy = case(
        scores=((0, 0.0, "PASS"), (2, 0.3, "PASS"), (3, 0.3, "PASS")),
        prices=(100.0,) * 7,
        delay=delay,
    )
    packets = list(inputs.predictions)
    packets[1] = packets[1].model_copy(update={"role": "fallback", "condition": ("gap",)})
    inputs = inputs.model_copy(update={"predictions": tuple(packets)})
    policy = PolicyConfig(
        config=permissive(policy).model_copy(update={"require_role_transitions": True}),
        threshold=0.2,
    )
    replay = simulate(inputs, policy)
    flat = next(r for r in replay.ledger if r.cause == "SIGNAL")
    assert flat.q_after == 0
    assert flat.expiry is None
    fold = fold_metrics(inputs, replay, policy)
    assert fold["role_duration_seconds"] == {"primary": 120.0, "fallback": 60.0}
    assert [(t["from"], t["to"]) for t in fold["role_transitions"]] == [("fallback", "primary")]
    assert fold["gaps"][0] == {
        "instrument": "BTC",
        "start": f"2026-01-02T00:0{2 + delay}:00+00:00",
        "end": f"2026-01-02T00:0{3 + delay}:00+00:00",
    }
    metric = candidate_metrics((fold,), policy)
    assert not metric.paired_support
    assert not metric.supported
    assert "INSUFFICIENT_ROLE_TRANSITIONS" in metric.failures
