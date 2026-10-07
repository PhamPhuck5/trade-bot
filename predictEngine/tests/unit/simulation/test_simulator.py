from datetime import UTC, datetime, timedelta

import pytest

from predict_engine.simulation.contracts import (
    DevelopmentFold,
    ExecutionBar,
    FundingCoverage,
    FundingEvent,
    InputLineage,
    PolicyConfig,
    PredictionEvent,
    ReplayInputs,
    SimulationConfig,
)
from predict_engine.simulation.simulator import simulate

T = datetime(2026, 1, 2, tzinfo=UTC)


def case(
    scores=((0, 0.3, "PASS"),),
    prices=(100.0, 110.0, 110.0, 110.0, 110.0),
    universe=("BTC",),
    funding=(),
    coverage=True,
    delay=0,
):
    end = T + timedelta(minutes=len(prices))
    inputs = ReplayInputs(
        fold=DevelopmentFold(
            fold_id="f",
            train_end=T - timedelta(days=1),
            validation_start=T,
            validation_end=end,
            sealed_start=end + timedelta(days=1),
        ),
        horizon_minutes=1,
        path_id="natural",
        universe=universe,
        predictions=tuple(
            PredictionEvent(
                decision_time=T + timedelta(minutes=m),
                available_time=T + timedelta(minutes=m),
                fold_id="f",
                instrument="BTC",
                market_type="usd_m_perpetual",
                horizon_minutes=1,
                path_id="natural",
                role="primary",
                status=status,
                fused_score=s,
                base_example_id=str(m),
                variant_id="v",
            )
            for m, s, status in scores
        ),
        bars=tuple(
            ExecutionBar(
                instrument="BTC",
                bar_start=T + timedelta(minutes=m),
                available_time=T + timedelta(minutes=m + 1),
                vwap=p,
            )
            for m, p in enumerate(prices)
        ),
        funding=tuple(
            FundingEvent(
                instrument="BTC",
                event_time=T + timedelta(minutes=m),
                available_time=T + timedelta(minutes=m),
                rate=r,
                source_ref="pay",
            )
            for m, r in funding
        ),
        funding_coverage=(
            FundingCoverage(instrument="BTC", start=T, end=end, complete=True, source_ref="cover"),
        )
        if coverage
        else (),
        lineage=InputLineage(
            dataset_id="d",
            dataset_sha256="a" * 64,
            fold_manifest_id="f",
            fold_manifest_sha256="b" * 64,
            bundle_id="b",
            bundle_sha256="c" * 64,
            source_status="PASS",
        ),
    )
    return inputs, PolicyConfig(
        config=SimulationConfig(
            horizon_minutes=1, universe=universe, execution_delay_minutes=delay
        ),
        threshold=0.2,
    )


def test_flat_round_trip_reconciliation():
    result = simulate(*case())
    assert result.cost == pytest.approx(0.001)
    assert result.market_pnl == pytest.approx(0.1)
    assert result.equity[-1].equity == pytest.approx(1.099)
    assert result.reconciliation_error == pytest.approx(0)
    assert result.final_positions == {"BTC": 0}


def test_reversal_and_fixed_missing_peer_weight():
    result = simulate(*case(scores=((0, 0.3, "PASS"), (1, -0.3, "PASS")), universe=("BTC", "ETH")))
    reversal = next(r for r in result.ledger if r.q_before == 0.5 and r.q_after == -0.5)
    assert reversal.cost == pytest.approx(0.0005)
    assert result.market_pnl == pytest.approx(0.05)


def test_failure_never_resets_expiry_and_half_open_funding():
    result = simulate(
        *case(scores=((0, 0.3, "PASS"), (1, 0.9, "NO_PREDICTION")), funding=((1, 0.01), (2, 0.02)))
    )
    assert result.funding_pnl == pytest.approx(-0.01)
    assert next(r for r in result.ledger if r.cause == "EXPIRY").event_time == T + timedelta(
        minutes=2
    )


def test_missing_fill_valuation_and_funding_are_explicit():
    result = simulate(*case(prices=(100.0, None, 110.0, 110.0), coverage=False))
    assert not result.complete
    assert not result.net_evaluable
    assert "EXECUTION_PRICE_MISSING" in result.reason_counts
    assert "FUNDING_DATA_UNAVAILABLE" in result.reason_counts
    assert any("valuation" in row.evidence_context for row in result.omissions)


def test_delay_uses_exact_shifted_bar():
    result = simulate(*case(prices=(100.0, 200.0, 220.0, 220.0), delay=1))
    assert next(r for r in result.ledger if r.cause == "SIGNAL").execution_price == 200.0


def test_neutral_same_timestamp_closes_before_funding():
    result = simulate(*case(scores=((0, 0.3, "PASS"), (1, 0.0, "PASS")), funding=((2, 0.02),)))
    assert result.funding_pnl == 0


def test_update_resets_expiry_and_terminal_missing_retains_position():
    result = simulate(
        *case(scores=((0, 0.3, "PASS"), (1, 0.3, "PASS")), prices=(100.0, 100.0, None))
    )
    assert result.final_positions["BTC"] == 1
    assert not result.complete


def test_spot_has_no_short_or_funding_requirement():
    inputs, policy = case(coverage=False, funding=((1, 0.02),))
    inputs = inputs.model_copy(
        update={
            "predictions": tuple(
                p.model_copy(update={"market_type": "spot"}) for p in inputs.predictions
            )
        }
    )
    result = simulate(inputs, policy)
    assert result.funding_pnl == 0
    assert result.net_evaluable
    negative = inputs.model_copy(
        update={
            "predictions": tuple(
                p.model_copy(update={"fused_score": -0.3}) for p in inputs.predictions
            )
        }
    )
    assert all(r.q_after == 0 for r in simulate(negative, policy).ledger)


def test_late_packet_is_not_a_retroactive_fill():
    inputs, policy = case()
    late = inputs.bars[0].model_copy(update={"available_time": T + timedelta(minutes=2)})
    result = simulate(inputs.model_copy(update={"bars": (late, *inputs.bars[1:])}), policy)
    assert all(r.q_after == 0 for r in result.ledger)
    assert result.reason_counts["EXECUTION_PRICE_MISSING"] == 1
    assert result.net_pnl is None


def test_unknown_economics_do_not_become_a_net_curve():
    result = simulate(*case(coverage=False))
    assert result.funding_pnl is None
    assert result.net_pnl is None
    assert result.equity[-1].equity is None
    assert result.equity[-1].pre_funding_equity == pytest.approx(1.099)
    assert result.known_funding_pnl == 0
    assert result.omissions


def test_future_prediction_cannot_change_prior_rows():
    first = simulate(*case())
    future = simulate(*case(scores=((0, 0.3, "PASS"), (3, -0.3, "PASS"))))
    assert [r for r in first.ledger if r.event_time < T + timedelta(minutes=3)] == [
        r for r in future.ledger if r.event_time < T + timedelta(minutes=3)
    ]


def test_short_receives_positive_funding_once():
    result = simulate(*case(scores=((0, -0.3, "PASS"),), funding=((1, 0.01), (2, 0.02))))
    assert result.funding_pnl == pytest.approx(0.01)


def test_missing_expiry_retries_only_flatten_at_actual_next_bar():
    result = simulate(*case(prices=(100.0, None, 110.0, 110.0)))
    close = next(r for r in result.ledger if r.q_before == 1 and r.q_after == 0)
    assert close.event_time == T + timedelta(minutes=3)
    assert result.market_pnl is None
    assert result.known_market_pnl == 0


def test_cadence_anchored_to_fold_start():
    inputs, policy = case(scores=((1, 0.3, "PASS"),))
    policy = policy.model_copy(
        update={"config": policy.config.model_copy(update={"cadence_minutes": 2})}
    )
    result = simulate(inputs, policy)
    assert result.decision_count == 3
    assert all(r.q_after == 0 for r in result.ledger)


def test_last_decision_never_leaves_position_across_fold_boundary():
    inputs, policy = case(scores=((4, 0.3, "PASS"),))
    result = simulate(inputs, policy)
    assert result.final_positions["BTC"] == 0
    assert result.complete
    assert "EXECUTION_PRICE_MISSING" not in result.reason_counts
    terminal = next(r for r in result.ledger if r.cause == "TERMINAL")
    assert terminal.warnings == ("END_OF_FOLD",)
    assert terminal.cost == 0


@pytest.mark.parametrize("price", [float("nan"), float("inf"), float("-inf")])
def test_nonfinite_execution_evidence_is_normalized_and_omitted(price):
    inputs, policy = case(prices=(price, 110.0, 110.0))
    assert inputs.bars[0].vwap is None
    assert "NaN" not in inputs.model_dump_json()
    result = simulate(inputs, policy)
    assert result.reason_counts["EXECUTION_PRICE_MISSING"] == 1
    assert result.net_pnl is None


def test_one_instrument_cannot_change_market_type_within_path():
    from predict_engine.simulation.contracts import SimulationError

    inputs, policy = case(scores=((0, 0.3, "PASS"), (1, 0.3, "PASS")))
    inputs = inputs.model_copy(
        update={
            "predictions": (
                inputs.predictions[0],
                inputs.predictions[1].model_copy(update={"market_type": "spot"}),
            )
        }
    )
    with pytest.raises(SimulationError, match="BUNDLE_MANIFEST_MISMATCH"):
        simulate(inputs, policy)


def test_valid_fallback_warning_and_expiry_metadata_survive_execution():
    inputs, policy = case()
    event = inputs.predictions[0].model_copy(
        update={"role": "fallback", "warnings": ("SUSPICIOUS",), "condition": ("supported_gap",)}
    )
    result = simulate(inputs.model_copy(update={"predictions": (event,)}), policy)
    fill = next(r for r in result.ledger if r.cause == "SIGNAL")
    assert fill.role == "fallback"
    assert fill.condition == ("supported_gap",)
    assert fill.warnings == ("SUSPICIOUS",)
    assert fill.expiry == T + timedelta(minutes=2)


def test_unsupported_failure_preserves_position_without_role_routing():
    inputs, policy = case(scores=((0, 0.3, "PASS"), (1, 0.3, "UNSUPPORTED_CONDITION")))
    result = simulate(inputs, policy)
    omitted = next(r for r in result.omissions if "UNSUPPORTED_CONDITION" in r.reasons)
    assert omitted.q_after == 1
    assert omitted.expiry == T + timedelta(minutes=2)
    assert not any(r.role == "fallback" for r in result.ledger)


def test_flat_path_needs_no_funding_but_does_not_claim_support():
    result = simulate(*case(scores=(), coverage=False))
    assert result.net_pnl == 0
    assert result.complete
    assert result.support_status == "NOT_EVALUATED"
    assert result.completed_trades == 0


def test_fractional_minute_funding_payment_uses_actual_held_interval():
    inputs, policy = case(funding=((1, 0.01),))
    payment = inputs.funding[0].model_copy(
        update={
            "event_time": T + timedelta(minutes=1, seconds=30),
            "available_time": T + timedelta(minutes=1, seconds=30),
        }
    )
    result = simulate(inputs.model_copy(update={"funding": (payment,)}), policy)
    assert result.funding_pnl == pytest.approx(-0.01)
    assert result.market_pnl == pytest.approx(0.1)
    assert result.decision_count == 5


def test_replay_rejects_requested_terminal_clock_at_seal():
    from predict_engine.simulation.contracts import SimulationError

    inputs, policy = case(scores=(), coverage=False)
    inputs = inputs.model_copy(
        update={
            "fold": inputs.fold.model_copy(update={"sealed_start": inputs.fold.validation_end}),
            "bars": inputs.bars[:-1],
        }
    )
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        simulate(inputs, policy)


def test_large_finite_payments_cannot_overflow_accounting():
    from predict_engine.simulation.contracts import SimulationError

    inputs, policy = case(funding=((1, 1e308), (2, 1e308)))
    payment = inputs.funding[1].model_copy(
        update={
            "event_time": T + timedelta(minutes=1, seconds=30),
            "available_time": T + timedelta(minutes=1, seconds=30),
        }
    )
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        simulate(inputs.model_copy(update={"funding": (inputs.funding[0], payment)}), policy)


def test_expiry_retains_held_role_condition_warning_metadata():
    inputs, policy = case()
    event = inputs.predictions[0].model_copy(
        update={"role": "fallback", "warnings": ("SUSPICIOUS",), "condition": ("supported_gap",)}
    )
    result = simulate(inputs.model_copy(update={"predictions": (event,)}), policy)
    close = next(r for r in result.ledger if r.cause == "EXPIRY")
    assert close.role == "fallback"
    assert close.condition == ("supported_gap",)
    assert close.warnings == ("SUSPICIOUS",)


def test_terminal_target_cannot_reverse_existing_exposure():
    inputs, policy = case(scores=((0, 0.3, "PASS"), (4, -0.3, "PASS")))
    inputs = inputs.model_copy(
        update={
            "horizon_minutes": 5,
            "predictions": tuple(
                p.model_copy(update={"horizon_minutes": 5}) for p in inputs.predictions
            ),
        }
    )
    policy = policy.model_copy(
        update={"config": policy.config.model_copy(update={"horizon_minutes": 5})}
    )
    result = simulate(inputs, policy)
    terminal = next(r for r in result.ledger if r.cause == "TERMINAL")
    assert terminal.q_before == 1
    assert terminal.q_after == 0
    assert terminal.cost == 0.0005
    assert terminal.warnings == ("END_OF_FOLD",)
    assert all(r.q_after >= 0 for r in result.ledger)
    assert result.complete
    assert result.cost == 0.001
