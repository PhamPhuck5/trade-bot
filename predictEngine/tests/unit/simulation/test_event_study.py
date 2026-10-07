import pytest

from predict_engine.simulation.event_study import event_study

from .test_simulator import case


def test_overlapping_events_remain_independent():
    result = event_study(
        *case(scores=((0, 0.3, "PASS"), (1, 0.3, "PASS")), prices=(100.0, 110.0, 121.0, 121.0))
    )
    assert len(result.events) == 2
    assert all(e.gross_return == pytest.approx(0.1) for e in result.events)
    assert all(e.net_return == pytest.approx(0.099) for e in result.events)
    assert not hasattr(result, "equity")


def test_missing_exact_exit_is_omitted():
    result = event_study(*case(prices=(100.0, None, 120.0), coverage=False))
    assert result.events[0].net_return is None
    assert "EXECUTION_PRICE_MISSING" in result.reason_counts


def test_spot_event_needs_no_funding_and_slices_keep_metadata():
    inputs, policy = case(coverage=False)
    inputs = inputs.model_copy(
        update={
            "predictions": tuple(
                p.model_copy(
                    update={
                        "market_type": "spot",
                        "quality_tier": "SUSPICIOUS",
                        "condition": ("gap",),
                        "gap_profile": "short",
                        "market_bucket": "volatile",
                    }
                )
                for p in inputs.predictions
            )
        }
    )
    result = event_study(inputs, policy)
    assert result.events[0].net_return == pytest.approx(0.099)
    assert ("condition", "gap") in {(s.dimension, s.value) for s in result.slices}


def test_event_funding_half_open_and_missing_funding_is_nullable():
    result = event_study(*case(funding=((1, 0.01), (2, 0.02))))
    assert result.events[0].funding_return == pytest.approx(-0.01)
    assert result.events[0].net_return == pytest.approx(0.089)
    missing = event_study(*case(coverage=False))
    assert missing.events[0].gross_return == pytest.approx(0.1)
    assert missing.events[0].net_return is None
    assert not missing.net_evaluable


@pytest.mark.parametrize("price", [float("nan"), float("inf"), float("-inf")])
def test_nonfinite_event_exit_is_missing_evidence(price):
    result = event_study(*case(prices=(100.0, price, 110.0)))
    assert result.events[0].gross_return is None
    assert result.reason_counts["EXECUTION_PRICE_MISSING"] == 1


def test_event_study_rejects_mixed_market_type_for_same_instrument():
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
        event_study(inputs, policy)


def test_event_computed_exit_at_seal_is_denied_even_without_bar():
    from predict_engine.simulation.contracts import SimulationError

    inputs, policy = case(scores=((3, 0.3, "PASS"),), coverage=False)
    inputs = inputs.model_copy(
        update={
            "fold": inputs.fold.model_copy(update={"sealed_start": inputs.fold.validation_end}),
            "bars": inputs.bars[:-1],
        }
    )
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        event_study(inputs, policy)


def test_large_finite_payments_cannot_overflow_event_returns():
    from datetime import timedelta

    from predict_engine.simulation.contracts import SimulationError

    from .test_simulator import T

    inputs, policy = case(funding=((1, 1e308), (2, 1e308)))
    payment = inputs.funding[1].model_copy(
        update={
            "event_time": T + timedelta(minutes=1, seconds=30),
            "available_time": T + timedelta(minutes=1, seconds=30),
        }
    )
    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        event_study(inputs.model_copy(update={"funding": (inputs.funding[0], payment)}), policy)
