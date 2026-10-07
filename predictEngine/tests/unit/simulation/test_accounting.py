import pytest

from predict_engine.simulation.accounting import execution_cost


def test_turnover_cost_has_no_label_margin():
    assert execution_cost(0, 1, round_trip_bps=10) == 0.0005
    assert execution_cost(1, -1, round_trip_bps=10) == 0.001


def test_invalid_accounting_values():
    with pytest.raises(ValueError):
        execution_cost(0, 1, round_trip_bps=float("nan"))


def test_finite_prices_cannot_create_infinite_pnl():
    from predict_engine.simulation.accounting import market_return
    from predict_engine.simulation.contracts import SimulationError

    with pytest.raises(SimulationError, match="ACCOUNTING_RECONCILIATION_FAILED"):
        market_return(1, 1e-308, 1e308)
