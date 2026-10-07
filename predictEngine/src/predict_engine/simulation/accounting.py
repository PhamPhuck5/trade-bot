from __future__ import annotations

from math import isfinite

from predict_engine.simulation.contracts import SimulationError


def execution_cost(q_before: float, q_after: float, *, round_trip_bps: float) -> float:
    if not all(isfinite(x) for x in (q_before, q_after, round_trip_bps)) or round_trip_bps < 0:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    return abs(q_after - q_before) * round_trip_bps / 2 / 10000


def market_return(q: float, previous_price: float, price: float) -> float:
    if not all(isfinite(x) for x in (q, previous_price, price)) or min(previous_price, price) <= 0:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    result = q * (price / previous_price - 1)
    if not isfinite(result):
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    return result


def require_finite_pnl(*values: float | None) -> None:
    if any(value is not None and not isfinite(value) for value in values):
        raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
