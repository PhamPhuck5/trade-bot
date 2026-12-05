"""Exact optimization of the piecewise-quadratic exposure objective."""

from math import copysign, inf, isclose, sqrt

from .contracts import AccountState, Decision, Forecast, PolicyConfig


def position_action(current: float, target: float) -> str:
    """Classify a change expressed in either signed exposure or signed units."""
    if not current:
        return "WAIT" if not target else ("OPEN_LONG" if target > 0 else "OPEN_SHORT")
    side = "LONG" if current > 0 else "SHORT"
    if not target:
        return f"CLOSE_{side}"
    if copysign(1, current) != copysign(1, target):
        return "REVERSE"
    if isclose(current, target, rel_tol=1e-12, abs_tol=1e-15):
        return "HOLD"
    return f"{'ADD' if abs(target) > abs(current) else 'REDUCE'}_{side}"


def choose_target(forecast: Forecast, state: AccountState, config: PolicyConfig) -> Decision:
    """Maximize expected utility over the feasible continuous exposure interval."""
    if state.equity <= 0:
        current = copysign(inf, state.position_qty) if state.position_qty else 0.0
        return Decision(0.0, position_action(current, 0.0), "drawdown_stop", 0.0)

    current = state.position_qty * state.mark_price / state.equity
    drawdown = (
        (state.peak_equity - state.equity) / state.peak_equity
        if state.peak_equity > state.equity
        else 0.0
    )
    cost = config.fee_rate + config.slippage
    turnover_cost = cost * config.cost_buffer
    if drawdown >= config.drawdown_stop:
        return Decision(
            0.0, position_action(current, 0.0), "drawdown_stop", -turnover_cost * abs(current)
        )
    if not forecast.quality_ok:
        target = min(config.max_gross, max(-config.max_gross, current))
        return Decision(target, position_action(current, target), "forecast_quality", 0.0)

    sigma = max(forecast.risk, 0.0001)
    cap = min(
        config.max_gross, config.daily_vol_target * sqrt(forecast.horizon_minutes / 1440) / sigma
    )
    cap *= 1 - drawdown / config.drawdown_stop
    exit_cost = cost + config.carry_reserve_per_8h * forecast.horizon_minutes / 480
    curvature = config.risk_aversion * sigma**2
    mu = forecast.expected_return

    def utility(x: float) -> float:
        return (
            mu * x - 0.5 * curvature * x**2 - turnover_cost * abs(x - current) - exit_cost * abs(x)
        )

    # Between adjacent kinks both absolute-value terms have constant slopes.
    # A maximum on each segment is at an endpoint or its stationary point.
    knots = sorted({-cap, 0.0, cap, min(cap, max(-cap, current))})
    candidates = knots.copy()
    if curvature:
        for lower, upper in zip(knots, knots[1:], strict=False):
            middle = (lower + upper) / 2
            slope = mu - copysign(turnover_cost, middle - current) - copysign(exit_cost, middle)
            stationary = slope / curvature
            if lower < stationary < upper:
                candidates.append(stationary)

    # If utility ties, avoid turnover, then prefer the smaller position.
    target = max(candidates, key=lambda x: (utility(x), -abs(x - current), -abs(x)))
    action = position_action(current, target)
    if action in {"WAIT", "HOLD"}:
        reason = "below_cost" if action == "WAIT" else "retain_exposure"
    else:
        reason = "risk_limit" if abs(target) == cap and abs(current) > cap else "optimal_target"
    return Decision(target, action, reason, utility(target))
