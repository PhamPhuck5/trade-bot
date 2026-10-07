from __future__ import annotations

from predict_engine.simulation.accounting import require_finite_pnl
from predict_engine.simulation.contracts import SimulationConfig
from predict_engine.simulation.metrics import CandidateMetrics


def select_policy(
    metrics: tuple[CandidateMetrics, ...], config: SimulationConfig
) -> CandidateMetrics | None:
    """Anchor each equivalence set to its optimum, avoiding chained tolerance ties."""
    for row in metrics:
        require_finite_pnl(row.primary_score, row.max_drawdown, row.turnover)
    eligible = [
        m
        for m in metrics
        if m.supported
        and m.economic_complete
        and m.primary_score is not None
        and m.max_drawdown is not None
    ]
    if not eligible:
        return None
    best = max(float(m.primary_score) for m in eligible if m.primary_score is not None)
    eligible = [
        m
        for m in eligible
        if m.primary_score is not None and best - m.primary_score <= config.equivalence_tolerance
    ]
    lowest = min(float(m.max_drawdown) for m in eligible if m.max_drawdown is not None)
    eligible = [
        m
        for m in eligible
        if m.max_drawdown is not None and m.max_drawdown - lowest <= config.equivalence_tolerance
    ]
    return min(eligible, key=lambda m: (m.turnover, -m.threshold, m.canonical_config))
