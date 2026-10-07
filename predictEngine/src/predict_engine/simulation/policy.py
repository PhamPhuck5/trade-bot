from __future__ import annotations

from math import isfinite

from predict_engine.simulation.contracts import HOLD_STATUSES, PredictionEvent, SimulationError


def target_intent(event: PredictionEvent, threshold: float) -> int | None:
    """Map a PASS score to a discrete target; failures preserve existing expiry.

    SUSPICIOUS is preserved as event warning metadata, not a substitute PASS status.
    MARKET_MODE_UNSUPPORTED is an expected outcome for the simulator to persist.
    """
    if not isfinite(threshold) or not 0 < threshold <= 1:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    if event.status in HOLD_STATUSES:
        return None
    if event.status != "PASS":
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    if event.market_type not in {"spot", "usd_m_perpetual"}:
        raise SimulationError("MARKET_MODE_UNSUPPORTED")
    score = event.fused_score
    if score is None:
        return None
    if not isfinite(score) or not -1 <= score <= 1:
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    if score >= threshold:
        return 1
    if score <= -threshold and event.market_type != "spot":
        return -1
    return 0
