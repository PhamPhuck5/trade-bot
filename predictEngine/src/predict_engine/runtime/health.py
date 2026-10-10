from datetime import datetime

from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.runtime.config import LateRequestAction, RuntimePolicy
from predict_engine.runtime.contracts import HealthState


class RequestTimeDecision(FrozenModel):
    allowed: bool
    effective_as_of: UtcDateTime
    reason: str | None = None
    warnings: tuple[str, ...] = ()


class GateDecision(FrozenModel):
    allowed: bool
    reason: str | None = None
    warnings: tuple[str, ...] = ()


def evaluate_request_time(
    *, as_of: datetime, received_at: datetime, policy: RuntimePolicy
) -> RequestTimeDecision:
    # Validate direct in-process clock input with the same UTC boundary as requests.
    if received_at.tzinfo is None or as_of.tzinfo is None:
        raise ValueError("runtime_clock_must_be_utc_aware")
    future = (as_of - received_at).total_seconds()
    if future > policy.maximum_future_skew_seconds:
        return RequestTimeDecision(
            allowed=False, effective_as_of=received_at, reason="AS_OF_IN_FUTURE"
        )
    if future > 0:
        return RequestTimeDecision(
            allowed=True, effective_as_of=received_at, warnings=("AS_OF_CLOCK_SKEW_CLAMPED",)
        )
    limit = policy.maximum_request_delay_seconds
    if limit is not None and -future > limit:
        if policy.late_request_action == LateRequestAction.BLOCK:
            return RequestTimeDecision(
                allowed=False, effective_as_of=as_of, reason="REQUEST_DELAY_EXCEEDED"
            )
        return RequestTimeDecision(allowed=True, effective_as_of=as_of, warnings=("REQUEST_LATE",))
    return RequestTimeDecision(allowed=True, effective_as_of=as_of)


def evaluate_advisory_health(state: HealthState, policy: RuntimePolicy) -> GateDecision:
    if state == HealthState.UNSAFE:
        return GateDecision(allowed=False, reason="DATA_HEALTH_UNSAFE")
    if state == HealthState.UNKNOWN:
        return GateDecision(
            allowed=not policy.block_unknown_health,
            reason="DATA_HEALTH_UNKNOWN" if policy.block_unknown_health else None,
            warnings=("HEALTH_UNKNOWN",),
        )
    return GateDecision(
        allowed=True, warnings=("HEALTH_DEGRADED",) if state == HealthState.DEGRADED else ()
    )
