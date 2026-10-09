from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isfinite

from pydantic import ValidationError

from predict_engine.simulation.contracts import (
    HOLD_STATUSES,
    DevelopmentFold,
    EvaluationLineage,
    InputLineage,
    LockedReplayWindow,
    ReplayAuthorization,
    ReplayInputs,
    SimulationError,
)


def _aligned(value: datetime) -> bool:
    return value.second == value.microsecond == 0


def _ordered(keys: list[tuple[datetime, str]]) -> None:
    if keys != sorted(keys) or len(keys) != len(set(keys)):
        raise SimulationError("PREDICTION_ORDER_INVALID")


def validate_inputs(
    inputs: ReplayInputs, *, authorization: ReplayAuthorization | None = None
) -> None:
    """Guard artifact timelines before any metric or capital path is calculated.

    Empty timelines are valid inputs; support eligibility is evaluated downstream.
    Sealed access takes priority over other timeline errors.
    """
    authenticate_replay(inputs, authorization)
    _validate_inputs(inputs)


def _validate_inputs(inputs: ReplayInputs) -> None:
    fold = inputs.fold
    timestamps = [
        stamp
        for event in inputs.predictions
        for stamp in (event.decision_time, event.available_time)
    ]
    timestamps += [stamp for bar in inputs.bars for stamp in (bar.bar_start, bar.available_time)]
    timestamps += [
        stamp for event in inputs.funding for stamp in (event.event_time, event.available_time)
    ]
    timestamps += [
        stamp for coverage in inputs.funding_coverage for stamp in (coverage.start, coverage.end)
    ]
    if isinstance(fold, LockedReplayWindow):
        if not isinstance(inputs.lineage, EvaluationLineage):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if fold.start >= fold.end or not all(_aligned(t) for t in (fold.start, fold.end)):
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if any(t < fold.start or t > fold.end for t in timestamps):
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
    else:
        if not isinstance(inputs.lineage, InputLineage):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if any(stamp >= fold.sealed_start for stamp in timestamps):
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        if not (fold.train_end <= fold.validation_start < fold.validation_end <= fold.sealed_start):
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if any(
            not _aligned(stamp)
            for stamp in (
                fold.train_end,
                fold.validation_start,
                fold.validation_end,
                fold.sealed_start,
            )
        ):
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        try:
            InputLineage.model_validate(inputs.lineage.model_dump())
        except ValidationError as exc:
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH") from exc
    if (
        not inputs.universe
        or len(set(inputs.universe)) != len(inputs.universe)
        or not inputs.path_id
        or inputs.horizon_minutes <= 0
    ):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    _ordered([(event.decision_time, event.instrument) for event in inputs.predictions])
    _ordered([(bar.bar_start, bar.instrument) for bar in inputs.bars])
    _ordered([(event.event_time, event.instrument) for event in inputs.funding])
    _ordered([(coverage.start, coverage.instrument) for coverage in inputs.funding_coverage])
    for event in inputs.predictions:
        if (
            event.fold_id != fold.fold_id
            or not fold.validation_start <= event.decision_time < fold.validation_end
        ):
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if (
            event.horizon_minutes != inputs.horizon_minutes
            or event.path_id != inputs.path_id
            or event.instrument not in inputs.universe
            or not _aligned(event.decision_time)
            or event.status not in HOLD_STATUSES | {"PASS"}
            or (
                event.fused_score is not None
                and (not isfinite(event.fused_score) or not -1 <= event.fused_score <= 1)
            )
        ):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if event.available_time > event.decision_time:
            raise SimulationError("FUTURE_FILL_LEAKAGE_DETECTED")
    for bar in inputs.bars:
        if not fold.validation_start <= bar.bar_start < fold.validation_end:
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if (
            bar.instrument not in inputs.universe
            or not _aligned(bar.bar_start)
            or bar.duration_minutes != 1
            or (bar.vwap is not None and (not isfinite(bar.vwap) or bar.vwap <= 0))
        ):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if bar.available_time < bar.bar_start + timedelta(minutes=1):
            raise SimulationError("FUTURE_FILL_LEAKAGE_DETECTED")
        if bar.available_time > fold.validation_end:
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
    for payment in inputs.funding:
        if not fold.validation_start <= payment.event_time < fold.validation_end:
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if payment.instrument not in inputs.universe or not isfinite(payment.rate):
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
        if payment.available_time > payment.event_time:
            raise SimulationError("FUTURE_FILL_LEAKAGE_DETECTED")
    for coverage in inputs.funding_coverage:
        if not (fold.validation_start <= coverage.start < coverage.end <= fold.validation_end):
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if coverage.instrument not in inputs.universe:
            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")


def authenticate_replay(
    inputs: ReplayInputs, authorization: ReplayAuthorization | None, policy: object | None = None
) -> None:
    if isinstance(inputs.fold, DevelopmentFold):
        if authorization is not None:
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        return
    # The proof class is implementation-owned, never reconstructed from public payloads.
    from predict_engine.validation.source import _ReplayProof

    if authorization is None or not isinstance(authorization._proof, _ReplayProof):
        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
    authorization._proof.verify(inputs, policy)
    if (
        authorization.evaluation_id != inputs.fold.evaluation_id
        or not isinstance(inputs.lineage, EvaluationLineage)
        or authorization.receipt_id != inputs.lineage.receipt_id
    ):
        raise SimulationError("LOCKED_OOS_ACCESS_DENIED")


def guard_computed_times(
    inputs: ReplayInputs,
    times: tuple[datetime, ...],
    *,
    authorization: ReplayAuthorization | None = None,
) -> bool:
    """Development stays strictly sealed; OOS supports only actual bounded endpoints."""
    authenticate_replay(inputs, authorization)
    return _AuthenticatedReplay(inputs).guard(times)


@dataclass(frozen=True)
class _AuthenticatedReplay:
    """Invocation-local state, issued only after the shared entry authenticates."""

    inputs: ReplayInputs

    def guard(self, times: tuple[datetime, ...]) -> bool:
        if isinstance(self.inputs.fold, DevelopmentFold):
            if any(t >= self.inputs.fold.sealed_start for t in times):
                raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
            return True
        return all(self.inputs.fold.start <= t <= self.inputs.fold.end for t in times)
