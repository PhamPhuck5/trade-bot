from predict_engine.data.contracts import FrozenModel
from predict_engine.runtime.bundles import HorizonBundleCapabilities
from predict_engine.runtime.contracts import ModelRole, PredictionStatus
from predict_engine.runtime.features import ContractFailureKind, HorizonInputAssessment


class RouteDecision(FrozenModel):
    status: PredictionStatus
    role: ModelRole | None = None
    reason: str | None = None


def route_model(
    assessment: HorizonInputAssessment, capabilities: HorizonBundleCapabilities
) -> RouteDecision:
    if assessment.primary_failure_kind == ContractFailureKind.INVALID:
        return RouteDecision(status=PredictionStatus.FAILED, reason="MODEL_INPUT_CONTRACT_MISMATCH")
    if assessment.all_primary_passed:
        return RouteDecision(status=PredictionStatus.PREDICTED, role=ModelRole.PRIMARY)
    if capabilities.restricted_diagnostics:
        return RouteDecision(status=PredictionStatus.NO_PREDICTION, reason="FALLBACK_NOT_VALIDATED")
    if not assessment.material_classes or not set(assessment.material_classes) <= (
        capabilities.supported_fallback_conditions
    ):
        return RouteDecision(
            status=PredictionStatus.NO_PREDICTION, reason="UNSUPPORTED_INPUT_CONDITION"
        )
    if any(
        a.failure_kind == ContractFailureKind.INVALID for a in assessment.fallback_by_task.values()
    ):
        return RouteDecision(status=PredictionStatus.FAILED, reason="MODEL_INPUT_CONTRACT_MISMATCH")
    if not assessment.all_fallback_passed:
        return RouteDecision(
            status=PredictionStatus.NO_PREDICTION, reason="FALLBACK_CONTRACT_FAILED"
        )
    return RouteDecision(status=PredictionStatus.PREDICTED, role=ModelRole.FALLBACK)
