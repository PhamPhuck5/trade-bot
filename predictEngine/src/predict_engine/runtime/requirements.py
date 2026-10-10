from __future__ import annotations

from typing import Any

from pydantic import field_validator

from predict_engine.data.contracts import FrozenJsonObject, FrozenModel, InstrumentKey
from predict_engine.experiments.contracts import ModelInputContract
from predict_engine.runtime.bundles import (
    AnomalyBinding,
    BundleCatalog,
    ProcessingBinding,
    payload_checksum,
)
from predict_engine.runtime.contracts import (
    InputRequirementSpec,
    ModelRole,
    TaskName,
    validate_horizons,
)
from predict_engine.runtime.implementations import FeaturePipelineRegistry


class RequirementRequest(FrozenModel):
    instrument: InstrumentKey
    horizons_minutes: tuple[int, ...]
    _horizons = field_validator("horizons_minutes")(validate_horizons)


class ResolvedInputRequirement(FrozenModel):
    resolved_requirement_id: str
    kind: str
    schema_version: str
    instrument: InstrumentKey
    parameters: FrozenJsonObject


class InputRequirementManifest(FrozenModel):
    request: RequirementRequest
    bundle_ids: dict[int, str]
    contracts: dict[int, dict[TaskName, dict[ModelRole, ModelInputContract]]]
    processing_bindings: FrozenJsonObject
    anomaly_contracts: FrozenJsonObject
    validation: FrozenJsonObject
    unavailable_horizons: tuple[int, ...]
    materialization_union: tuple[ResolvedInputRequirement, ...]


def resolve_requirement(
    requirement: InputRequirementSpec, instrument: InstrumentKey
) -> ResolvedInputRequirement:
    if requirement.kind != "market_series_v1":
        raise ValueError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")
    parameters = requirement.model_dump(mode="json")["parameters"]
    binding = parameters.pop("instrument_binding", "request")
    if binding == "request":
        resolved = instrument
    elif binding == "explicit":
        resolved = InstrumentKey.model_validate(parameters.pop("instrument"))
    elif binding == "context_symbol":
        resolved = instrument.model_copy(update={"symbol": parameters.pop("symbol")})
    else:
        raise ValueError("input_requirement_instrument_binding_invalid")
    identity = {
        "kind": requirement.kind,
        "schema_version": requirement.schema_version,
        "instrument": resolved.model_dump(mode="json"),
        "parameters": parameters,
    }
    return ResolvedInputRequirement(
        resolved_requirement_id=payload_checksum(identity),
        kind=requirement.kind,
        schema_version=requirement.schema_version,
        instrument=resolved,
        parameters=parameters,
    )


class RequirementPlanner:
    def __init__(
        self, catalog: BundleCatalog, registry: FeaturePipelineRegistry | None = None
    ) -> None:
        self._catalog = catalog
        self._registry = registry or catalog.registry

    def describe(self, request: RequirementRequest) -> InputRequirementManifest:
        bundles: dict[int, str] = {}
        contracts: dict[int, dict[TaskName, dict[ModelRole, ModelInputContract]]] = {}
        processing: dict[str, Any] = {}
        anomalies: dict[str, Any] = {}
        validation: dict[str, Any] = {}
        union: dict[str, ResolvedInputRequirement] = {}
        unavailable = []
        for horizon in request.horizons_minutes:
            bundle = self._catalog.get_optional(horizon)
            if bundle is None:
                unavailable.append(horizon)
                validation[str(horizon)] = {
                    "status": "UNAVAILABLE",
                    "reason": self._catalog.activation_failure(horizon)
                    or "HORIZON_BUNDLE_NOT_ACTIVE",
                }
                continue
            c = bundle.capabilities
            bundles[horizon], contracts[horizon] = c.bundle_id, c.contracts
            payload = c.model_dump(mode="json")
            processing[str(horizon)], anomalies[str(horizon)] = (
                payload["bindings"],
                payload["anomaly_bindings"],
            )
            validation[str(horizon)] = {
                "status": c.validation_status.value,
                "evaluation_id": c.evaluation_id,
                "restricted_diagnostics": c.restricted_diagnostics,
            }
            bindings: list[ProcessingBinding | AnomalyBinding] = [
                b for roles in c.bindings.values() for b in roles.values()
            ]
            for binding in [*bindings, *c.anomaly_bindings.values()]:
                for item in self._registry.requirements(binding.pipeline, binding.contract):
                    resolved = resolve_requirement(item, request.instrument)
                    union[resolved.resolved_requirement_id] = resolved
        return InputRequirementManifest(
            request=request,
            bundle_ids=bundles,
            contracts=contracts,
            processing_bindings=processing,
            anomaly_contracts=anomalies,
            validation=validation,
            unavailable_horizons=tuple(unavailable),
            materialization_union=tuple(union[k] for k in sorted(union)),
        )
