from __future__ import annotations

import logging
from datetime import UTC, datetime
from time import perf_counter
from typing import Any

from pydantic import ValidationError

from predict_engine.runtime.audit import AuditSink, BestEffortAuditRecorder, NullAuditSink
from predict_engine.runtime.bundles import (
    ArtifactRuntimeError,
    BundleCatalog,
    BundleRuntimeError,
    payload_checksum,
)
from predict_engine.runtime.config import RuntimePolicy
from predict_engine.runtime.contracts import (
    AnomalyState,
    DirectionTaskOutput,
    FeatureDiagnostics,
    HorizonPredictionResult,
    PredictionEnvelope,
    PredictionRequest,
    PredictionStatus,
    ReturnTaskOutput,
    RiskTaskOutput,
    TaskModelLineage,
    TaskName,
    TaskOutput,
    TaskPredictions,
)
from predict_engine.runtime.features import (
    ContractEvaluator,
    FeaturePipelineRegistry,
    HorizonInputAssessor,
    PredictorProjector,
    RuntimeFeatureAssembler,
    pipeline_key,
)
from predict_engine.runtime.health import evaluate_advisory_health, evaluate_request_time
from predict_engine.runtime.requirements import (
    InputRequirementManifest,
    RequirementPlanner,
    RequirementRequest,
)
from predict_engine.runtime.routing import route_model


def input_fingerprint(request: PredictionRequest) -> str:
    batches = []
    for batch in request.batches:
        payload = batch.model_dump(mode="json")
        payload.pop("next_cursor", None)
        batches.append(payload)
    return payload_checksum(
        {
            "instrument": request.instrument.model_dump(mode="json"),
            "requested_as_of": request.as_of.isoformat(),
            "batches": batches,
            "source_refs": [ref.model_dump(mode="json") for ref in request.source_refs],
        }
    )


def validate_task_output_matches_task(task: TaskName, output: TaskOutput) -> None:
    expected = {
        TaskName.DIRECTION: DirectionTaskOutput,
        TaskName.FORWARD_RETURN: ReturnTaskOutput,
        TaskName.REALIZED_RISK: RiskTaskOutput,
    }
    if not isinstance(output, expected[task]):
        raise ValueError("TASK_OUTPUT_CONTRACT_MISMATCH")
    # Revalidate even adapter objects copied without Pydantic validation.
    expected[task].model_validate(output.model_dump())


class InferenceRuntime:
    def __init__(
        self,
        catalog: BundleCatalog,
        *,
        policy: RuntimePolicy | None = None,
        assembler: RuntimeFeatureAssembler | None = None,
        audit_sink: AuditSink | None = None,
        registry: FeaturePipelineRegistry | None = None,
    ) -> None:
        self._catalog = catalog
        self._policy = policy or RuntimePolicy()
        self._registry = registry or catalog.registry
        self._assembler = assembler or RuntimeFeatureAssembler(self._registry)
        self._assessor = HorizonInputAssessor()
        self._projector = PredictorProjector()
        # No configured persistence path means disabled audit, never a fictitious write receipt.
        self._audit = BestEffortAuditRecorder(
            audit_sink or NullAuditSink(),
            enabled=self._policy.audit_enabled and audit_sink is not None,
        )

    def predict(
        self, request: PredictionRequest, *, received_at: datetime | None = None
    ) -> PredictionEnvelope:
        return self._audit.record(self.predict_without_audit(request, received_at=received_at))

    def describe_requirements(self, request: RequirementRequest) -> InputRequirementManifest:
        return RequirementPlanner(self._catalog, self._registry).describe(request)

    def predict_without_audit(
        self, request: PredictionRequest, *, received_at: datetime | None = None
    ) -> PredictionEnvelope:
        now = received_at or datetime.now(UTC)
        time = evaluate_request_time(as_of=request.as_of, received_at=now, policy=self._policy)
        health = evaluate_advisory_health(request.health_state, self._policy)
        reason = time.reason if not time.allowed else health.reason if not health.allowed else None
        warnings = (*time.warnings, *health.warnings)
        fingerprint = input_fingerprint(request)
        results = tuple(
            self._predict_horizon(request, horizon, time.effective_as_of)
            if reason is None
            else HorizonPredictionResult(
                horizon_minutes=horizon,
                status=PredictionStatus.NO_PREDICTION,
                latency_ms=0,
                reason=reason,
            )
            for horizon in request.horizons_minutes
        )
        identity = payload_checksum(
            {
                "fingerprint": fingerprint,
                "effective_as_of": time.effective_as_of.isoformat(),
                "horizons": [
                    {"horizon": r.horizon_minutes, "bundle": r.bundle_id} for r in results
                ],
            }
        )
        return PredictionEnvelope(
            request_id=request.request_id or identity,
            instrument=request.instrument,
            requested_as_of=request.as_of,
            effective_as_of=time.effective_as_of,
            generated_at=now,
            health_state=request.health_state,
            input_fingerprint=fingerprint,
            source_refs=request.source_refs,
            results=results,
            audit_status="pending",
            warnings=warnings,
        )

    def _predict_horizon(
        self, request: PredictionRequest, horizon: int, cutoff: datetime
    ) -> HorizonPredictionResult:
        start = perf_counter()
        fields: dict[str, Any] = {"horizon_minutes": horizon}
        warnings: tuple[str, ...] = ()
        stage, role = "input", None

        def result(
            status: PredictionStatus, reason: str | None = None, **extra: Any
        ) -> HorizonPredictionResult:
            return HorizonPredictionResult(
                **fields,
                status=status,
                reason=reason,
                latency_ms=max(0, (perf_counter() - start) * 1000),
                warnings=warnings,
                **extra,
            )

        try:
            bundle = self._catalog.get_optional(horizon)
            if bundle is None:
                return result(
                    PredictionStatus.FAILED,
                    self._catalog.activation_failure(horizon) or "HORIZON_BUNDLE_NOT_ACTIVE",
                )
            c = bundle.capabilities
            fields.update(
                bundle_id=c.bundle_id,
                validation_status=c.validation_status,
                evaluation_id=c.evaluation_id,
                restricted_diagnostics=c.restricted_diagnostics,
            )
            if c.restricted_diagnostics and not self._policy.allow_primary_only_diagnostics:
                return result(PredictionStatus.FAILED, "PRIMARY_ONLY_DIAGNOSTICS_REQUIRED")
            if (
                horizon in request.expected_bundle_ids
                and request.expected_bundle_ids[horizon] != c.bundle_id
            ):
                return result(PredictionStatus.FAILED, "BUNDLE_VERSION_MISMATCH")
            bindings = [b for roles in c.bindings.values() for b in roles.values()]
            specs = tuple(b.pipeline for b in bindings) + tuple(
                b.pipeline for b in c.anomaly_bindings.values()
            )
            rows = self._assembler.build_required(
                batches=request.batches,
                instrument=request.instrument,
                as_of=cutoff,
                pipelines=specs,
            )
            fields["feature_diagnostics"] = tuple(
                FeatureDiagnostics(
                    pipeline_implementation_id=key[0],
                    pipeline_version=key[1],
                    pipeline_checksum=key[2],
                    quality_tier=row.quality_tier,
                    gap_profile=row.gap_profile,
                    anchor_time=row.anchor_time,
                    reasons=row.quality_reasons,
                )
                for key, row in sorted(rows.items())
            )
            assessment = self._assessor.assess(rows, c)
            fields.update(
                contract_assessments=assessment.model_dump(mode="json"),
                selected_condition=assessment.selected_condition,
                material_classes=assessment.material_classes,
            )
            route = route_model(assessment, c)
            if route.status != PredictionStatus.PREDICTED:
                return result(route.status, route.reason)
            role = route.role
            assert role is not None
            fields["selected_model_role"] = role
            gate = c.anomaly_bindings[role]
            gate_row = rows[pipeline_key(gate.pipeline)]
            gate_health = ContractEvaluator().evaluate(gate_row, gate.contract)
            if not gate_health.passed:
                return result(PredictionStatus.NO_PREDICTION, "ANOMALY_INPUT_UNAVAILABLE")
            vector = self._projector.project(gate_row, gate.contract.predictor_columns)
            stage = "anomaly"
            anomaly = bundle.score_anomaly(role, gate_row, vector)
            fields.update(
                anomaly_state=anomaly.state,
                anomaly_version=gate.detector_version,
                fusion_version=c.fusion_versions[role],
            )
            if anomaly.state == AnomalyState.UNSAFE:
                return result(PredictionStatus.NO_PREDICTION, "ANOMALY_GATE_BLOCKED")
            if anomaly.state == AnomalyState.SUSPICIOUS:
                warnings = ("ANOMALY_SUSPICIOUS",)
            outputs: dict[TaskName, TaskOutput] = {}
            lineage = []
            for task in TaskName:
                binding = c.bindings[task][role]
                stage = "input"
                predictors = self._projector.project(
                    rows[pipeline_key(binding.pipeline)], binding.contract.predictor_columns
                )
                stage = "model"
                output = bundle.predict_task(task, role, predictors)
                stage = "fusion"
                validate_task_output_matches_task(task, output)
                outputs[task] = output
                payload = binding.model_dump(mode="json")
                lineage.append(
                    TaskModelLineage(
                        task=task,
                        role=role,
                        model_version=binding.model_version,
                        contract_id=binding.contract_id,
                        contract_checksum=payload_checksum(payload["contract"]),
                        processing_id=str(binding.processing["processing_id"]),
                        processing_checksum=payload_checksum(payload["processing"]),
                        transform_checksum=payload_checksum(payload["transform"]),
                        calibration_checksum=payload_checksum(payload["calibration"]),
                        uncertainty_checksum=payload_checksum(payload["uncertainty"]),
                        pipeline_implementation_id=binding.pipeline.implementation_id,
                        pipeline_version=binding.pipeline.version,
                        pipeline_checksum=pipeline_key(binding.pipeline)[2],
                    )
                )
            fields["task_lineage"] = tuple(lineage)
            stage = "fusion"
            score = bundle.fuse(role, outputs)
            direction, returns, risk = (outputs[t] for t in TaskName)
            assert isinstance(direction, DirectionTaskOutput)
            assert isinstance(returns, ReturnTaskOutput)
            assert isinstance(risk, RiskTaskOutput)
            predictions = TaskPredictions(
                direction_probabilities=direction.probabilities,
                expected_forward_return=returns.expected_forward_return,
                predicted_realized_risk=risk.predicted_realized_risk,
                fused_score=score,
            )
            return result(PredictionStatus.PREDICTED, predictions=predictions)
        except (BundleRuntimeError, ValueError) as exc:
            if stage == "input":
                reason = (
                    "MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE"
                    if str(exc) == "MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE"
                    else "MODEL_INPUT_CONTRACT_MISMATCH"
                )
            elif stage == "anomaly":
                reason = "ANOMALY_UNAVAILABLE"
            elif stage == "fusion" or isinstance(exc, ValidationError):
                reason = "FUSION_UNAVAILABLE"
            else:
                reason = (
                    "MODEL_ARTIFACT_UNAVAILABLE"
                    if isinstance(exc, ArtifactRuntimeError)
                    else f"{role}_INFERENCE_ERROR"
                )
            return result(PredictionStatus.FAILED, reason)
        except Exception:
            # Preserve other horizons, but distinguish programmer faults from supported failures.
            logging.getLogger(__name__).exception("Runtime failure at horizon %s", horizon)
            return result(PredictionStatus.FAILED, "INTERNAL_RUNTIME_ERROR")
