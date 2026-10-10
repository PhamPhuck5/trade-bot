from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from math import isfinite, isnan
from typing import Any

from pydantic import field_serializer

from predict_engine.data.contracts import FrozenModel, InstrumentKey, MarketDataBatch
from predict_engine.experiments.assessment import _role_health
from predict_engine.experiments.contracts import ModelInputContract
from predict_engine.features import FeatureRow, PointInTimeView
from predict_engine.features.contracts import FeatureSourceQuality
from predict_engine.runtime.bundles import HorizonBundleCapabilities, payload_checksum
from predict_engine.runtime.contracts import ModelRole, PipelineSpec, TaskName
from predict_engine.runtime.implementations import (
    FeaturePipelineRegistry as FeaturePipelineRegistry,
)
from predict_engine.runtime.loading import feature_table as feature_table

type PipelineKey = tuple[str, str, str]


def pipeline_key(spec: PipelineSpec) -> PipelineKey:
    return spec.implementation_id, spec.version, payload_checksum(spec.model_dump(mode="json"))


class RuntimeFeatureAssembler:
    def __init__(self, registry: FeaturePipelineRegistry | None = None) -> None:
        self._registry = registry or FeaturePipelineRegistry.default()

    def build_required(
        self,
        *,
        batches: tuple[MarketDataBatch, ...],
        instrument: InstrumentKey,
        as_of: datetime,
        pipelines: tuple[PipelineSpec, ...],
    ) -> dict[PipelineKey, FeatureRow]:
        view = PointInTimeView()
        for batch in batches:
            view.ingest(batch)
        unique = {pipeline_key(spec): spec for spec in pipelines}
        rows = {}
        for key in sorted(unique):
            spec = unique[key]
            row = self._registry.create(spec).build(view, instrument, as_of)
            if (
                row.feature_set_version != spec.version
                or row.as_of != as_of
                or row.instrument != instrument
            ):
                raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
            rows[key] = row
        return rows


class PredictorProjector:
    def project(self, row: FeatureRow, columns: tuple[str, ...]) -> tuple[float, ...]:
        available: dict[str, Any] = {
            **{f"f__{k}": v for k, v in row.values.items()},
            **{f"m__{k}": float(v) for k, v in row.missing.items()},
            **{f"a__{k}": float("nan") if v is None else v for k, v in row.ages_seconds.items()},
            **{f"c__{k}": v for k, v in row.feature_coverage.items()},
            **{f"fc__{k.value}": v for k, v in row.family_coverage.items()},
        }
        result = []
        for name in columns:
            if name not in available:
                raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
            value = float(available[name])
            nullable = name.startswith(("f__", "a__")) and row.missing.get(name.split("__", 1)[1])
            if not isfinite(value) and not (nullable and isnan(value)):
                raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
            result.append(value)
        return tuple(result)


class ContractFailureKind(StrEnum):
    NONE = "none"
    DEGRADATION = "degradation"
    INVALID = "invalid"


class ContractAssessment(FrozenModel):
    passed: bool
    failure_kind: ContractFailureKind
    conditions: frozenset[str] = frozenset()
    reasons: tuple[str, ...] = ()
    health: dict[str, Any] = {}

    @field_serializer("conditions")
    def serialize_conditions(self, value: frozenset[str]) -> list[str]:
        return sorted(value)


def _invalid(reason: str) -> ContractAssessment:
    return ContractAssessment(
        passed=False, failure_kind=ContractFailureKind.INVALID, reasons=(reason,)
    )


class ContractEvaluator:
    def evaluate(self, row: FeatureRow, contract: ModelInputContract) -> ContractAssessment:
        if row.feature_set_version != contract.feature_version:
            return _invalid("feature_set_version_mismatch")
        if row.anchor_time is None:
            return _invalid("price_time_anchor_missing")
        age = (row.as_of - row.anchor_time).total_seconds()
        if not isfinite(age) or age < 0:
            return _invalid("price_time_anchor_invalid")
        health: dict[str, Any] = {"anchor_age_seconds": age, "features": {}}
        for rule in contract.rules:
            name = rule.name
            maps = (
                row.values,
                row.missing,
                row.ages_seconds,
                row.feature_coverage,
                row.feature_source_quality,
            )
            if any(name not in m for m in maps):
                return _invalid(f"contract_feature_unknown:{name}")
            value = row.values[name]
            missing = row.missing[name]
            known_age = row.ages_seconds[name]
            coverage = row.feature_coverage[name]
            quality = row.feature_source_quality[name]
            if (
                type(missing) is not bool
                or not isinstance(quality, FeatureSourceQuality)
                or not isinstance(value, (float, int))
                or (isnan(value) != missing)
                or (not missing and not isfinite(value))
                or (missing and quality != FeatureSourceQuality.MISSING)
                or (
                    not missing
                    and quality not in set(FeatureSourceQuality) - {FeatureSourceQuality.MISSING}
                )
                or not isinstance(coverage, (float, int))
                or not isfinite(coverage)
                or not 0 <= coverage <= 1
                or (
                    known_age is not None
                    and (
                        not isinstance(known_age, (float, int))
                        or not isfinite(known_age)
                        or known_age < 0
                    )
                )
                or (not missing and known_age is None)
            ):
                return _invalid(f"contract_feature_health_invalid:{name}")
            health["features"][name] = {
                "missing": missing,
                "age_seconds": known_age,
                "coverage": coverage,
                "source_quality": quality.value,
            }
        # Use the frozen training/validation eligibility calculation after stricter boundary guards.
        healthy, partial, delayed = _role_health(feature_table(row), contract)
        passed = bool(healthy[0])
        conditions = frozenset(
            name
            for flag, name in ((partial[0], "partial_core_window"), (delayed[0], "bounded_delay"))
            if flag
        )
        return ContractAssessment(
            passed=passed,
            failure_kind=ContractFailureKind.NONE if passed else ContractFailureKind.DEGRADATION,
            conditions=frozenset() if passed else conditions,
            reasons=("contract_pass",)
            if passed
            else tuple(f"contracted_input_degraded:{c}" for c in sorted(conditions)),
            health=health,
        )


class HorizonInputAssessment(FrozenModel):
    primary_by_task: dict[TaskName, ContractAssessment]
    fallback_by_task: dict[TaskName, ContractAssessment]
    all_primary_passed: bool
    all_fallback_passed: bool
    primary_failure_kind: ContractFailureKind
    material_classes: tuple[str, ...] = ()
    selected_condition: str | None = None
    reasons: tuple[str, ...] = ()


class HorizonInputAssessor:
    def __init__(self, evaluator: ContractEvaluator | None = None) -> None:
        self._evaluator = evaluator or ContractEvaluator()

    def assess(
        self, rows: dict[PipelineKey, FeatureRow], capabilities: HorizonBundleCapabilities
    ) -> HorizonInputAssessment:
        primary = {
            task: self._evaluator.evaluate(
                rows[pipeline_key(roles[ModelRole.PRIMARY].pipeline)],
                roles[ModelRole.PRIMARY].contract,
            )
            for task, roles in capabilities.bindings.items()
        }
        failures = [a for a in primary.values() if not a.passed]
        invalid = any(a.failure_kind == ContractFailureKind.INVALID for a in failures)
        classes = tuple(sorted(set().union(*(a.conditions for a in failures))))
        fallback = {}
        reasons = tuple(r for a in failures for r in a.reasons)
        if failures and not invalid:
            if capabilities.restricted_diagnostics:
                reasons += ("fallback_not_present",)
            else:
                fallback = {
                    task: self._evaluator.evaluate(
                        rows[pipeline_key(roles[ModelRole.FALLBACK].pipeline)],
                        roles[ModelRole.FALLBACK].contract,
                    )
                    for task, roles in capabilities.bindings.items()
                }
        return HorizonInputAssessment(
            primary_by_task=primary,
            fallback_by_task=fallback,
            all_primary_passed=not failures,
            all_fallback_passed=bool(fallback) and all(a.passed for a in fallback.values()),
            primary_failure_kind=ContractFailureKind.INVALID
            if invalid
            else ContractFailureKind.DEGRADATION
            if failures
            else ContractFailureKind.NONE,
            material_classes=classes,
            selected_condition="+".join(classes) if classes else None,
            reasons=reasons or ("all_primary_task_contracts_pass",),
        )
