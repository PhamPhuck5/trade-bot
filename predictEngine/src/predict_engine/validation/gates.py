from __future__ import annotations

from math import isfinite
from typing import Any, TypeGuard

from predict_engine.validation.contracts import (
    EvaluationError,
    EvaluationManifest,
    StressScenario,
    ValidationGateConfig,
)


def stress_row_passes(
    row: dict[str, Any], scenario: StressScenario, gates: ValidationGateConfig
) -> bool:
    if row.get("status") != "PASS":
        return False
    expected = (
        scenario.failure_code
        if scenario.kind == "failure"
        else "FUNDING_DATA_UNAVAILABLE"
        if scenario.kind == "funding" and scenario.funding_mode == "required_missing"
        else None
    )
    if expected is not None:
        if (
            row.get("failure_observed") is not True
            or row.get("safety_pass") is not True
            or row.get("observed_code") != expected
        ):
            return False
        if expected in {"FUNDING_DATA_UNAVAILABLE", "EXECUTION_PRICE_MISSING"}:
            return (
                row.get("check_kind") == "EXPECTED_UNAVAILABLE"
                and row.get("net_pnl") is None
                and row.get("economic_complete") is False
                and row.get("degradation") is None
            )
        return row.get("check_kind") == "EXPECTED_FAILURE" and row.get("degradation") is None
    degradation = row.get("degradation")
    return (
        isinstance(degradation, (int, float))
        and isfinite(degradation)
        and degradation <= gates.max_stress_degradation
    )


def _rows(value: Any) -> list[dict[str, Any]]:
    return value.to_pylist() if hasattr(value, "to_pylist") else list(value)


def gate_horizon(
    manifest: EvaluationManifest,
    horizon_minutes: int,
    predictive: Any,
    economic: dict[str, Any],
    conditions: Any,
    stress: Any,
) -> dict[str, Any]:
    if horizon_minutes not in manifest.horizons:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    gates = manifest.request.gates
    rows = [r for r in _rows(predictive) if r["horizon_minutes"] == horizon_minutes]
    primary_reasons: set[str] = set()
    fallback_reasons: set[str] = set()
    subgates: list[dict[str, Any]] = []
    inconclusive = False

    def check(name: str, ok: bool, reason: str, *, fallback: bool = False) -> None:
        subgates.append(
            dict(gate=name, status="PASS" if ok else "FAIL", reason=None if ok else reason)
        )
        if not ok:
            (fallback_reasons if fallback else primary_reasons).add(reason)

    def finite(value: Any) -> TypeGuard[float]:
        return isinstance(value, (float, int)) and isfinite(value)

    candidates = [
        r
        for r in rows
        if r["role"] == "PRIMARY"
        and r["comparator_id"] == "candidate"
        and r["slice_id"] == "combined"
        and r["path_id"] == "natural"
    ]
    for task in ("direction", "forward_return", "realized_risk"):
        selected = [r for r in candidates if r["task"] == task]
        if len(selected) != 1 or selected[0]["paired_examples"] < gates.min_paired_examples:
            inconclusive = True
            check(f"support:{task}", False, "INSUFFICIENT_LOCKED_OOS_SUPPORT")
            continue
        candidate = selected[0]
        metric = "log_loss" if task == "direction" else "mae"
        refs = [
            r
            for r in rows
            if r["role"] == "PRIMARY"
            and r["task"] == task
            and r["slice_id"] == "combined"
            and r["path_id"] == "natural"
            and r["comparator_id"]
            in ({c.comparator_id for c in manifest.comparators.comparators} | {"baseline"})
        ]
        reference = refs[0] if len(refs) == 1 else {}
        a, b = candidate.get(metric), reference.get(metric)
        supported = finite(a) and finite(b) and b > 0
        check(
            f"predictive_lift:{task}",
            supported
            and a is not None
            and b is not None
            and (b - a) / b >= gates.min_predictive_lift,
            "PRIMARY_GATE_FAILED",
        )
        if task == "direction":
            a, b = candidate.get("ece"), reference.get("ece")
            check(
                "calibration",
                finite(a) and finite(b) and a - b <= gates.max_calibration_degradation,
                "PRIMARY_GATE_FAILED",
            )
    # A missing task is insufficient evidence, never inferred from another task.
    days = economic.get("calendar_days", 0)
    if days < gates.min_calendar_days:
        inconclusive = True
    check("calendar_support", days >= gates.min_calendar_days, "INSUFFICIENT_LOCKED_OOS_SUPPORT")
    if economic.get("completed_trades", 0) < gates.min_executed_trades:
        inconclusive = True
    check(
        "trade_support",
        economic.get("completed_trades", 0) >= gates.min_executed_trades,
        "INSUFFICIENT_LOCKED_OOS_SUPPORT",
    )
    net, baseline = economic.get("net_pnl"), economic.get("baseline_net_pnl")
    check(
        "base_cost_net",
        economic.get("base_cost") is True
        and economic.get("economic_complete") is True
        and finite(net)
        and finite(baseline)
        and net > 0
        and net - baseline >= gates.min_net_delta,
        "PRIMARY_GATE_FAILED",
    )
    check(
        "drawdown",
        finite(economic.get("max_drawdown")) and economic["max_drawdown"] <= gates.max_drawdown,
        "PRIMARY_GATE_FAILED",
    )
    check(
        "turnover",
        finite(economic.get("turnover")) and economic["turnover"] <= gates.max_turnover,
        "PRIMARY_GATE_FAILED",
    )
    error = economic.get("reconciliation_error")
    check(
        "reconciliation",
        finite(error) and abs(error) <= gates.replay_tolerance,
        "PRIMARY_GATE_FAILED",
    )
    mandatory = economic.get("mandatory_slices", [])
    check(
        "mandatory_slices",
        bool(mandatory)
        and all(
            r.get("status") == "PASS"
            and finite(r.get("degradation"))
            and r["degradation"] <= gates.max_worst_slice_degradation
            for r in mandatory
        ),
        "INSUFFICIENT_SLICE_SUPPORT",
    )
    evidence = [e for e in manifest.horizon_evidence if e.horizon_minutes == horizon_minutes]
    declared = set(evidence[0].supported_conditions) if len(evidence) == 1 else set()
    condition_rows = [r for r in _rows(conditions) if r.get("horizon_minutes") == horizon_minutes]
    expected = [("condition", condition) for condition in sorted(declared)] + [
        ("material_class", material) for material in manifest.request.slices.mandatory_classes
    ]
    check("fallback_declarations", bool(expected), "INSUFFICIENT_SLICE_SUPPORT", fallback=True)
    for dimension, value in expected:
        for task in ("direction", "forward_return", "realized_risk"):
            matches = [
                r
                for r in condition_rows
                if r.get(dimension) == value
                and r.get("task") == task
                and r.get("path_id") == "natural"
                and r.get("row_kind") == "marginal"
                and r.get("paired_examples", 0) > 0
            ]
            support = (
                bool(matches)
                and max(r["paired_examples"] for r in matches) >= gates.min_slice_examples
            )
            check(
                f"fallback_support:{dimension}:{value}:{task}",
                support,
                "INSUFFICIENT_SLICE_SUPPORT",
                fallback=True,
            )
            quality = support and all(
                r.get("status") == "PASS"
                and finite(r.get("degradation"))
                and r["degradation"] <= gates.max_worst_slice_degradation
                and (
                    task != "direction"
                    or (
                        finite(r.get("calibration_degradation"))
                        and r["calibration_degradation"] <= gates.max_calibration_degradation
                    )
                )
                for r in matches
            )
            check(
                f"fallback_quality:{dimension}:{value}:{task}",
                quality,
                "FALLBACK_GATE_FAILED",
                fallback=True,
            )
            economically_supported = support and all(
                r.get("economic_complete") is True
                and r.get("economic_paired_examples", 0) >= gates.min_slice_examples
                and r.get("completed_trades", 0) >= gates.min_executed_trades
                for r in matches
            )
            economic_ok = economically_supported and all(
                finite(r.get("net_pnl"))
                and finite(r.get("baseline_net_pnl"))
                and finite(r.get("economic_degradation"))
                and r["economic_degradation"] <= gates.max_worst_slice_degradation
                and finite(r.get("economic_max_drawdown"))
                and r["economic_max_drawdown"] <= gates.max_drawdown
                and finite(r.get("economic_turnover"))
                and r["economic_turnover"] <= gates.max_turnover
                and finite(r.get("economic_reconciliation_error"))
                and abs(r["economic_reconciliation_error"]) <= gates.replay_tolerance
                for r in matches
            )
            check(
                f"fallback_economics:{dimension}:{value}:{task}",
                economic_ok,
                "FALLBACK_GATE_FAILED",
                fallback=True,
            )
    aggregate = [
        r
        for r in condition_rows
        if r.get("row_kind") == "aggregate"
        and r.get("path_id") == "natural"
        and r.get("task") == "direction"
    ]
    r = aggregate[0] if len(aggregate) == 1 else {}
    aggregate_ok = (
        r.get("economic_complete") is True
        and r.get("economic_paired_examples", 0) >= gates.min_slice_examples
        and r.get("completed_trades", 0) >= gates.min_executed_trades
        and finite(r.get("net_pnl"))
        and finite(r.get("baseline_net_pnl"))
        and r["net_pnl"] > 0
        and r["net_pnl"] - r["baseline_net_pnl"] >= gates.min_net_delta
    )
    check(
        "fallback_aggregate_natural_economics", aggregate_ok, "FALLBACK_GATE_FAILED", fallback=True
    )
    stress_rows = [r for r in _rows(stress) if r.get("horizon_minutes") == horizon_minutes]
    for scenario in manifest.request.stress.scenarios:
        selected = [r for r in stress_rows if r.get("scenario_id") == scenario.scenario_id]
        ok = bool(selected) and all(stress_row_passes(r, scenario, gates) for r in selected)
        check(f"stress:{scenario.scenario_id}", ok, "STRESS_LIMIT_EXCEEDED", fallback=True)
    check("stress_evidence", bool(stress_rows), "INSUFFICIENT_SLICE_SUPPORT", fallback=True)
    status = (
        ("OOS_INCONCLUSIVE" if inconclusive else "HORIZON_BUNDLE_REJECTED")
        if primary_reasons
        else "PRIMARY_ONLY_VALIDATED"
        if fallback_reasons
        else "OOS_VALIDATED_CANDIDATE"
    )
    return dict(
        horizon_minutes=horizon_minutes,
        status=status,
        primary_status="INCONCLUSIVE" if inconclusive else "FAIL" if primary_reasons else "PASS",
        fallback_status="FAIL" if fallback_reasons else "PASS",
        primary_reasons=sorted(primary_reasons),
        fallback_reasons=sorted(fallback_reasons),
        subgates=subgates,
    )
