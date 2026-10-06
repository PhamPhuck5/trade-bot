from __future__ import annotations

from typing import Any

import numpy as np
from pydantic import Field

from predict_engine.data.contracts import FrozenModel


class GateConfig(FrozenModel):
    version: str = "phase05_research_gates_v1"
    minimum_fold_win_rate: float = Field(default=0.60, ge=0, le=1)
    maximum_relative_degradation: float = Field(default=0.10, ge=0)
    maximum_seed_spread: float = Field(default=0.05, ge=0)
    minimum_condition_folds: int = Field(default=5, gt=0)
    minimum_condition_weighted_examples: int = Field(default=500, gt=0)
    maximum_ece_degradation: float = Field(default=0.0, ge=0)


def paired_gate(
    candidate: Any, reference: Any, config: GateConfig, minimum_folds: int
) -> dict[str, Any]:
    a, b = np.asarray(candidate, dtype=float), np.asarray(reference, dtype=float)
    if (
        a.shape != b.shape
        or len(a) < minimum_folds
        or not np.isfinite(a).all()
        or not np.isfinite(b).all()
    ):
        return {"status": "INSUFFICIENT_EVAL_SUPPORT", "folds": len(a)}
    win = float(np.mean(a < b))
    median, baseline = float(np.median(a)), float(np.median(b))
    worst = float(np.max((a - b) / np.maximum(b, 1e-12)))
    passed = (
        median < baseline
        and win >= config.minimum_fold_win_rate
        and worst <= config.maximum_relative_degradation
    )
    return {
        "status": "PASS" if passed else "CANDIDATE_GATE_FAILED",
        "folds": len(a),
        "median": median,
        "baseline_median": baseline,
        "worst": float(np.max(a)),
        "dispersion": float(np.std(a)),
        "win_rate": win,
        "worst_relative_degradation": worst,
    }


def supported_set(conditions: dict[str, bool], mandatory: tuple[str, ...]) -> dict[str, Any]:
    supported = sorted(name for name, passes in conditions.items() if passes)
    missing = sorted(set(mandatory) - set(supported))
    return {
        "status": "PASS" if supported and not missing else "INSUFFICIENT_CONDITION_SUPPORT",
        "supported": supported,
        "missing_mandatory_classes": missing,
        "full_pair_eligible": bool(supported) and not missing,
    }


def seed_stability(
    evidence: list[dict[str, Any]],
    config: GateConfig,
    minimum_folds: int,
    required_conditions: tuple[str, ...],
) -> dict[str, Any]:
    if len(evidence) != 3 or any(len(item["fold_losses"]) < minimum_folds for item in evidence):
        return {"status": "INSUFFICIENT_EVAL_SUPPORT", "spread": None}
    medians = [float(np.median(item["fold_losses"])) for item in evidence]
    spread = (max(medians) - min(medians)) / max(medians[0], 1e-12)
    if any(item["gate"]["status"] != "PASS" for item in evidence):
        return {"status": "CANDIDATE_GATE_FAILED", "spread": spread}
    if any(
        not item.get("conditions", {}).get(condition, {}).get("passes")
        for item in evidence
        for condition in required_conditions
    ):
        return {"status": "CONDITION_SET_REJECTED_AFTER_RETRAIN", "spread": spread}
    return {
        "status": "PASS" if spread <= config.maximum_seed_spread else "SEED_INSTABILITY_EXCEEDED",
        "spread": spread,
    }


def family_completion(families: list[dict[str, Any]], minimum_folds: int) -> str:
    if {item["family"] for item in families} != {"lightgbm", "xgboost"}:
        return "INSUFFICIENT_EVAL_SUPPORT"
    if any(
        item["status"] == "RESOURCE_BUDGET_EXCEEDED"
        or item.get("study", {}).get("status") == "RESOURCE_BUDGET_EXCEEDED"
        for item in families
    ):
        return "RESOURCE_BUDGET_EXCEEDED"
    if any(
        item["status"] != "PASS"
        or item.get("study", {}).get("status") != "PASS"
        or len(item.get("evidence", {}).get("fold_losses", [])) < minimum_folds
        for item in families
    ):
        return "INSUFFICIENT_EVAL_SUPPORT"
    return "PASS"
