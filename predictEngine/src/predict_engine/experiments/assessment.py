from __future__ import annotations

from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
from numpy.typing import NDArray

from predict_engine.experiments.contracts import ExperimentError, ModelInputContract, canonical_id


def _numbers(rows: Any, name: str) -> NDArray[np.float64]:
    try:
        return np.asarray(rows[name].to_numpy(zero_copy_only=False), dtype=np.float64)
    except (KeyError, TypeError, ValueError) as error:
        raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION") from error


def _role_health(rows: Any, contract: ModelInputContract) -> tuple[Any, Any, Any]:
    n = rows.num_rows
    healthy, partial, delayed = np.ones(n, bool), np.zeros(n, bool), np.zeros(n, bool)
    decision = rows["decision_time"].to_numpy(zero_copy_only=False).astype("datetime64[us]")
    anchor = rows["anchor_time"].to_numpy(zero_copy_only=False).astype("datetime64[us]")
    age = (decision - anchor) / np.timedelta64(1, "s")
    if np.any(~np.isfinite(age) | (age < 0)):
        raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION")
    delayed |= age > contract.maximum_anchor_age_seconds
    healthy &= ~delayed
    for rule in contract.rules:
        value = _numbers(rows, f"f__{rule.name}")
        coverage = _numbers(rows, f"c__{rule.name}")
        ages = _numbers(rows, f"a__{rule.name}")
        mask_column = rows[f"m__{rule.name}"]
        if mask_column.null_count or not pa.types.is_boolean(mask_column.type):
            raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION")
        missing = np.asarray(mask_column.to_numpy(zero_copy_only=False), bool)
        malformed = np.isinf(value) | (missing != np.isnan(value))
        malformed |= ~np.isfinite(coverage) | (coverage < 0) | (coverage > 1)
        malformed |= np.isinf(ages) | (ages < 0) | (~missing & np.isnan(ages))
        if np.any(malformed):
            raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION")
        low = coverage < rule.minimum_coverage
        stale = np.isfinite(ages) & (ages > rule.maximum_age_seconds)
        partial |= missing | low
        delayed |= stale
        healthy &= ~low & ~stale
        if not rule.allow_missing:
            healthy &= ~missing
    return healthy, partial, delayed


def assess_inputs(rows: Any, primary: ModelInputContract, fallback: ModelInputContract) -> Any:
    if fallback.paired_primary_id != canonical_id(primary):
        raise ExperimentError("MODEL_INPUT_CONTRACT_INVALID")
    needed = set(primary.assessor_columns + fallback.assessor_columns) | {
        "decision_time",
        "anchor_time",
        "base_example_id",
        "feature_variant_id",
        "variant_kind",
    }
    if not needed.issubset(rows.column_names):
        raise ExperimentError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")
    p_ok, partial, delay = _role_health(rows, primary)
    f_ok, _, _ = _role_health(rows, fallback)
    observed = np.asarray([kind != "simulated_gap" for kind in rows["variant_kind"].to_pylist()])
    allowed = np.ones(rows.num_rows, bool)
    if "quality_tier" in rows.column_names:
        allowed &= np.asarray([tier != "unavailable" for tier in rows["quality_tier"].to_pylist()])
    f_ok &= allowed
    p_ok &= observed & allowed
    classes = []
    roles, reasons, conditions = [], [], []
    for index in range(rows.num_rows):
        material = tuple(
            name
            for flag, name in (
                (partial[index], "partial_core_window"),
                (delay[index], "bounded_delay"),
            )
            if flag
        )
        classes.append(material)
        if p_ok[index]:
            role, reason = "PRIMARY", "PRIMARY_INPUT_ELIGIBLE"
        elif f_ok[index] and material and set(material).issubset(fallback.supported_conditions):
            role, reason = "FALLBACK", "CONTRACTED_DEGRADATION"
        else:
            role, reason = "UNAVAILABLE", "FALLBACK_INPUT_UNSUPPORTED"
        roles.append(role)
        reasons.append(reason)
        conditions.append("+".join(material) or "healthy")
    return pa.table(
        {
            "base_example_id": rows["base_example_id"],
            "feature_variant_id": rows["feature_variant_id"],
            "role": roles,
            "reason": reasons,
            "condition": conditions,
            "partial_core_window": partial.tolist(),
            "bounded_delay": delay.tolist(),
            "material_classes": pa.array(classes, type=pa.list_(pa.string())),
        }
    )
