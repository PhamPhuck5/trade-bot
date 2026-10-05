from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from predict_engine.data.contracts import FrozenModel
from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.contracts import (
    ExperimentConfig,
    ExperimentError,
    ModelInputContract,
    ProcessingSpec,
    canonical_id,
)
from predict_engine.experiments.dataset import DevelopmentReader
from predict_engine.experiments.folds import plan_folds


class InputReview(FrozenModel):
    dataset_id: str
    config_id: str
    contracts: tuple[ModelInputContract, ...]
    counts: tuple[dict[str, Any], ...]
    fold_support: tuple[dict[str, Any], ...]
    review_delta: str


class FrozenReview(FrozenModel):
    review_id: str
    review: InputReview
    processing: tuple[ProcessingSpec, ...]
    state: str = "FROZEN_BEFORE_METRICS"


def contract_pairs(
    config: ExperimentConfig,
) -> tuple[tuple[ModelInputContract, ModelInputContract], ...]:
    primaries = {canonical_id(c): c for c in config.contracts if c.role == "PRIMARY"}
    pairs = []
    for fallback in config.contracts:
        if fallback.role != "FALLBACK":
            continue
        primary = primaries.get(fallback.paired_primary_id or "")
        if primary is None or (primary.task, primary.horizon_minutes) != (
            fallback.task,
            fallback.horizon_minutes,
        ):
            raise ExperimentError("MODEL_INPUT_CONTRACT_INVALID")
        pairs.append((primary, fallback))
    if len(pairs) != len(primaries) or {canonical_id(p) for p, _ in pairs} != set(primaries):
        raise ExperimentError("MODEL_INPUT_CONTRACT_INVALID")
    return tuple(pairs)


def select_population(rows: Any, assessment: Any, role: str) -> Any:
    if (
        rows.num_rows != assessment.num_rows
        or rows["base_example_id"] != assessment["base_example_id"]
        or rows["feature_variant_id"] != assessment["feature_variant_id"]
    ):
        raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION")
    mask = pc.equal(assessment["role"], role)
    selected, assessed = rows.filter(mask), assessment.filter(mask)
    base = selected["base_example_id"].to_pylist()
    multiplicity = Counter(base)
    weights = [1.0 / multiplicity[key] if role == "FALLBACK" else 1.0 for key in base]
    for name in ("condition", "partial_core_window", "bounded_delay"):
        selected = selected.append_column(name, assessed[name])
    return selected.append_column("sample_weight", pa.array(weights, type=pa.float64()))


def review_inputs(reader: DevelopmentReader, config: ExperimentConfig) -> InputReview:
    columns = tuple(
        dict.fromkeys(
            (
                "base_example_id",
                "feature_variant_id",
                "variant_kind",
                "quality_tier",
                "decision_time",
                "anchor_time",
                "horizon_minutes",
                *(col for c in config.contracts for col in c.assessor_columns),
            )
        )
    )
    rows = reader.scan(reader.ref.manifest.decision_start, config.folds.locked_oos_start, columns)
    counts, support = [], []
    folds = plan_folds(reader.ref, config.folds)
    for primary, fallback in contract_pairs(config):
        subset = rows.filter(pc.equal(rows["horizon_minutes"], primary.horizon_minutes))
        assessment = assess_inputs(subset, primary, fallback)
        roles = assessment["role"].to_pylist()
        counts.append(
            {
                "task": primary.task,
                "horizon": primary.horizon_minutes,
                "primary_id": canonical_id(primary),
                "fallback_id": canonical_id(fallback),
                **{role: roles.count(role) for role in ("PRIMARY", "FALLBACK", "UNAVAILABLE")},
                "feature_health": [
                    {
                        "name": r.name,
                        "missing_rows": int(pc.sum(subset[f"m__{r.name}"]).as_py() or 0),
                        "coverage_quantiles": np.quantile(
                            np.asarray(
                                subset[f"c__{r.name}"].to_numpy(zero_copy_only=False), dtype=float
                            ),
                            [0.01, 0.5, 0.99],
                        ).tolist(),
                        "known_age_quantiles": np.quantile(
                            np.asarray(subset[f"a__{r.name}"].drop_null().to_numpy(), dtype=float),
                            [0.01, 0.5, 0.99],
                        ).tolist()
                        if len(subset[f"a__{r.name}"].drop_null())
                        else None,
                    }
                    for r in primary.rules
                ]
                if subset.num_rows
                else [],
            }
        )
        for fold in folds:
            # Health only: count support after the manifest-wide outcome purge.
            from datetime import timedelta

            gap = timedelta(minutes=fold.effective_lookahead_minutes)
            for population, start, end in (
                ("train", fold.train_start, fold.train_end - gap),
                ("validation", fold.validation_start, fold.validation_end - gap),
            ):
                time_mask = pc.and_(
                    pc.greater_equal(subset["decision_time"], start),
                    pc.less_equal(subset["decision_time"], end),
                )
                if population == "train":
                    for embargo_start, embargo_end in fold.prior_embargo_windows:
                        time_mask = pc.and_(
                            time_mask,
                            pc.or_(
                                pc.less(subset["decision_time"], embargo_start),
                                pc.greater_equal(subset["decision_time"], embargo_end),
                            ),
                        )
                selected = assessment.filter(time_mask)
                selected_roles = selected["role"].to_pylist()
                for role in ("PRIMARY", "FALLBACK"):
                    role_mask = pc.equal(selected["role"], role)
                    evidence = selected.filter(role_mask)
                    support.append(
                        {
                            "task": primary.task,
                            "horizon": primary.horizon_minutes,
                            "role": role,
                            "fold_id": fold.fold_id,
                            "population": population,
                            "rows": selected_roles.count(role),
                            **{
                                name: sum(evidence[name].to_pylist())
                                for name in fallback.mandatory_classes
                            },
                        }
                    )
    return InputReview(
        dataset_id=reader.ref.manifest.dataset_id,
        config_id=canonical_id(config),
        contracts=config.contracts,
        counts=tuple(counts),
        fold_support=tuple(support),
        review_delta=(
            "PROPOSED: review CORE14/ROBUST8 membership and numeric rules; "
            "unchanged PIT; no predictive metrics"
        ),
    )


def freeze_review(review: InputReview, config: ExperimentConfig, output: Path) -> FrozenReview:
    if review.config_id != canonical_id(config) or review.contracts != config.contracts:
        raise ExperimentError("MODEL_INPUT_CONTRACT_INVALID")
    frozen = FrozenReview(
        review_id=canonical_id(review),
        review=review,
        processing=tuple(
            ProcessingSpec(
                role=c.role,
                input_contract_id=canonical_id(c),
                predictor_columns=c.predictor_columns,
                implementation_revision=c.implementation_revision,
                source_time_policy=c.source_time_policy,
            )
            for c in config.contracts
        ),
    )
    data = _json_bytes(frozen.model_dump(mode="json"))
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        if output.read_bytes() != data:
            raise ExperimentError("ARTIFACT_ALREADY_EXISTS")
    else:
        with output.open("xb") as stream:
            stream.write(data)
    return frozen
