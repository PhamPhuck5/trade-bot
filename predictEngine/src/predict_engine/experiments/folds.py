from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import pyarrow.compute as pc  # type: ignore[import-untyped]

from predict_engine.data.contracts import FrozenModel
from predict_engine.experiments.contracts import (
    DatasetRef,
    ExperimentError,
    FoldSpec,
    WalkForwardConfig,
    canonical_id,
)
from predict_engine.experiments.dataset import DevelopmentReader


class FoldManifest(FrozenModel):
    dataset_id: str
    config_id: str
    folds: tuple[FoldSpec, ...]
    assignment_policy: str = "global_expanding_unique_validation_v1"


@dataclass(frozen=True)
class FoldData:
    train: Any
    validation: Any
    purged_count: int
    effective_lookahead_minutes: int
    embargo_end: datetime


def plan_folds(ref: DatasetRef, config: WalkForwardConfig) -> tuple[FoldSpec, ...]:
    manifest = ref.manifest
    if not manifest.decision_start < config.locked_oos_start <= manifest.decision_end:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    start = manifest.decision_start
    train_end = start + timedelta(days=config.minimum_train_days)
    lookahead = timedelta(minutes=manifest.effective_lookahead_minutes)
    prior: list[tuple[datetime, datetime]] = []
    folds: list[FoldSpec] = []
    while train_end + lookahead + timedelta(days=config.validation_days) <= config.locked_oos_start:
        validation_start = train_end + lookahead
        validation_end = validation_start + timedelta(days=config.validation_days)
        spec = FoldSpec(
            fold_id="",
            train_start=start,
            train_end=train_end,
            validation_start=validation_start,
            validation_end=validation_end,
            effective_lookahead_minutes=manifest.effective_lookahead_minutes,
            embargo_end=validation_end + lookahead,
            prior_embargo_windows=tuple(prior),
        )
        folds.append(spec.model_copy(update={"fold_id": canonical_id(spec)}))
        prior.append((validation_end, validation_end + lookahead))
        train_end += timedelta(days=config.step_days)
    return tuple(folds)


def read_fold(reader: DevelopmentReader, fold: FoldSpec, columns: tuple[str, ...]) -> FoldData:
    required = tuple(
        dict.fromkeys((*columns, "decision_time", "label_end_time", "base_example_id"))
    )
    train = reader.scan(fold.train_start, fold.train_end, required)
    validation = reader.scan(fold.validation_start, fold.validation_end, required)
    count = train.num_rows
    gap = timedelta(minutes=fold.effective_lookahead_minutes)
    train = train.filter(pc.less_equal(train["label_end_time"], fold.train_end))
    # Equivalent to decision+lookahead <= train_end for every manifest horizon.
    train = train.filter(pc.less_equal(train["decision_time"], fold.train_end - gap))
    for start, end in fold.prior_embargo_windows:
        mask = pc.or_(
            pc.less(train["decision_time"], start), pc.greater_equal(train["decision_time"], end)
        )
        train = train.filter(mask)
    validation = validation.filter(pc.less_equal(validation["label_end_time"], fold.validation_end))
    validation = validation.filter(
        pc.less_equal(validation["decision_time"], fold.validation_end - gap)
    )
    if set(train["base_example_id"].to_pylist()) & set(validation["base_example_id"].to_pylist()):
        raise ExperimentError("FOLD_LEAKAGE_DETECTED")
    return FoldData(
        train=train.select(columns),
        validation=validation.select(columns),
        purged_count=count - train.num_rows,
        effective_lookahead_minutes=fold.effective_lookahead_minutes,
        embargo_end=fold.embargo_end,
    )
