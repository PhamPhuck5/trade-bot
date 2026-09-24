from datetime import timedelta

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.datasets.contracts import DatasetExample
from predict_engine.labels.contracts import LabelConfig


class FoldWindow(FrozenModel):
    train_start: UtcDateTime
    train_end: UtcDateTime
    validation_start: UtcDateTime
    validation_end: UtcDateTime

    @model_validator(mode="after")
    def validate_boundaries(self) -> "FoldWindow":
        if not (
            self.train_start
            < self.train_end
            < self.validation_start
            < self.validation_end
        ):
            raise ValueError("fold_boundaries_invalid")
        return self


class FoldAssignment(FrozenModel):
    train: tuple[DatasetExample, ...]
    validation: tuple[DatasetExample, ...]
    purged_count: int = Field(ge=0)
    effective_lookahead_minutes: int = Field(gt=0)
    embargo_end: UtcDateTime


def materialize_fold(
    examples: tuple[DatasetExample, ...],
    window: FoldWindow,
    labels: LabelConfig,
) -> FoldAssignment:
    if any(
        row.targets.horizon_minutes not in labels.horizons_minutes
        or row.targets.proxy != labels.execution_proxy
        for row in examples
    ):
        raise ValueError("dataset_label_config_mismatch")
    lookahead = labels.effective_lookahead_minutes
    if window.validation_start - window.train_end < timedelta(minutes=lookahead):
        raise ValueError("fold_gap_shorter_than_effective_lookahead")
    train_candidates = tuple(
        row
        for row in examples
        if window.train_start <= row.feature.as_of < window.train_end
    )
    train = tuple(
        row
        for row in train_candidates
        if row.feature.as_of + timedelta(minutes=lookahead) <= window.train_end
        and row.targets.label_end_time <= window.train_end
    )
    validation = tuple(
        row
        for row in examples
        if window.validation_start <= row.feature.as_of < window.validation_end
        and row.feature.as_of + timedelta(minutes=lookahead) <= window.validation_end
        and row.targets.label_end_time <= window.validation_end
    )
    if {row.base_example_id for row in train}.intersection(
        row.base_example_id for row in validation
    ):
        raise ValueError("base_example_crosses_fold")
    return FoldAssignment(
        train=train,
        validation=validation,
        purged_count=len(train_candidates) - len(train),
        effective_lookahead_minutes=lookahead,
        embargo_end=window.validation_end + timedelta(minutes=lookahead),
    )
