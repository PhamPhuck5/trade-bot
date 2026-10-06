from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import numpy as np
import pyarrow.compute as pc  # type: ignore[import-untyped]
from numpy.typing import NDArray

from predict_engine.experiments.contracts import ExperimentError
from predict_engine.experiments.preprocessing import input_matrix


def project(rows: Any, columns: tuple[str, ...]) -> NDArray[np.float64]:
    return input_matrix(rows, columns)


def inner_split(rows: Any, train_end: datetime, tail_days: int, lookahead: int) -> tuple[Any, Any]:
    boundary = train_end - timedelta(days=tail_days)
    gap = timedelta(minutes=lookahead)
    if rows.num_rows and pc.max(rows["decision_time"]).as_py() >= train_end:
        raise ExperimentError("OUTER_VALIDATION_USED_FOR_EARLY_STOPPING")
    fit = rows.filter(
        pc.and_(
            pc.less_equal(rows["decision_time"], boundary - gap),
            pc.less_equal(rows["label_end_time"], boundary),
        )
    )
    tail = rows.filter(
        pc.and_(
            pc.greater_equal(rows["decision_time"], boundary),
            pc.less_equal(rows["label_end_time"], train_end),
        )
    )
    if set(fit["base_example_id"].to_pylist()) & set(tail["base_example_id"].to_pylist()):
        raise ExperimentError("FOLD_LEAKAGE_DETECTED")
    return fit, tail
