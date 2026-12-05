from datetime import UTC, datetime, timedelta

import numpy as np
import pyarrow as pa

from predict_engine.experiments.contracts import FoldSpec
from predict_engine.research_actions_v2.data import feature_columns, inner_indices, train_indices


def test_feature_columns_preserve_order_and_exclude_label_and_execution_fields():
    assert feature_columns(
        ("f__return_1m", "entry_price", "target_forward_return", "base_example_id")
    ) == ("f__return_1m",)
    assert feature_columns(
        ("m__return_1m", "a__vol_5m", "c__return_1m", "c__return_60m", "sq__range_1m")
    ) == ("m__return_1m", "a__vol_5m", "c__return_1m")


def test_training_respects_label_cutoff_purge_embargo_and_utc_sampling():
    end = datetime(2026, 4, 1, tzinfo=UTC)
    fold = FoldSpec(
        fold_id="example",
        train_start=end - timedelta(days=30),
        train_end=end,
        validation_start=end + timedelta(minutes=61),
        validation_end=end + timedelta(days=14),
        embargo_end=end + timedelta(days=14, minutes=61),
        effective_lookahead_minutes=61,
        prior_embargo_windows=((end - timedelta(days=4), end - timedelta(days=3)),),
    )
    stamps = [
        end - timedelta(days=4, minutes=5),
        end - timedelta(days=4),
        end - timedelta(days=2, minutes=1),
        end - timedelta(minutes=70),
        end - timedelta(minutes=65),
        end - timedelta(minutes=60),
        end,
    ]
    labels = [stamp + timedelta(minutes=6) for stamp in stamps]
    labels[3] = end
    labels[4] = end + timedelta(minutes=1)
    assert train_indices(pa.array(stamps), pa.array(labels), fold).tolist() == [0]


def test_inner_holdout_has_14_day_tail_strict_label_cutoffs_and_61_minute_gap():
    end = datetime(2026, 4, 1, tzinfo=UTC)
    boundary = end - timedelta(days=14)
    stamps = [
        boundary - timedelta(minutes=65),
        boundary - timedelta(minutes=61),
        boundary - timedelta(minutes=60),
        boundary,
        end - timedelta(minutes=65),
        end - timedelta(minutes=5),
    ]
    labels = [stamp + timedelta(minutes=6) for stamp in stamps]
    labels[1] = boundary
    labels[5] = end
    fit, tail = inner_indices(pa.array(stamps), pa.array(labels), np.arange(6), end, 61)
    assert fit.tolist() == [0]
    assert tail.tolist() == [3, 4]
