from datetime import timedelta

import pyarrow as pa
import pytest

from .conftest import module
from .support import CORE, ROBUST, START, row_at


def pair(contract_data):
    api = module()
    p = api.ModelInputContract.model_validate(
        {
            **contract_data,
            "predictor_columns": [f"f__{n}" for n in CORE],
            "rules": [
                {
                    "name": n,
                    "allow_missing": False,
                    "minimum_coverage": 0.95,
                    "maximum_age_seconds": 120,
                }
                for n in CORE
            ],
        }
    )
    f = api.ModelInputContract.model_validate(
        {
            **contract_data,
            "role": "FALLBACK",
            "paired_primary_id": api.canonical_id(p),
            "maximum_anchor_age_seconds": 300,
            "predictor_columns": [
                f"{prefix}__{n}" for prefix in ("f", "m", "a", "c") for n in ROBUST
            ],
            "rules": [
                {
                    "name": n,
                    "allow_missing": n not in ("range_1m", "log_quote_volume_1m"),
                    "minimum_coverage": 0.6 if n in ("range_1m", "log_quote_volume_1m") else 0,
                    "maximum_age_seconds": 300,
                }
                for n in ROBUST
            ],
            "supported_conditions": ["partial_core_window", "bounded_delay"],
        }
    )
    return p, f


def test_unused_oi_and_natural_gap_do_not_reject_primary(contract_data):
    api = module("assessment")
    p, f = pair(contract_data)
    rows = pa.Table.from_pylist([row_at(START)])
    assert api.assess_inputs(rows, p, f)["role"].to_pylist() == ["PRIMARY"]


def test_partial_window_and_bounded_delay_have_separate_class_counts(contract_data):
    api = module("assessment")
    p, f = pair(contract_data)
    rows = pa.Table.from_pylist(
        [
            row_at(
                START, f__return_1m=None, m__return_1m=True, a__return_1m=None, c__return_1m=0.0
            ),
            row_at(START + timedelta(minutes=1), anchor_time=START - timedelta(minutes=2)),
        ]
    )
    result = api.assess_inputs(rows, p, f)
    assert result["role"].to_pylist() == ["FALLBACK", "FALLBACK"]
    assert result["partial_core_window"].to_pylist() == [True, False]
    assert result["bounded_delay"].to_pylist() == [False, True]


@pytest.mark.parametrize(
    "changes",
    [
        {"a__range_1m": -1.0},
        {"a__range_1m": float("inf")},
        {"m__range_1m": None},
        {"c__range_1m": float("nan")},
        {"c__range_1m": 1.1},
        {"anchor_time": START + timedelta(seconds=1)},
        {"f__range_1m": float("inf")},
    ],
)
def test_invalid_age_mask_coverage_or_future_anchor_fails_closed(contract_data, changes):
    api = module("assessment")
    p, f = pair(contract_data)
    with pytest.raises(ValueError, match="MODEL_INPUT_CONTRACT_VIOLATION"):
        api.assess_inputs(pa.Table.from_pylist([row_at(START, **changes)]), p, f)


def test_fallback_uses_robust8_not_primary_projection(contract_data):
    api = module("assessment")
    p, f = pair(contract_data)
    row = row_at(START, f__return_1m=None, m__return_1m=True, a__return_1m=None, c__return_1m=0.0)
    assert len(p.predictor_columns) == 14 and len(f.predictor_columns) == 32
    assert api.assess_inputs(pa.Table.from_pylist([row]), p, f)["role"].to_pylist() == ["FALLBACK"]
    unsupported = f.model_copy(update={"supported_conditions": ()})
    assert api.assess_inputs(pa.Table.from_pylist([row]), p, unsupported)["role"].to_pylist() == [
        "UNAVAILABLE"
    ]


def test_fallback_known_age_beyond_limit_is_not_remasked(contract_data):
    api = module("assessment")
    p, f = pair(contract_data)
    row = row_at(START, a__vol_5m=301.0)
    assert api.assess_inputs(pa.Table.from_pylist([row]), p, f)["role"].to_pylist() == [
        "UNAVAILABLE"
    ]
