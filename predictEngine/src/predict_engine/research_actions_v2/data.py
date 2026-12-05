"""Guarded development inputs and strict chronological splits."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from numpy.typing import NDArray

from predict_engine.experiments.contracts import FoldSpec
from predict_engine.experiments.preprocessing import input_matrix
from predict_engine.models.handoff import Handoff

CORE_METADATA = {"return_1m", "vol_5m", "range_1m", "log_quote_volume_1m"}
HORIZONS = (5, 15, 60)
MINUTE_US = 60_000_000
MAX_TRAIN_ROWS = 60_000
TRAIN_MINUTES = 5
INNER_DAYS = 14
MAX_ANCHOR_SECONDS = 120
INSTRUMENT = "binance:usd_m_perpetual:BTCUSDT"
TIMES = ("decision_time", "anchor_time", "label_end_time")
LABELS = ("target_forward_return", "target_realized_risk")
DEVELOPMENT_FIELDS = (*TIMES, *LABELS, "quality_tier")
MARKET_FIELDS = ("decision_time", "horizon_minutes", "symbol", "entry_price", "exit_price")


def feature_columns(names: Sequence[str]) -> tuple[str, ...]:
    return tuple(
        name
        for name in names
        if name.startswith(("f__", "m__"))
        or (name.startswith(("a__", "c__")) and name[3:] in CORE_METADATA)
    )


def _numpy(column: Any) -> Any:
    return column.to_numpy(zero_copy_only=False)


def _time(value: datetime) -> np.datetime64:
    return np.datetime64(value.replace(tzinfo=None), "us")


def train_indices(decision: Any, label_end: Any, fold: FoldSpec) -> NDArray[np.int64]:
    timestamps = _numpy(decision)
    labels = _numpy(label_end)
    end = _time(fold.train_end)
    gap = np.timedelta64(fold.effective_lookahead_minutes, "m")
    keep = (timestamps >= _time(fold.train_start)) & (timestamps <= end - gap) & (labels < end)
    keep &= timestamps.astype("datetime64[m]").astype(np.int64) % TRAIN_MINUTES == 0
    for start, stop in fold.prior_embargo_windows:
        keep &= (timestamps < _time(start)) | (timestamps >= _time(stop))
    indices = np.flatnonzero(keep)
    if indices.size > MAX_TRAIN_ROWS:
        indices = indices[np.linspace(0, indices.size - 1, MAX_TRAIN_ROWS, dtype=np.int64)]
    return indices


def inner_indices(
    decision: Any,
    label_end: Any,
    outer: NDArray[np.int64],
    train_end: datetime,
    purge_minutes: int,
) -> tuple[NDArray[np.int64], NDArray[np.int64]]:
    timestamps, labels = _numpy(decision)[outer], _numpy(label_end)[outer]
    end = _time(train_end)
    boundary = end - np.timedelta64(INNER_DAYS, "D")
    if np.any(timestamps >= end):
        raise ValueError("inner split received rows at or beyond the outer training cutoff")
    gap = np.timedelta64(purge_minutes, "m")
    fit = (timestamps <= boundary - gap) & (labels < boundary)
    tail = (timestamps >= boundary) & (labels < end)
    return outer[fit], outer[tail]


@dataclass(frozen=True)
class DatasetArrays:
    rows: Any
    features: NDArray[np.float64]
    health: NDArray[np.bool_]


@dataclass(frozen=True)
class Sample:
    features: NDArray[np.float64]
    returns: NDArray[np.float64]
    realized_risk: NDArray[np.float64]


@dataclass(frozen=True)
class Training:
    outer: Sample
    fit: Sample
    tail: Sample


@dataclass(frozen=True)
class Validation:
    features: NDArray[np.float64]
    labels: Sample
    rows: Any
    health: NDArray[np.bool_]


@dataclass(frozen=True)
class FoldArrays:
    train: Training
    validation: Validation
    lineage: dict[str, Any]


def dataset_arrays(rows: Any, columns: tuple[str, ...]) -> DatasetArrays:
    if columns != feature_columns(columns) or not columns or len(set(columns)) != len(columns):
        raise ValueError("feature schema violates the V2 whitelist")
    decision, anchor = (_numpy(rows[field]) for field in TIMES[:2])
    if np.any(decision[1:] <= decision[:-1]):
        raise ValueError("expected one sorted observed row per horizon and decision minute")
    age = (decision - anchor) / np.timedelta64(1, "s")
    quality = np.asarray(rows["quality_tier"].to_pylist())
    health = (age >= 0) & (age <= MAX_ANCHOR_SECONDS) & (quality != "unavailable")
    return DatasetArrays(rows, input_matrix(rows, columns), health)


def fold_arrays(data: DatasetArrays, fold: FoldSpec) -> FoldArrays:
    rows = data.rows
    decision, label_end = (rows[field] for field in ("decision_time", "label_end_time"))
    outer = train_indices(decision, label_end, fold)
    fit, tail = inner_indices(
        decision, label_end, outer, fold.train_end, fold.effective_lookahead_minutes
    )
    timestamps = _numpy(decision)
    left, right = map(_time, (fold.validation_start, fold.validation_end))
    valid_left, valid_right = np.searchsorted(timestamps, (left, right))
    valid = slice(valid_left, valid_right)
    targets, risks = (_numpy(rows[field]) for field in LABELS)
    if not min(len(outer), len(fit), len(tail), valid_right - valid_left):
        raise ValueError("insufficient chronological fold support")

    def sample(indices: NDArray[np.int64] | slice) -> Sample:
        return Sample(data.features[indices], targets[indices], risks[indices])

    lineage = {
        "fold_id": fold.fold_id,
        "train_start": fold.train_start,
        "outer_cutoff": fold.train_end,
        "inner_cutoff": fold.train_end - timedelta(days=INNER_DAYS),
        "validation_start": fold.validation_start,
        "validation_end": fold.validation_end,
        "prior_embargo_windows": fold.prior_embargo_windows,
        "purge_minutes": fold.effective_lookahead_minutes,
        "counts": {"outer_train": len(outer), "inner_train": len(fit), "inner_tail": len(tail)},
        "latest_label_end": {
            name: pc.max(label_end.take(indices)).as_py()
            for name, indices in (
                ("outer_train", outer),
                ("inner_train", fit),
                ("inner_tail", tail),
            )
        },
    }
    return FoldArrays(
        Training(sample(outer), sample(fit), sample(tail)),
        Validation(
            data.features[valid],
            sample(valid),
            rows.select(TIMES).slice(valid_left, valid_right - valid_left),
            data.health[valid],
        ),
        lineage,
    )


def scan_development(
    handoff: Handoff, columns: tuple[str, ...], cache: Path, financial_end: datetime
) -> None:
    """Project and partition one bounded DevelopmentReader pass into checked local files."""
    folds = handoff.folds.folds
    start = folds[0].train_start
    end = folds[-1].validation_end
    fields = (
        *columns,
        *DEVELOPMENT_FIELDS,
        *MARKET_FIELDS[1:],
        "exchange",
        "market_type",
        "variant_kind",
    )
    with (
        pq.ParquetWriter(
            cache / "execution.tmp",
            pa.schema(
                [
                    ("decision_time", pa.timestamp("us", tz="UTC")),
                    ("horizon_minutes", pa.int32()),
                    ("symbol", pa.string()),
                    ("entry_price", pa.string()),
                    ("exit_price", pa.string()),
                ]
            ),
        ) as execution,
    ):
        writers: dict[int, Any] = {}
        try:
            while start < end:
                stop = min(start + timedelta(days=14), end)
                rows = handoff.reader.scan(start, stop, fields)
                rows = rows.filter(
                    pc.and_kleene(
                        pc.and_kleene(
                            pc.equal(rows["symbol"], "BTCUSDT"),
                            pc.equal(rows["exchange"], "binance"),
                        ),
                        pc.and_kleene(
                            pc.equal(rows["market_type"], "usd_m_perpetual"),
                            pc.not_equal(rows["variant_kind"], "simulated_gap"),
                        ),
                    )
                )
                rows = rows.sort_by("decision_time")
                window = rows.select(MARKET_FIELDS).filter(
                    pc.and_(
                        pc.greater_equal(
                            rows["decision_time"], folds[0].validation_start - timedelta(minutes=61)
                        ),
                        pc.less(rows["decision_time"], financial_end),
                    )
                )
                execution.write_table(window)
                for horizon in HORIZONS:
                    subset = rows.filter(pc.equal(rows["horizon_minutes"], horizon))
                    subset = subset.select((*DEVELOPMENT_FIELDS, *columns))
                    if horizon not in writers:
                        writers[horizon] = pq.ParquetWriter(
                            cache / f"development-h{horizon}.tmp", subset.schema
                        )
                    writers[horizon].write_table(subset)
                print(f"Checked development rows through {stop.isoformat()}", flush=True)
                start = stop
        finally:
            for writer in writers.values():
                writer.close()
    for name in ("execution", *(f"development-h{horizon}" for horizon in HORIZONS)):
        (cache / f"{name}.tmp").replace(cache / f"{name}.parquet")
