from __future__ import annotations

import errno
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from predict_engine.data import CoverageState, DataKind, MarketDataBatch
from predict_engine.data.contracts import DataGap
from predict_engine.datasets import streaming_artifacts as streaming
from predict_engine.datasets.artifacts import DatasetArtifactError, DatasetLineage
from predict_engine.datasets.materialization import ShardMaterializer
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.datasets.streaming_artifacts import DatasetDiskSpaceError, DatasetSizeBudget
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from tests.unit.datasets.test_shard_materialization import BTC, _inputs, _shard
from tests.unit.datasets.test_streaming_artifacts import _result
from tests.unit.datasets.test_streaming_artifacts import _shard as written_shard
from tests.unit.features.test_minute_bars import statistics

START = datetime(2026, 1, 1, tzinfo=UTC)


def _statistics() -> MarketDataBatch:
    return MarketDataBatch(
        input_source=_inputs(START)[0].input_source,
        instrument=BTC,
        data_type=DataKind.MARKET_STATISTICS,
        coverage=CoverageState.COMPLETE,
        records=tuple(statistics(START + timedelta(minutes=i), "999") for i in range(122)),
    )


def test_future_gap_does_not_change_past_feature() -> None:
    source = _inputs(START)[0]
    gap = DataGap(
        start=START + timedelta(minutes=100),
        end=START + timedelta(minutes=105),
        reason="native_gap",
    )
    partial = source.model_copy(update={"coverage": CoverageState.PARTIAL, "gaps": (gap,)})
    materializer = ShardMaterializer()
    config = DatasetPreparationConfig.canonical()
    baseline = materializer.materialize((source,), _shard(START), config)
    changed = materializer.materialize((partial,), _shard(START), config)
    assert (
        baseline.result.examples[0].feature.model_dump_json()
        == changed.result.examples[0].feature.model_dump_json()
    )


def test_outcomes_ignore_statistics_prices() -> None:
    materializer = ShardMaterializer()
    config = DatasetPreparationConfig.canonical()
    baseline = materializer.materialize(_inputs(START), _shard(START), config)
    changed = materializer.materialize((*_inputs(START), _statistics()), _shard(START), config)
    assert [item.targets for item in baseline.result.examples] == [
        item.targets for item in changed.result.examples
    ]


def test_statistics_cannot_fill_missing_outcome_candle() -> None:
    source = _inputs(START)[0]
    missing = source.model_copy(
        update={
            "records": tuple(
                record
                for record in source.records
                if record.open_time != START + timedelta(minutes=62)
            )
        }
    )
    result = (
        ShardMaterializer()
        .materialize((missing, _statistics()), _shard(START), DatasetPreparationConfig.canonical())
        .result
    )
    assert result.examples == ()
    assert len(result.omissions) == 3


def test_offline_labels_use_late_received_closed_archive_candles() -> None:
    source = _inputs(START)[0]
    late = source.model_copy(
        update={
            "records": tuple(
                record.model_copy(update={"received_time": START + timedelta(days=20)})
                for record in source.records
            )
        }
    )
    # The point-in-time feature anchor remains supplied by on-time statistics;
    # only offline ground-truth candles arrived late. Do not backdate features.
    result = (
        ShardMaterializer()
        .materialize((late, _statistics()), _shard(START), DatasetPreparationConfig.canonical())
        .result
    )
    assert len(result.examples) == 3
    assert all(item.feature == result.examples[0].feature for item in result.examples)
    assert result.examples[0].targets.entry_price == 160


@pytest.mark.parametrize("missing_tail", [False, True])
def test_multi_target_result_order_is_shard_independent(missing_tail: bool) -> None:
    config = DatasetPreparationConfig.canonical()
    eth = BTC.model_copy(update={"symbol": "ETHUSDT"})
    config = config.model_copy(update={"target_instruments": (BTC, eth)})
    batches = _inputs(START, count=120 if missing_tail else 123)
    batches = (*batches, *(batch.model_copy(update={"instrument": eth}) for batch in batches))
    first = _shard(START)
    second = replace(
        first,
        decision_start=first.decision_end,
        decision_end=first.decision_end + timedelta(minutes=1),
        load_end=first.load_end + timedelta(minutes=1),
    )
    combined = replace(first, decision_end=second.decision_end, load_end=second.load_end)
    materializer = ShardMaterializer()
    whole = materializer.materialize(batches, combined, config).result
    parts = tuple(
        materializer.materialize(batches, shard, config).result for shard in (first, second)
    )
    assert [item.model_dump_json() for item in whole.examples] == [
        item.model_dump_json() for part in parts for item in part.examples
    ]
    assert [item.model_dump_json() for item in whole.omissions] == [
        item.model_dump_json() for part in parts for item in part.omissions
    ]


def _session(tmp_path: Path, *, budget: int = 10_000_000, free: int = 10_000_000):
    return streaming.StreamingDatasetWriter(disk_usage=lambda _: SimpleNamespace(free=free)).start(
        tmp_path,
        LabelConfig(horizons_minutes=(5,)),
        CostModelConfig(),
        DatasetLineage(source_snapshot_id="fixture", code_revision="review"),
        DatasetSizeBudget(max_dataset_bytes=budget),
    )


def test_preflight_checks_remaining_bytes_not_already_written_sample(tmp_path: Path) -> None:
    session = _session(tmp_path, free=1000)
    session.append(written_shard(START, _result(START, session.labels, session.costs)))
    try:
        session.preflight(session.bytes_written + 1000)
    finally:
        session.abort()


@pytest.mark.parametrize("failure", ["write", "close", "metadata"])
def test_enospc_is_structured_and_cleans_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    real_writer = streaming.pq.ParquetWriter
    real_write_bytes = Path.write_bytes

    class FailingWriter:
        def __init__(self, *args, **kwargs):
            self.delegate = real_writer(*args, **kwargs)

        def write_table(self, table):
            if failure == "write":
                raise OSError(errno.ENOSPC, "disk full")
            self.delegate.write_table(table)

        def close(self):
            self.delegate.close()
            if failure in {"write", "close"}:
                raise OSError(errno.ENOSPC, "footer disk full")

    def write_bytes(path, data):
        if failure == "metadata" and path.name == "coverage.json":
            raise OSError(errno.ENOSPC, "metadata disk full")
        return real_write_bytes(path, data)

    monkeypatch.setattr(streaming.pq, "ParquetWriter", FailingWriter)
    monkeypatch.setattr(Path, "write_bytes", write_bytes)
    source = tmp_path / "source.json"
    source.write_bytes(b"{}")
    session = _session(tmp_path / "datasets", free=0)
    with pytest.raises(DatasetDiskSpaceError) as captured:
        session.append(written_shard(START, _result(START, session.labels, session.costs)))
        session.finalize(coverage={}, source_manifest_path=source)
    assert captured.value.required_bytes > 0
    assert captured.value.available_bytes == 0
    assert captured.value.shortfall_bytes > 0
    assert not list(session.output_root.iterdir())


def test_budget_checked_between_bounded_row_groups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_writer = streaming.pq.ParquetWriter
    written = []

    class CountingWriter:
        def __init__(self, *args, **kwargs):
            self.delegate = real_writer(*args, **kwargs)

        def write_table(self, table):
            written.append(table.num_rows)
            self.delegate.write_table(table)

        def close(self):
            self.delegate.close()

    monkeypatch.setattr(streaming, "_ROW_GROUP_ROWS", 1, raising=False)
    monkeypatch.setattr(streaming.pq, "ParquetWriter", CountingWriter)
    session = _session(tmp_path, budget=1)
    result = _result(START, session.labels, session.costs)
    doubled = result.model_copy(update={"examples": (*result.examples, *result.examples)})
    with pytest.raises(DatasetArtifactError, match="dataset_size_budget_exceeded"):
        session.append(written_shard(START, doubled))
    assert written == [1]


def test_publication_uses_verified_manifest_bytes(tmp_path: Path) -> None:
    session = _session(tmp_path / "datasets")
    session.append(written_shard(START, _result(START, session.labels, session.costs)))
    source = tmp_path / "source.json"
    source.write_bytes(b"changed")
    artifact = session.finalize(
        coverage={}, source_manifest_path=source, source_manifest_bytes=b"verified"
    )
    assert artifact.source_manifest_path.read_bytes() == b"verified"
