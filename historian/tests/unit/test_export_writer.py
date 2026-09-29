import asyncio
import contextlib
import threading
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pyarrow.parquet as pq
import pytest

import historian.exports.writer as export_writer
from historian.domain.exports import CandleExportSelection, ExportDataType, ResolvedExportSelection
from historian.domain.market import MarketType
from historian.domain.query import CandleRecord, InstrumentRecord, MarketKey
from historian.exports.schemas import ExportSchemaRegistry
from historian.exports.writer import PartitionedParquetWriter, WriterLimits, selection_relative_dir


def resolved() -> ResolvedExportSelection:
    key = MarketKey("binance", MarketType.SPOT, "BTCUSDT")
    metadata = InstrumentRecord(
        "binance",
        MarketType.SPOT,
        "BTCUSDT",
        "BTCUSDT",
        "BTC",
        "USDT",
        None,
        None,
        None,
        "TRADING",
        2,
        3,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )
    return ResolvedExportSelection(
        CandleExportSelection(ExportDataType.CANDLES, key, 60), 1, metadata
    )


def candle(at: datetime) -> CandleRecord:
    return CandleRecord(
        60,
        at,
        at + timedelta(minutes=1),
        Decimal("1"),
        Decimal("1"),
        Decimal("1"),
        Decimal("1"),
        Decimal("1"),
        None,
        None,
        None,
        None,
        True,
        "rest",
        at,
    )


async def rows(*values: CandleRecord) -> AsyncIterator[CandleRecord]:
    for value in values:
        yield value


async def broken_rows(value: CandleRecord) -> AsyncIterator[CandleRecord]:
    yield value
    raise RuntimeError("injected stream failure")


def test_selection_path_contains_complete_identity() -> None:
    path = selection_relative_dir(resolved().selection)
    assert path.as_posix() == (
        "candles/exchange=binance/market_type=spot/symbol=BTCUSDT/interval=60"
    )


@pytest.mark.asyncio
async def test_writer_rotates_parts_and_verifies_parquet(tmp_path: Path) -> None:
    limits = WriterLimits(
        arrow_batch_rows=1, row_group_rows=1, part_max_rows=2, min_free_bytes=0, min_free_ratio=0
    )
    writer = PartitionedParquetWriter(tmp_path, ExportSchemaRegistry(), limits)
    start = datetime(2024, 1, 1, tzinfo=UTC)
    export_id = uuid4()
    artifacts = await writer.write_selection(
        export_id,
        resolved(),
        rows(
            candle(start),
            candle(start + timedelta(minutes=1)),
            candle(start + timedelta(minutes=2)),
        ),
    )
    assert [item.row_count for item in artifacts] == [2, 1]
    assert writer.peak_buffered_rows == 1
    assert writer.peak_part_rows == 2
    assert [Path(item.relative_path).name for item in artifacts] == [
        "part-00000.parquet",
        "part-00001.parquet",
    ]
    for artifact in artifacts:
        path = tmp_path / f"{export_id}.tmp" / artifact.relative_path
        assert pq.ParquetFile(path).metadata.num_rows == artifact.row_count
        await writer.verify_artifact(artifact)


@pytest.mark.asyncio
async def test_empty_input_creates_no_file(tmp_path: Path) -> None:
    writer = PartitionedParquetWriter(
        tmp_path,
        ExportSchemaRegistry(),
        WriterLimits(min_free_bytes=0, min_free_ratio=0),
    )
    assert await writer.write_selection(uuid4(), resolved(), rows()) == ()


@pytest.mark.asyncio
async def test_stream_failure_closes_partial_parquet_file(tmp_path: Path) -> None:
    writer = PartitionedParquetWriter(
        tmp_path,
        ExportSchemaRegistry(),
        WriterLimits(1, 1, 10, 0, 0),
    )
    export_id = uuid4()

    with pytest.raises(RuntimeError, match="injected stream failure"):
        await writer.write_selection(
            export_id,
            resolved(),
            broken_rows(candle(datetime(2024, 1, 1, tzinfo=UTC))),
        )

    partial = next((tmp_path / f"{export_id}.tmp").rglob("*.parquet"))
    partial.unlink()
    assert not partial.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("batch_rows", [1, 2])
async def test_cancellation_waits_for_active_native_write_before_close(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    batch_rows: int,
) -> None:
    started = threading.Event()
    release = threading.Event()

    class BlockingWriter:
        def __init__(self, *_args: object, **_kwargs: object) -> None:
            self.active = False
            self.closed = False
            self.close_while_active = False
            instances.append(self)

        def write_table(self, *_args: object, **_kwargs: object) -> None:
            self.active = True
            started.set()
            release.wait(timeout=5)
            self.active = False

        def close(self) -> None:
            self.close_while_active = self.active
            self.closed = True

    instances: list[BlockingWriter] = []
    monkeypatch.setattr(export_writer.pq, "ParquetWriter", BlockingWriter)
    writer = PartitionedParquetWriter(
        tmp_path,
        ExportSchemaRegistry(),
        WriterLimits(batch_rows, batch_rows, 10, 0, 0),
    )
    task = asyncio.create_task(
        writer.write_selection(
            uuid4(),
            resolved(),
            rows(candle(datetime(2024, 1, 1, tzinfo=UTC))),
        )
    )
    assert await asyncio.to_thread(started.wait, 2)

    try:
        task.cancel()
        await asyncio.sleep(0.05)
        assert not instances[0].closed
    finally:
        release.set()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    assert instances[0].closed
    assert not instances[0].close_while_active
