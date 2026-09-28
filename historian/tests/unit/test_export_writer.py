from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pyarrow.parquet as pq
import pytest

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
