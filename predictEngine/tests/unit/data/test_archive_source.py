from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from predict_engine.data.contracts import CoverageState, MarketType
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.archive import ArchiveFileSource, ArchiveSpec


def write_zip(path: Path, member: str, rows: str) -> None:
    with ZipFile(path, "w", ZIP_DEFLATED) as archive:
        archive.writestr(member, rows)


def spec(path: Path, market_type: MarketType, start: datetime) -> ArchiveSpec:
    return ArchiveSpec(
        path=path,
        exchange="binance",
        market_type=market_type,
        symbol="BTCUSDT",
        period_start=start,
        period_end=start + timedelta(days=1),
        batch_size=1,
    )


@pytest.mark.parametrize(
    ("market_type", "start", "encoded", "expected"),
    [
        (
            MarketType.SPOT,
            datetime(2025, 1, 2, tzinfo=UTC),
            1735776000000000,
            datetime(2025, 1, 2, tzinfo=UTC),
        ),
        (
            MarketType.USD_M_PERPETUAL,
            datetime(2025, 1, 1, tzinfo=UTC),
            1735689600000,
            datetime(2025, 1, 1, tzinfo=UTC),
        ),
    ],
)
def test_archive_timestamp_unit_and_batching(
    tmp_path: Path,
    market_type: MarketType,
    start: datetime,
    encoded: int,
    expected: datetime,
) -> None:
    path = tmp_path / f"BTCUSDT-aggTrades-{start.date().isoformat()}.zip"
    member = path.name.removesuffix(".zip") + ".csv"
    write_zip(path, member, f"1,100.0,2.0,1,2,{encoded},true,true\n")

    batches = list(ArchiveFileSource().iter_batches(spec(path, market_type, start)))

    assert len(batches) == 1
    assert batches[0].records[0].event_time == expected
    assert batches[0].records[0].quote_quantity == Decimal("200.00")
    assert batches[0].coverage is CoverageState.PROVISIONAL


def test_archive_emits_configured_bounded_batches(tmp_path: Path) -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    member = path.name.removesuffix(".zip") + ".csv"
    write_zip(
        path,
        member,
        "1,100,1,1,1,1735776000000000,true\n"
        "2,101,1,2,2,1735776001000000,false\n",
    )

    batches = list(ArchiveFileSource().iter_batches(spec(path, MarketType.SPOT, start)))

    assert [len(batch.records) for batch in batches] == [1, 1]


@pytest.mark.parametrize(
    ("member", "rows", "code"),
    [
        ("../bad.csv", "", "archive_members_invalid"),
        (
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "2,100,1,2,2,1735776000000000,true\n1,100,1,1,1,1735776000000000,true\n",
            "records_not_strictly_ordered",
        ),
        (
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "1,100,1,1,1,1735862400000000,true\n",
            "archive_row_out_of_period",
        ),
    ],
)
def test_archive_rejects_unsafe_unordered_or_out_of_period_data(
    tmp_path: Path, member: str, rows: str, code: str
) -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    write_zip(path, member, rows)

    with pytest.raises(SourceContractError) as caught:
        list(ArchiveFileSource().iter_batches(spec(path, MarketType.SPOT, start)))

    assert caught.value.code == code
