from datetime import UTC, datetime, timedelta
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from historian.domain.market import MarketType
from historian.exchanges.binance.archive.catalog import ArchiveObject, ArchivePeriodKind
from historian.exchanges.binance.archive.download import VerifiedArchive
from historian.exchanges.binance.archive.parser import iter_archive_agg_trades
from historian.exchanges.errors import SourceContractError


def _archive(path: Path) -> ArchiveObject:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    return ArchiveObject(
        1,
        MarketType.SPOT,
        "BTCUSDT",
        ArchivePeriodKind.DAILY,
        start,
        start + timedelta(days=1),
        "https://x/BTCUSDT-aggTrades-2025-01-02.zip",
        "",
        None,
    )


def test_parser_uses_microseconds_for_new_spot_archives(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    with ZipFile(zip_path, "w", ZIP_DEFLATED) as archive:
        archive.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv", "1,100,2,1,2,1735776000000000,True,True\n"
        )
    rows = list(
        iter_archive_agg_trades(
            VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size),
            _archive(path=zip_path),
            received_time=datetime.now(UTC),
        )
    )
    assert rows[0].event_time == datetime(2025, 1, 2, tzinfo=UTC)


def test_parser_rejects_unsafe_members(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    with ZipFile(zip_path, "w") as archive:
        archive.writestr("../bad.csv", "")
    with pytest.raises(SourceContractError):
        list(
            iter_archive_agg_trades(
                VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size),
                _archive(path=zip_path),
                received_time=datetime.now(UTC),
            )
        )


@pytest.mark.parametrize(
    ("row", "expected_code"),
    [
        ("1,not-a-price,2,1,2,1735776000000000,True\n", "source_contract_error"),
        ("1,100,2,1,2,1735862400000000,True\n", "archive_row_out_of_period"),
    ],
)
def test_parser_preserves_stable_source_contract_error_codes(
    tmp_path: Path, row: str, expected_code: str
) -> None:
    zip_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    with ZipFile(zip_path, "w") as container:
        container.writestr("BTCUSDT-aggTrades-2025-01-02.csv", row)

    with pytest.raises(SourceContractError) as caught:
        list(
            iter_archive_agg_trades(
                VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size),
                _archive(path=zip_path),
                received_time=datetime.now(UTC),
            )
        )

    assert caught.value.code == expected_code
