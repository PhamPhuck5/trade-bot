import stat
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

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


def test_parser_rejects_standard_unix_symlink_member(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    member = ZipInfo("BTCUSDT-aggTrades-2025-01-02.csv")
    member.create_system = 3
    member.external_attr = (stat.S_IFLNK | 0o777) << 16
    with ZipFile(zip_path, "w") as archive:
        archive.writestr(member, "1,100,2,1,2,1735776000000000,True,True\n")

    with pytest.raises(SourceContractError) as caught:
        list(
            iter_archive_agg_trades(
                VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size),
                _archive(path=zip_path),
                received_time=datetime.now(UTC),
            )
        )

    assert caught.value.code == "archive_members_invalid"


def test_parser_rejects_extra_non_directory_member(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    with ZipFile(zip_path, "w") as archive:
        archive.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "1,100,2,1,2,1735776000000000,True,True\n",
        )
        archive.writestr("README.txt", "unexpected")

    with pytest.raises(SourceContractError) as caught:
        list(
            iter_archive_agg_trades(
                VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size),
                _archive(path=zip_path),
                received_time=datetime.now(UTC),
            )
        )

    assert caught.value.code == "archive_members_invalid"


def test_parser_rejects_encrypted_member_before_opening_it(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    with ZipFile(zip_path, "w") as archive:
        archive.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "1,100,2,1,2,1735776000000000,True,True\n",
        )
    _mark_member_encrypted(zip_path)

    with pytest.raises(SourceContractError) as caught:
        list(
            iter_archive_agg_trades(
                VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size),
                _archive(path=zip_path),
                received_time=datetime.now(UTC),
            )
        )

    assert caught.value.code == "archive_encrypted"


def _mark_member_encrypted(path: Path) -> None:
    contents = bytearray(path.read_bytes())
    for signature, flag_offset in ((b"PK\x03\x04", 6), (b"PK\x01\x02", 8)):
        header = contents.find(signature)
        assert header >= 0
        offset = header + flag_offset
        flags = int.from_bytes(contents[offset : offset + 2], "little") | 0x1
        contents[offset : offset + 2] = flags.to_bytes(2, "little")
    path.write_bytes(contents)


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


def test_parser_skips_identical_adjacent_exchange_rows(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    duplicate = "1,100,2,1,2,1735776000000000,True\n"
    with ZipFile(zip_path, "w") as container:
        container.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv",
            duplicate + duplicate + "2,101,3,3,3,1735776000001000,False\n",
        )

    rows = list(
        iter_archive_agg_trades(
            VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size),
            _archive(path=zip_path),
            received_time=datetime.now(UTC),
        )
    )

    assert [row.native_aggregate_id for row in rows] == [1, 2]


def test_parser_rejects_conflicting_duplicate_identity(tmp_path: Path) -> None:
    zip_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    with ZipFile(zip_path, "w") as container:
        container.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "1,100,2,1,2,1735776000000000,True\n"
            "1,100,3,1,2,1735776000000000,True\n",
        )

    with pytest.raises(SourceContractError) as caught:
        list(
            iter_archive_agg_trades(
                VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size),
                _archive(path=zip_path),
                received_time=datetime.now(UTC),
            )
        )

    assert caught.value.code == "archive_rows_not_strictly_ordered"
