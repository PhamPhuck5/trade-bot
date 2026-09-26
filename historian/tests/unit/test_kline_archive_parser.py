from __future__ import annotations

import stat
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

import httpx
import pytest

from historian.domain.market import MarketType
from historian.exchanges.binance.archive import (
    ArchiveObject,
    ArchivePeriodKind,
    BinanceKlineArchiveCatalog,
)
from historian.exchanges.binance.archive.download import VerifiedArchive
from historian.exchanges.binance.archive.kline_parser import iter_archive_candles
from historian.exchanges.errors import SourceContractError


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("market_type", "period_kind", "start", "expected_path"),
    [
        (
            MarketType.SPOT,
            ArchivePeriodKind.DAILY,
            "2026-01-02T00:00:00Z",
            "/data/spot/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2026-01-02.zip",
        ),
        (
            MarketType.SPOT,
            ArchivePeriodKind.MONTHLY,
            "2026-01-01T00:00:00Z",
            "/data/spot/monthly/klines/BTCUSDT/1m/BTCUSDT-1m-2026-01.zip",
        ),
        (
            MarketType.USD_M_PERPETUAL,
            ArchivePeriodKind.DAILY,
            "2026-01-02T00:00:00Z",
            "/data/futures/um/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2026-01-02.zip",
        ),
        (
            MarketType.USD_M_PERPETUAL,
            ArchivePeriodKind.MONTHLY,
            "2026-01-01T00:00:00Z",
            "/data/futures/um/monthly/klines/BTCUSDT/1m/BTCUSDT-1m-2026-01.zip",
        ),
    ],
)
async def test_kline_catalog_uses_exact_one_minute_paths_and_checksum_urls(
    market_type: MarketType,
    period_kind: ArchivePeriodKind,
    start: str,
    expected_path: str,
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Length": "42"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        catalog = BinanceKlineArchiveCatalog(
            client,
            instrument_id=7,
            market_type=market_type,
            exchange_symbol="btcusdt",
            clock=lambda: utc("2026-03-01T00:00:00Z"),
        )
        method = catalog.daily if period_kind is ArchivePeriodKind.DAILY else catalog.monthly
        archive = await method(utc(start))

    assert archive is not None
    assert archive.source_url == f"https://data.binance.vision{expected_path}"
    assert archive.checksum_url == f"https://data.binance.vision{expected_path}.CHECKSUM"
    assert archive.content_length == 42


def _archive(
    *,
    market_type: MarketType,
    start: datetime,
    zip_path: Path,
) -> ArchiveObject:
    return ArchiveObject(
        instrument_id=7,
        market_type=market_type,
        exchange_symbol="BTCUSDT",
        period_kind=ArchivePeriodKind.DAILY,
        period_start=start,
        period_end=start + timedelta(days=1),
        source_url=f"https://unit.test/{zip_path.name}",
        checksum_url=f"https://unit.test/{zip_path.name}.CHECKSUM",
        content_length=zip_path.stat().st_size,
    )


def _verified_kline_zip(tmp_path: Path, *, name: str, csv_text: str) -> VerifiedArchive:
    zip_path = tmp_path / name
    with ZipFile(zip_path, "w", ZIP_DEFLATED) as container:
        container.writestr(name.removesuffix(".zip") + ".csv", csv_text)
    return VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size)


def _fixture(name: str) -> Path:
    return Path(__file__).parents[1] / "fixtures" / "binance" / "archive" / name


@pytest.mark.parametrize(
    ("market_type", "start", "fixture_name", "close_tick"),
    [
        (
            MarketType.SPOT,
            utc("2024-12-31T00:00:00Z"),
            "spot_kline_1m_ms.csv",
            timedelta(milliseconds=1),
        ),
        (
            MarketType.SPOT,
            utc("2025-01-02T00:00:00Z"),
            "spot_kline_1m_us.csv",
            timedelta(microseconds=1),
        ),
        (
            MarketType.USD_M_PERPETUAL,
            utc("2025-01-02T00:00:00Z"),
            "usdm_kline_1m.csv",
            timedelta(milliseconds=1),
        ),
    ],
)
def test_kline_parser_handles_market_timestamp_units_and_inclusive_close(
    tmp_path: Path,
    market_type: MarketType,
    start: datetime,
    fixture_name: str,
    close_tick: timedelta,
) -> None:
    name = f"BTCUSDT-1m-{start:%Y-%m-%d}.zip"
    verified = _verified_kline_zip(
        tmp_path,
        name=name,
        csv_text=_fixture(fixture_name).read_text(encoding="utf-8"),
    )
    received = utc("2026-01-01T00:00:00Z")

    rows = list(
        iter_archive_candles(
            verified,
            _archive(market_type=market_type, start=start, zip_path=verified.path),
            received_time=received,
        )
    )

    assert [row.open_time for row in rows] == [start, start + timedelta(minutes=1)]
    assert all(row.close_time == row.open_time + timedelta(minutes=1) - close_tick for row in rows)
    assert all(row.interval_seconds == 60 and row.is_closed for row in rows)
    assert all(row.source == "exchange_archive" and row.source_priority == 20 for row in rows)
    assert all(row.received_time == received for row in rows)
    assert (
        rows[0].open,
        rows[0].high,
        rows[0].low,
        rows[0].close,
        rows[0].base_volume,
        rows[0].quote_volume,
        rows[0].trade_count,
        rows[0].taker_buy_base_volume,
        rows[0].taker_buy_quote_volume,
    ) == (
        Decimal("100.0"),
        Decimal("102.0"),
        Decimal("99.0"),
        Decimal("101.0"),
        Decimal("12.5"),
        Decimal("1262.5"),
        7,
        Decimal("6.0"),
        Decimal("606.0"),
    )


def test_kline_parser_accepts_documented_header_row(tmp_path: Path) -> None:
    start = utc("2025-01-02T00:00:00Z")
    header = (
        "open_time,open,high,low,close,volume,close_time,quote_volume,trade_count,"
        "taker_buy_base_volume,taker_buy_quote_volume,ignore\n"
    )
    row = _fixture("usdm_kline_1m.csv").read_text(encoding="utf-8").splitlines()[0]
    verified = _verified_kline_zip(
        tmp_path,
        name="BTCUSDT-1m-2025-01-02.zip",
        csv_text=f"{header}{row}\n",
    )

    candles = list(
        iter_archive_candles(
            verified,
            _archive(
                market_type=MarketType.USD_M_PERPETUAL,
                start=start,
                zip_path=verified.path,
            ),
            received_time=utc("2026-01-01T00:00:00Z"),
        )
    )

    assert [candle.open_time for candle in candles] == [start]


@pytest.mark.parametrize(
    "row",
    [
        "1735776000001,100,102,99,101,1,1735776059999,101,1,1,101,0\n",
        "1735776000000,100,102,99,101,1,1735776058999,101,1,1,101,0\n",
        "1735776000000,100,100,99,101,1,1735776059999,101,1,1,101,0\n",
        "1735862400000,100,102,99,101,1,1735862459999,101,1,1,101,0\n",
        "1735776000000,100,102\n",
    ],
    ids=[
        "misaligned-open",
        "open-row-attempt",
        "invalid-ohlc",
        "outside-period",
        "malformed",
    ],
)
def test_kline_parser_rejects_misaligned_invalid_and_out_of_period_rows(
    tmp_path: Path,
    row: str,
) -> None:
    start = utc("2025-01-02T00:00:00Z")
    verified = _verified_kline_zip(
        tmp_path,
        name="BTCUSDT-1m-2025-01-02.zip",
        csv_text=row,
    )

    with pytest.raises(SourceContractError):
        list(
            iter_archive_candles(
                verified,
                _archive(
                    market_type=MarketType.USD_M_PERPETUAL,
                    start=start,
                    zip_path=verified.path,
                ),
                received_time=utc("2026-01-01T00:00:00Z"),
            )
        )


@pytest.mark.parametrize("unsafe_kind", ["traversal", "symlink", "extra-member"])
def test_kline_parser_reuses_zip_member_safety_checks(
    tmp_path: Path,
    unsafe_kind: str,
) -> None:
    zip_path = tmp_path / "BTCUSDT-1m-2025-01-02.zip"
    with ZipFile(zip_path, "w") as container:
        expected = "BTCUSDT-1m-2025-01-02.csv"
        row = "1735776000000000,100,102,99,101,1,1735776059999999,101,1,1,101,0\n"
        if unsafe_kind == "traversal":
            container.writestr(f"../{expected}", row)
        elif unsafe_kind == "symlink":
            member = ZipInfo(expected)
            member.create_system = 3
            member.external_attr = (stat.S_IFLNK | 0o777) << 16
            container.writestr(member, row)
        else:
            container.writestr(expected, row)
            container.writestr("README.txt", "unexpected")
    verified = VerifiedArchive(zip_path, "0" * 64, zip_path.stat().st_size)

    with pytest.raises(SourceContractError) as caught:
        list(
            iter_archive_candles(
                verified,
                _archive(
                    market_type=MarketType.SPOT,
                    start=utc("2025-01-02T00:00:00Z"),
                    zip_path=verified.path,
                ),
                received_time=utc("2026-01-01T00:00:00Z"),
            )
        )

    assert caught.value.code == "archive_members_invalid"
