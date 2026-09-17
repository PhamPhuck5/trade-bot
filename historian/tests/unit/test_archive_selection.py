from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from historian.domain.market import MarketType
from historian.exchanges.binance.archive import (
    AdaptiveArchiveSelector,
    ArchiveObject,
    ArchivePeriodKind,
    ArchiveSelectionRequest,
)


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


class FakeCatalog:
    def __init__(
        self,
        *,
        dataset: str,
        monthly_size: int | None = 100,
        monthly_exists: bool = True,
        missing_days: frozenset[datetime] = frozenset(),
    ) -> None:
        self.dataset = dataset
        self.monthly_size = monthly_size
        self.monthly_exists = monthly_exists
        self.missing_days = missing_days
        self.daily_calls: list[datetime] = []
        self.monthly_calls: list[datetime] = []

    async def daily(
        self,
        day: datetime,
    ) -> ArchiveObject | None:
        self.daily_calls.append(day)
        if day in self.missing_days:
            return None
        return ArchiveObject(
            instrument_id=7,
            market_type=MarketType.SPOT,
            exchange_symbol="BTCUSDT",
            period_kind=ArchivePeriodKind.DAILY,
            period_start=day,
            period_end=day + timedelta(days=1),
            source_url=f"https://unit.test/{self.dataset}-{day:%Y-%m-%d}.zip",
            checksum_url=f"https://unit.test/{self.dataset}-{day:%Y-%m-%d}.zip.CHECKSUM",
            content_length=10,
        )

    async def monthly(
        self,
        month: datetime,
    ) -> ArchiveObject | None:
        self.monthly_calls.append(month)
        if not self.monthly_exists:
            return None
        end = month.replace(
            year=month.year + (month.month == 12),
            month=1 if month.month == 12 else month.month + 1,
        )
        return ArchiveObject(
            instrument_id=7,
            market_type=MarketType.SPOT,
            exchange_symbol="BTCUSDT",
            period_kind=ArchivePeriodKind.MONTHLY,
            period_start=month,
            period_end=end,
            source_url=f"https://unit.test/{self.dataset}-{month:%Y-%m}.zip",
            checksum_url=f"https://unit.test/{self.dataset}-{month:%Y-%m}.zip.CHECKSUM",
            content_length=self.monthly_size,
        )


def request(*, start: str, end: str, now: str, rolling: bool) -> ArchiveSelectionRequest:
    return ArchiveSelectionRequest(
        start=utc(start),
        end=utc(end),
        now=utc(now),
        rolling=rolling,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("dataset", ["aggTrades", "klines"])
async def test_rolling_selection_emits_available_closed_daily_archives_only(
    dataset: str,
) -> None:
    missing = utc("2026-08-02T00:00:00Z")
    catalog = FakeCatalog(dataset=dataset, missing_days=frozenset({missing}))

    selected = await AdaptiveArchiveSelector().select(
        catalog,
        request(
            start="2026-08-01T00:00:00Z",
            end="2026-08-05T00:00:00Z",
            now="2026-08-04T12:00:00Z",
            rolling=True,
        ),
    )

    assert [archive.period_start for archive in selected] == [
        utc("2026-08-01T00:00:00Z"),
        utc("2026-08-03T00:00:00Z"),
    ]
    assert {archive.period_kind for archive in selected} == {ArchivePeriodKind.DAILY}
    assert catalog.monthly_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("dataset", ["aggTrades", "klines"])
@pytest.mark.parametrize("monthly_size", [1, 536_870_912])
async def test_cold_selection_uses_one_known_bounded_monthly_archive(
    dataset: str,
    monthly_size: int,
) -> None:
    catalog = FakeCatalog(dataset=dataset, monthly_size=monthly_size)

    selected = await AdaptiveArchiveSelector().select(
        catalog,
        request(
            start="2025-01-01T00:00:00Z",
            end="2025-02-01T00:00:00Z",
            now="2026-01-01T00:00:00Z",
            rolling=False,
        ),
    )

    assert len(selected) == 1
    assert selected[0].period_kind is ArchivePeriodKind.MONTHLY
    assert catalog.daily_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("dataset", ["aggTrades", "klines"])
@pytest.mark.parametrize(
    ("monthly_size", "monthly_exists"),
    [(None, True), (536_870_913, True), (100, False)],
)
async def test_cold_selection_falls_back_to_ordered_non_overlapping_daily_archives(
    dataset: str,
    monthly_size: int | None,
    monthly_exists: bool,
) -> None:
    catalog = FakeCatalog(
        dataset=dataset,
        monthly_size=monthly_size,
        monthly_exists=monthly_exists,
    )

    selected = await AdaptiveArchiveSelector().select(
        catalog,
        request(
            start="2025-01-01T00:00:00Z",
            end="2025-02-01T00:00:00Z",
            now="2026-01-01T00:00:00Z",
            rolling=False,
        ),
    )

    assert len(selected) == 31
    assert all(archive.period_kind is ArchivePeriodKind.DAILY for archive in selected)
    assert all(
        left.period_end <= right.period_start
        for left, right in zip(selected, selected[1:], strict=False)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("dataset", ["aggTrades", "klines"])
async def test_cold_selection_uses_daily_for_partial_and_current_months(dataset: str) -> None:
    catalog = FakeCatalog(dataset=dataset)

    selected = await AdaptiveArchiveSelector().select(
        catalog,
        request(
            start="2026-08-28T00:00:00Z",
            end="2026-09-10T00:00:00Z",
            now="2026-09-03T08:00:00Z",
            rolling=False,
        ),
    )

    assert [archive.period_start for archive in selected] == [
        utc("2026-08-28T00:00:00Z"),
        utc("2026-08-29T00:00:00Z"),
        utc("2026-08-30T00:00:00Z"),
        utc("2026-08-31T00:00:00Z"),
        utc("2026-09-01T00:00:00Z"),
        utc("2026-09-02T00:00:00Z"),
    ]
    assert catalog.monthly_calls == []
