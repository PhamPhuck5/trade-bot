"""Bound Binance one-minute kline archive catalog."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Final

import httpx

from historian.domain.market import MarketType
from historian.exchanges.binance.archive.catalog import (
    DEFAULT_BASE_URL,
    ArchiveObject,
    ArchivePeriodKind,
    Clock,
    _BinancePeriodArchiveCatalog,
)

KLINE_ARCHIVE_PATHS: Final = MappingProxyType(
    {
        (MarketType.SPOT, ArchivePeriodKind.DAILY): (
            "data/spot/daily/klines/{symbol}/1m/{symbol}-1m-{date}.zip"
        ),
        (MarketType.SPOT, ArchivePeriodKind.MONTHLY): (
            "data/spot/monthly/klines/{symbol}/1m/{symbol}-1m-{month}.zip"
        ),
        (MarketType.USD_M_PERPETUAL, ArchivePeriodKind.DAILY): (
            "data/futures/um/daily/klines/{symbol}/1m/{symbol}-1m-{date}.zip"
        ),
        (MarketType.USD_M_PERPETUAL, ArchivePeriodKind.MONTHLY): (
            "data/futures/um/monthly/klines/{symbol}/1m/{symbol}-1m-{month}.zip"
        ),
    }
)


class _KlinePeriodCatalog(_BinancePeriodArchiveCatalog):
    _archive_paths = KLINE_ARCHIVE_PATHS


class BinanceKlineArchiveCatalog:
    """Catalog bound to one instrument's Binance one-minute kline archives."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        clock: Clock,
        base_url: str = DEFAULT_BASE_URL,
        daily_publication_grace: timedelta = timedelta(hours=72),
        monthly_publication_grace: timedelta = timedelta(days=10),
    ) -> None:
        self._instrument_id = instrument_id
        self._market_type = market_type
        self._exchange_symbol = exchange_symbol
        self._catalog = _KlinePeriodCatalog(
            client,
            clock=clock,
            base_url=base_url,
            daily_publication_grace=daily_publication_grace,
            monthly_publication_grace=monthly_publication_grace,
        )

    async def daily(self, day: datetime) -> ArchiveObject | None:
        archive = await self._catalog.daily(
            instrument_id=self._instrument_id,
            market_type=self._market_type,
            exchange_symbol=self._exchange_symbol,
            day=day,
        )
        return None if archive is None else replace(archive, data_type="klines", resolution="1m")

    async def monthly(self, month: datetime) -> ArchiveObject | None:
        archive = await self._catalog.monthly(
            instrument_id=self._instrument_id,
            market_type=self._market_type,
            exchange_symbol=self._exchange_symbol,
            month=month,
        )
        return None if archive is None else replace(archive, data_type="klines", resolution="1m")
