"""Metadata-only catalog for Binance public aggregate-trade archives."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum, StrEnum
from types import MappingProxyType
from typing import Final

import httpx

from historian.domain.market import MarketType
from historian.exchanges.errors import SourceContractError, SourceUnavailable


class ArchivePeriodKind(StrEnum):
    DAILY = "daily"
    MONTHLY = "monthly"


@dataclass(frozen=True, slots=True)
class ArchiveObject:
    instrument_id: int
    market_type: MarketType
    exchange_symbol: str
    period_kind: ArchivePeriodKind
    period_start: datetime
    period_end: datetime
    source_url: str
    checksum_url: str
    content_length: int | None
    data_type: str = "aggTrades"
    resolution: str = ""


ARCHIVE_PATHS: Final[Mapping[tuple[MarketType, ArchivePeriodKind], str]] = MappingProxyType(
    {
        (MarketType.SPOT, ArchivePeriodKind.DAILY): (
            "data/spot/daily/aggTrades/{symbol}/{symbol}-aggTrades-{date}.zip"
        ),
        (MarketType.SPOT, ArchivePeriodKind.MONTHLY): (
            "data/spot/monthly/aggTrades/{symbol}/{symbol}-aggTrades-{month}.zip"
        ),
        (MarketType.USD_M_PERPETUAL, ArchivePeriodKind.DAILY): (
            "data/futures/um/daily/aggTrades/{symbol}/{symbol}-aggTrades-{date}.zip"
        ),
        (MarketType.USD_M_PERPETUAL, ArchivePeriodKind.MONTHLY): (
            "data/futures/um/monthly/aggTrades/{symbol}/{symbol}-aggTrades-{month}.zip"
        ),
    }
)

DEFAULT_BASE_URL: Final = "https://data.binance.vision"
_CONTENT_RANGE: Final = re.compile(r"^bytes\s+\d+-\d+/(\d+)$", re.IGNORECASE)
Clock = Callable[[], datetime]


def checksum_url(zip_url: str) -> str:
    return f"{zip_url}.CHECKSUM"


class _BinancePeriodArchiveCatalog:
    _archive_paths: Mapping[tuple[MarketType, ArchivePeriodKind], str]

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        clock: Clock,
        base_url: str = DEFAULT_BASE_URL,
        daily_publication_grace: timedelta = timedelta(hours=72),
        monthly_publication_grace: timedelta = timedelta(days=10),
    ) -> None:
        self._client = client
        self._clock = clock
        self._base_url = base_url.rstrip("/")
        self._daily_grace = daily_publication_grace
        self._monthly_grace = monthly_publication_grace

    async def daily(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        day: datetime,
    ) -> ArchiveObject | None:
        start = _require_period_start(day, ArchivePeriodKind.DAILY)
        return await self._object(
            instrument_id=instrument_id,
            market_type=market_type,
            exchange_symbol=exchange_symbol,
            period_kind=ArchivePeriodKind.DAILY,
            period_start=start,
            period_end=start + timedelta(days=1),
        )

    async def monthly(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        month: datetime,
    ) -> ArchiveObject | None:
        start = _require_period_start(month, ArchivePeriodKind.MONTHLY)
        return await self._object(
            instrument_id=instrument_id,
            market_type=market_type,
            exchange_symbol=exchange_symbol,
            period_kind=ArchivePeriodKind.MONTHLY,
            period_start=start,
            period_end=_next_month(start),
        )

    async def _object(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        period_kind: ArchivePeriodKind,
        period_start: datetime,
        period_end: datetime,
    ) -> ArchiveObject | None:
        symbol = exchange_symbol.upper()
        template = self._archive_paths.get((market_type, period_kind))
        if template is None:
            raise SourceContractError("unsupported_market")
        path = template.format(
            symbol=symbol,
            date=period_start.date().isoformat(),
            month=period_start.strftime("%Y-%m"),
        )
        source_url = f"{self._base_url}/{path}"
        content_length = await self._probe(source_url, period_kind, period_end)
        if isinstance(content_length, _Missing):
            if period_kind is ArchivePeriodKind.DAILY:
                raise SourceUnavailable("archive_missing")
            return None
        return ArchiveObject(
            instrument_id=instrument_id,
            market_type=market_type,
            exchange_symbol=symbol,
            period_kind=period_kind,
            period_start=period_start,
            period_end=period_end,
            source_url=source_url,
            checksum_url=checksum_url(source_url),
            content_length=content_length,
        )

    async def _probe(
        self,
        url: str,
        period_kind: ArchivePeriodKind,
        period_end: datetime,
    ) -> int | None | _Missing:
        head = await self._send("HEAD", url)
        try:
            if head.status_code == 404:
                return self._missing(period_kind, period_end)
            if head.status_code in {403, 405}:
                return await self._range_probe(url, period_kind, period_end)
            if head.is_error:
                raise SourceUnavailable("archive_http_error")
            length = _content_length(head.headers)
            if length is not None:
                return length
        finally:
            await head.aclose()
        return await self._range_probe(url, period_kind, period_end)

    async def _range_probe(
        self,
        url: str,
        period_kind: ArchivePeriodKind,
        period_end: datetime,
    ) -> int | None | _Missing:
        response = await self._send("GET", url, headers={"Range": "bytes=0-0"})
        try:
            if response.status_code == 404:
                return self._missing(period_kind, period_end)
            if response.is_error:
                raise SourceUnavailable("archive_http_error")
            raw_range = response.headers.get("Content-Range")
            if raw_range is not None:
                match = _CONTENT_RANGE.fullmatch(raw_range.strip())
                if match is None:
                    raise SourceContractError("archive_invalid_metadata")
                return _positive_length(match.group(1))
            if response.status_code == 200:
                return _content_length(response.headers)
            return None
        finally:
            await response.aclose()

    async def _send(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> httpx.Response:
        request = self._client.build_request(method, url, headers=headers)
        try:
            return await self._client.send(request, stream=True)
        except asyncio.CancelledError:
            raise
        except httpx.TransportError as exc:
            raise SourceUnavailable("archive_transport_error") from exc

    def _missing(self, period_kind: ArchivePeriodKind, period_end: datetime) -> _Missing:
        grace = self._daily_grace if period_kind is ArchivePeriodKind.DAILY else self._monthly_grace
        if _require_utc(self._clock()) < period_end + grace:
            raise SourceUnavailable("archive_not_yet_published")
        return _MISSING


class BinanceArchiveCatalog(_BinancePeriodArchiveCatalog):
    """Catalog for Binance aggregate-trade archives."""

    _archive_paths = ARCHIVE_PATHS


class _Missing(Enum):
    VALUE = "missing"


_MISSING = _Missing.VALUE


def _content_length(headers: httpx.Headers) -> int | None:
    raw = headers.get("Content-Length")
    return None if raw is None else _positive_length(raw)


def _positive_length(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError:
        raise SourceContractError("archive_invalid_metadata") from None
    if value <= 0:
        raise SourceContractError("archive_invalid_metadata")
    return value


def _require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise SourceContractError("archive_period_must_be_utc_aligned")
    return value.astimezone(UTC)


def _require_period_start(value: datetime, kind: ArchivePeriodKind) -> datetime:
    value = _require_utc(value)
    aligned = value.replace(hour=0, minute=0, second=0, microsecond=0)
    if kind is ArchivePeriodKind.MONTHLY:
        aligned = aligned.replace(day=1)
    if value != aligned:
        raise SourceContractError("archive_period_must_be_utc_aligned")
    return value


def _next_month(value: datetime) -> datetime:
    return value.replace(
        year=value.year + (value.month == 12),
        month=1 if value.month == 12 else value.month + 1,
    )
