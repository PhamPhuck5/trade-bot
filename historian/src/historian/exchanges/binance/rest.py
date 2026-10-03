"""Injected, bounded Binance REST primitives and canonical recent backfill."""

from __future__ import annotations

import asyncio
import math
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from types import MappingProxyType
from typing import Final

import httpx

from historian.domain.market import FeedType, MarketRecord, MarketType
from historian.exchanges.binance.models import (
    BinanceAggTradePayload,
    BinanceExchangeInfoPayload,
    BinanceFundingPayload,
    BinanceKlinePayload,
    BinanceOpenInterestPayload,
    decode_exchange_info,
    decode_rest_agg_trade,
    decode_rest_funding,
    decode_rest_kline,
    decode_rest_open_interest,
)
from historian.exchanges.binance.normalize import (
    normalize_agg_trade,
    normalize_candle,
    normalize_funding,
    normalize_open_interest,
    require_utc,
    utc_from_epoch,
)
from historian.exchanges.errors import SourceContractError, SourceUnavailable

RETRYABLE_STATUS: Final = frozenset({429, 500, 502, 503, 504})
MAX_RETRY_AFTER_SECONDS: Final = 60.0
DEFAULT_MAX_ATTEMPTS: Final = 3
REQUEST_TIMEOUT: Final = httpx.Timeout(10.0, connect=5.0)
AGG_TRADE_PAGE_SIZE: Final = 1_000
AGG_TRADE_INITIAL_WINDOW_MS: Final = 3_600_000
KLINE_PAGE_SIZE: Final = 1_000
FUNDING_PAGE_SIZE: Final = 1_000
OPEN_INTEREST_PAGE_SIZE: Final = 500

_ENDPOINTS: Final = MappingProxyType(
    {
        MarketType.SPOT: MappingProxyType(
            {
                "exchange_info": "/api/v3/exchangeInfo",
                "agg_trade": "/api/v3/aggTrades",
                "kline": "/api/v3/klines",
            }
        ),
        MarketType.USD_M_PERPETUAL: MappingProxyType(
            {
                "exchange_info": "/fapi/v1/exchangeInfo",
                "server_time": "/fapi/v1/time",
                "agg_trade": "/fapi/v1/aggTrades",
                "kline": "/fapi/v1/klines",
                "funding": "/fapi/v1/fundingRate",
                "open_interest": "/fapi/v1/openInterest",
                "open_interest_history": "/futures/data/openInterestHist",
            }
        ),
    }
)

_INTERVAL_NAMES: Final = MappingProxyType(
    {
        60: "1m",
        180: "3m",
        300: "5m",
        900: "15m",
        1_800: "30m",
        3_600: "1h",
        7_200: "2h",
        14_400: "4h",
        21_600: "6h",
        28_800: "8h",
        43_200: "12h",
        86_400: "1d",
        259_200: "3d",
        604_800: "1w",
    }
)
_OPEN_INTEREST_PERIODS: Final = MappingProxyType(
    {
        300: "5m",
    }
)

Clock = Callable[[], datetime]
Sleeper = Callable[[float], Awaitable[None]]


class BinanceRestClient:
    """Decode source payloads while all network policy stays dependency-injected."""

    def __init__(
        self,
        market_type: MarketType,
        client: httpx.AsyncClient,
        *,
        clock: Clock,
        sleeper: Sleeper,
    ) -> None:
        if market_type not in _ENDPOINTS:
            raise SourceContractError("unsupported_market")
        self.market_type = market_type
        self._client = client
        self._clock = clock
        self._sleeper = sleeper
        self._max_attempts = DEFAULT_MAX_ATTEMPTS

    async def fetch_exchange_info(self) -> BinanceExchangeInfoPayload:
        raw = await self._request_json(self._path("exchange_info"), {})
        return decode_exchange_info(raw, self.market_type)

    async def fetch_server_time(self) -> datetime:
        raw = await self._request_json(self._path("server_time"), {})
        if not isinstance(raw, Mapping):
            raise SourceContractError("source_contract_error")
        value = raw.get("serverTime")
        if isinstance(value, bool) or not isinstance(value, int):
            raise SourceContractError("source_contract_error")
        return utc_from_epoch(value, unit="milliseconds")

    async def iter_agg_trade_payloads(
        self,
        *,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> AsyncIterator[BinanceAggTradePayload]:
        source_symbol = _source_symbol(symbol)
        start_utc, end_utc = _half_open_range(start, end)
        start_ms, end_inclusive_ms = _request_bounds(start_utc, end_utc)
        window_start_ms = start_ms
        next_id: int | None = None
        last_page_id: int | None = None
        last_emitted_id: int | None = None

        while True:
            params: dict[str, str | int] = {
                "symbol": source_symbol,
                "limit": AGG_TRADE_PAGE_SIZE,
            }
            if next_id is None:
                window_end_ms = min(
                    window_start_ms + AGG_TRADE_INITIAL_WINDOW_MS - 1,
                    end_inclusive_ms,
                )
                params.update({"startTime": window_start_ms, "endTime": window_end_ms})
            else:
                params["fromId"] = next_id
            raw_page = await self._request_json(self._path("agg_trade"), params)
            page = _source_rows(raw_page)
            if not page:
                if next_id is not None:
                    return
                window_start_ms = window_end_ms + 1
                if window_start_ms > end_inclusive_ms:
                    return
                continue

            page_max: int | None = None
            previous_page_id: int | None = None
            reached_end = False
            for raw in page:
                payload = decode_rest_agg_trade(raw)
                if previous_page_id is not None and payload.aggregate_id < previous_page_id:
                    raise SourceContractError("source_pagination_order")
                previous_page_id = payload.aggregate_id
                page_max = payload.aggregate_id
                event_time = utc_from_epoch(payload.event_time, unit="milliseconds")
                if event_time >= end_utc:
                    reached_end = True
                    break
                if event_time >= start_utc and (
                    last_emitted_id is None or payload.aggregate_id > last_emitted_id
                ):
                    yield payload
                    last_emitted_id = payload.aggregate_id

            if reached_end:
                return
            if page_max is None or (last_page_id is not None and page_max <= last_page_id):
                raise SourceContractError("source_pagination_stalled")
            last_page_id = page_max
            next_id = page_max + 1

    async def iter_kline_payloads(
        self,
        *,
        symbol: str,
        start: datetime,
        end: datetime,
        interval_seconds: int,
    ) -> AsyncIterator[BinanceKlinePayload]:
        source_symbol = _source_symbol(symbol)
        interval = _interval_name(interval_seconds)
        start_utc, end_utc = _half_open_range(start, end)
        cursor_ms, end_inclusive_ms = _request_bounds(start_utc, end_utc)
        last_page_open_ms: int | None = None
        last_emitted_open_ms: int | None = None

        while True:
            raw_page = await self._request_json(
                self._path("kline"),
                {
                    "symbol": source_symbol,
                    "interval": interval,
                    "startTime": cursor_ms,
                    "endTime": end_inclusive_ms,
                    "limit": KLINE_PAGE_SIZE,
                },
            )
            page = _source_rows(raw_page)
            if not page:
                return
            page_max: int | None = None
            for raw in page:
                payload = decode_rest_kline(raw)
                payload = payload.model_copy(
                    update={
                        "is_closed": utc_from_epoch(payload.close_time, unit="milliseconds")
                        < require_utc(self._clock()),
                    }
                )
                if page_max is not None and payload.open_time < page_max:
                    raise SourceContractError("source_pagination_order")
                page_max = payload.open_time
                open_time = utc_from_epoch(payload.open_time, unit="milliseconds")
                if open_time >= end_utc:
                    return
                if open_time >= start_utc and (
                    last_emitted_open_ms is None or payload.open_time > last_emitted_open_ms
                ):
                    yield payload
                    last_emitted_open_ms = payload.open_time
            if page_max is None or (
                last_page_open_ms is not None and page_max <= last_page_open_ms
            ):
                raise SourceContractError("source_pagination_stalled")
            last_page_open_ms = page_max
            cursor_ms = page_max + 1

    async def iter_funding_payloads(
        self,
        *,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> AsyncIterator[BinanceFundingPayload]:
        source_symbol = _source_symbol(symbol)
        start_utc, end_utc = _half_open_range(start, end)
        cursor_ms, end_inclusive_ms = _request_bounds(start_utc, end_utc)
        last_page_time_ms: int | None = None
        last_emitted_time_ms: int | None = None

        while True:
            raw_page = await self._request_json(
                self._path("funding"),
                {
                    "symbol": source_symbol,
                    "startTime": cursor_ms,
                    "endTime": end_inclusive_ms,
                    "limit": FUNDING_PAGE_SIZE,
                },
            )
            page = _source_rows(raw_page)
            if not page:
                return
            page_max: int | None = None
            for raw in page:
                payload = decode_rest_funding(raw)
                if page_max is not None and payload.funding_time < page_max:
                    raise SourceContractError("source_pagination_order")
                page_max = payload.funding_time
                event_time = utc_from_epoch(payload.funding_time, unit="milliseconds")
                if event_time >= end_utc:
                    return
                if event_time >= start_utc and (
                    last_emitted_time_ms is None or payload.funding_time > last_emitted_time_ms
                ):
                    yield payload
                    last_emitted_time_ms = payload.funding_time
            if page_max is None or (
                last_page_time_ms is not None and page_max <= last_page_time_ms
            ):
                raise SourceContractError("source_pagination_stalled")
            last_page_time_ms = page_max
            cursor_ms = page_max + 1

    async def fetch_current_open_interest(self, *, symbol: str) -> BinanceOpenInterestPayload:
        raw = await self._request_json(
            self._path("open_interest"), {"symbol": _source_symbol(symbol)}
        )
        return decode_rest_open_interest(raw, historical=False)

    async def iter_open_interest_payloads(
        self,
        *,
        symbol: str,
        start: datetime,
        end: datetime,
        resolution_seconds: int,
    ) -> AsyncIterator[BinanceOpenInterestPayload]:
        source_symbol = _source_symbol(symbol)
        period = _open_interest_period(resolution_seconds)
        start_utc, end_utc = _half_open_range(start, end)
        if end_utc <= require_utc(self._clock()) - timedelta(days=30):
            raise SourceUnavailable("provider_history_unavailable")
        cursor_ms, end_inclusive_ms = _request_bounds(start_utc, end_utc)
        last_page_time_ms: int | None = None
        last_emitted_time_ms: int | None = None

        while cursor_ms <= end_inclusive_ms:
            # This endpoint returns the latest limit rows in a requested range.
            # Bound each range to at most one page of native observations.
            page_end_ms = min(
                end_inclusive_ms,
                cursor_ms + OPEN_INTEREST_PAGE_SIZE * resolution_seconds * 1000 - 1,
            )
            raw_page = await self._request_json(
                self._path("open_interest_history"),
                {
                    "symbol": source_symbol,
                    "period": period,
                    "startTime": cursor_ms,
                    "endTime": page_end_ms,
                    "limit": OPEN_INTEREST_PAGE_SIZE,
                },
            )
            page = _source_rows(raw_page)
            if not page:
                cursor_ms = page_end_ms + 1
                continue
            page_max: int | None = None
            for raw in page:
                payload = decode_rest_open_interest(raw, historical=True)
                if page_max is not None and payload.sample_time < page_max:
                    raise SourceContractError("source_pagination_order")
                page_max = payload.sample_time
                sample_time = utc_from_epoch(payload.sample_time, unit="milliseconds")
                if sample_time >= end_utc:
                    return
                if sample_time >= start_utc and (
                    last_emitted_time_ms is None or payload.sample_time > last_emitted_time_ms
                ):
                    yield payload
                    last_emitted_time_ms = payload.sample_time
            if page_max is None or (
                last_page_time_ms is not None and page_max <= last_page_time_ms
            ):
                raise SourceContractError("source_pagination_stalled")
            last_page_time_ms = page_max
            cursor_ms = page_end_ms + 1

    def _path(self, endpoint: str) -> str:
        path = _ENDPOINTS[self.market_type].get(endpoint)
        if path is None:
            raise SourceContractError("unsupported_source_endpoint")
        return path

    async def _request_json(self, path: str, params: Mapping[str, str | int]) -> object:
        for attempt in range(1, self._max_attempts + 1):
            try:
                response = await self._client.get(path, params=params, timeout=REQUEST_TIMEOUT)
            except asyncio.CancelledError:
                raise
            except httpx.TransportError as exc:
                if attempt == self._max_attempts:
                    raise SourceUnavailable("source_transport_error") from exc
                await self._sleeper(self._backoff(attempt))
                continue

            if response.status_code in RETRYABLE_STATUS or 500 <= response.status_code < 600:
                if attempt == self._max_attempts:
                    raise SourceUnavailable("source_retry_exhausted")
                await self._sleeper(self._bounded_retry_after(response, attempt))
                continue
            if response.is_error:
                raise SourceUnavailable("source_http_error")
            try:
                return response.json()
            except ValueError:
                raise SourceContractError("source_contract_error") from None
        raise AssertionError("unreachable")

    @staticmethod
    def _backoff(attempt: int) -> float:
        return min(float(2 ** (attempt - 1)), MAX_RETRY_AFTER_SECONDS)

    def _bounded_retry_after(self, response: httpx.Response, attempt: int) -> float:
        raw = response.headers.get("Retry-After")
        if raw is None:
            return self._backoff(attempt)
        try:
            seconds = float(raw)
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(raw).astimezone(UTC)
                seconds = (retry_at - require_utc(self._clock())).total_seconds()
            except (TypeError, ValueError, OverflowError, SourceContractError):
                return self._backoff(attempt)
        if not math.isfinite(seconds):
            return self._backoff(attempt)
        return min(max(seconds, 0.0), MAX_RETRY_AFTER_SECONDS)


class BinanceRecentSource:
    """Expose REST payload iterators as exchange-independent canonical records."""

    def __init__(
        self,
        clients: Mapping[MarketType, BinanceRestClient],
        *,
        clock: Clock,
        candle_interval_seconds: int = 60,
        open_interest_resolution_seconds: int = 300,
    ) -> None:
        self._clients = MappingProxyType(dict(clients))
        self._clock = clock
        self._candle_interval_seconds = candle_interval_seconds
        self._open_interest_resolution_seconds = open_interest_resolution_seconds

    async def fetch(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        symbol: str,
        feed_type: FeedType,
        start: datetime,
        end: datetime,
    ) -> AsyncIterator[MarketRecord]:
        try:
            client = self._clients[market_type]
        except KeyError:
            raise SourceContractError("unsupported_market") from None
        if client.market_type is not market_type:
            raise SourceContractError("source_client_market_mismatch")

        if feed_type is FeedType.AGG_TRADE:
            async for agg_payload in client.iter_agg_trade_payloads(
                symbol=symbol, start=start, end=end
            ):
                yield normalize_agg_trade(
                    agg_payload,
                    instrument_id,
                    "rest_repair",
                    require_utc(self._clock()),
                    timestamp_unit="milliseconds",
                )
            return
        if feed_type is FeedType.CANDLE:
            async for candle_payload in client.iter_kline_payloads(
                symbol=symbol,
                start=start,
                end=end,
                interval_seconds=self._candle_interval_seconds,
            ):
                yield normalize_candle(
                    candle_payload,
                    instrument_id,
                    self._candle_interval_seconds,
                    "exchange_rest",
                    require_utc(self._clock()),
                    timestamp_unit="milliseconds",
                )
            return
        if feed_type is FeedType.FUNDING:
            async for funding_payload in client.iter_funding_payloads(
                symbol=symbol, start=start, end=end
            ):
                yield normalize_funding(
                    funding_payload,
                    instrument_id,
                    "funding_rate_rest",
                    require_utc(self._clock()),
                    timestamp_unit="milliseconds",
                )
            return
        if feed_type is FeedType.OPEN_INTEREST:
            async for open_interest_payload in client.iter_open_interest_payloads(
                symbol=symbol,
                start=start,
                end=end,
                resolution_seconds=self._open_interest_resolution_seconds,
            ):
                yield normalize_open_interest(
                    open_interest_payload,
                    instrument_id,
                    self._open_interest_resolution_seconds,
                    "historical_rest",
                    require_utc(self._clock()),
                    timestamp_unit="milliseconds",
                )
            return
        raise SourceContractError("unsupported_feed")


def _source_rows(raw: object) -> list[object]:
    if not isinstance(raw, list):
        raise SourceContractError("source_contract_error")
    return raw


def _source_symbol(symbol: str) -> str:
    normalized = symbol.strip().upper() if isinstance(symbol, str) else ""
    if (
        not normalized
        or len(normalized) > 30
        or not normalized.isascii()
        or not normalized.isalnum()
    ):
        raise SourceContractError("source_contract_error")
    return normalized


def _half_open_range(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    start_utc = require_utc(start)
    end_utc = require_utc(end)
    if start_utc >= end_utc:
        raise SourceContractError("source_contract_error")
    return start_utc, end_utc


def _request_bounds(start: datetime, end: datetime) -> tuple[int, int]:
    start_us = _epoch_microseconds(start)
    end_us = _epoch_microseconds(end)
    start_ms = start_us // 1_000
    end_exclusive_ms = (end_us + 999) // 1_000
    return start_ms, end_exclusive_ms - 1


def _epoch_microseconds(value: datetime) -> int:
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _interval_name(interval_seconds: int) -> str:
    if isinstance(interval_seconds, bool):
        raise SourceContractError("unsupported_interval")
    try:
        return _INTERVAL_NAMES[interval_seconds]
    except KeyError:
        raise SourceContractError("unsupported_interval") from None


def _open_interest_period(resolution_seconds: int) -> str:
    if isinstance(resolution_seconds, bool):
        raise SourceContractError("unsupported_resolution")
    try:
        return _OPEN_INTEREST_PERIODS[resolution_seconds]
    except KeyError:
        raise SourceContractError("unsupported_resolution") from None
