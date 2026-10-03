from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from historian.domain.market import (
    AggTrade,
    Candle,
    FeedType,
    FundingSettlement,
    MarketType,
    OpenInterestSample,
)
from historian.exchanges.binance.rest import BinanceRecentSource, BinanceRestClient
from historian.exchanges.errors import SourceContractError, SourceUnavailable


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def agg(aggregate_id: int, event_time: int) -> dict[str, object]:
    return {
        "a": aggregate_id,
        "p": "97500.1",
        "q": "0.01",
        "f": aggregate_id,
        "l": aggregate_id,
        "T": event_time,
        "m": False,
    }


def rest_client(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    sleeps: list[float] | None = None,
    market_type: MarketType = MarketType.SPOT,
) -> tuple[BinanceRestClient, httpx.AsyncClient]:
    async def sleep(delay: float) -> None:
        if sleeps is not None:
            sleeps.append(delay)

    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(handler),
        base_url="https://unit.test",
    )
    return (
        BinanceRestClient(
            market_type,
            http_client,
            clock=lambda: utc("2026-01-01T00:00:00Z"),
            sleeper=sleep,
        ),
        http_client,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("elapsed_seconds,closed", [(11, False), (61, True)])
async def test_rest_kline_finality_uses_injected_clock(elapsed_seconds, closed):
    start = utc("2026-01-01T00:00:00Z")
    timestamp = int(start.timestamp() * 1000)

    def handler(request):
        if int(request.url.params["startTime"]) > timestamp:
            return httpx.Response(200, json=[])
        return httpx.Response(
            200,
            json=[
                [
                    timestamp,
                    "100",
                    "100",
                    "100",
                    "100",
                    "1",
                    timestamp + 59999,
                    "100",
                    1,
                    "1",
                    "100",
                    "0",
                ]
            ],
        )

    client, http_client = rest_client(handler)
    client._clock = lambda: start + timedelta(seconds=elapsed_seconds)
    async with http_client:
        rows = [
            row
            async for row in client.iter_kline_payloads(
                symbol="BTCUSDT",
                start=start,
                end=start + timedelta(minutes=1),
                interval_seconds=60,
            )
        ]
    assert len(rows) == 1
    assert rows[0].is_closed is closed


@pytest.mark.asyncio
async def test_agg_trade_pages_are_half_open_deduplicated_and_cursor_driven() -> None:
    requests: list[httpx.Request] = []
    start_ms = 1_767_225_600_000
    end_ms = start_ms + 60_000

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.params.get("fromId") is None:
            return httpx.Response(
                200,
                json=[agg(10, start_ms), agg(10, start_ms), agg(11, start_ms + 1_000)],
            )
        return httpx.Response(200, json=[agg(11, start_ms + 1_000), agg(12, end_ms)])

    client, http_client = rest_client(handler)
    async with http_client:
        rows = [
            row
            async for row in client.iter_agg_trade_payloads(
                symbol="BTCUSDT",
                start=utc("2026-01-01T00:00:00Z"),
                end=utc("2026-01-01T00:01:00Z"),
            )
        ]

    assert [row.aggregate_id for row in rows] == [10, 11]
    assert requests[0].url.path == "/api/v3/aggTrades"
    assert requests[0].url.params["startTime"] == str(start_ms)
    assert requests[0].url.params["endTime"] == str(end_ms - 1)
    assert requests[1].url.params["fromId"] == "12"


@pytest.mark.asyncio
async def test_agg_trade_initial_search_advances_through_bounded_empty_windows() -> None:
    requests: list[httpx.Request] = []
    start_ms = 1_767_225_600_000
    one_hour_ms = 3_600_000

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        start_time = request.url.params.get("startTime")
        if start_time is None:
            return httpx.Response(200, json=[])
        if int(start_time) == start_ms + 2 * one_hour_ms:
            return httpx.Response(200, json=[agg(100, start_ms + 2 * one_hour_ms + 30_000)])
        return httpx.Response(200, json=[])

    client, http_client = rest_client(handler, market_type=MarketType.USD_M_PERPETUAL)
    async with http_client:
        rows = [
            row
            async for row in client.iter_agg_trade_payloads(
                symbol="BTCUSDT",
                start=utc("2026-01-01T00:00:00Z"),
                end=utc("2026-01-01T03:00:00Z"),
            )
        ]

    time_requests = [request for request in requests if "startTime" in request.url.params]
    assert [int(request.url.params["startTime"]) for request in time_requests] == [
        start_ms,
        start_ms + one_hour_ms,
        start_ms + 2 * one_hour_ms,
    ]
    assert all(
        int(request.url.params["endTime"]) - int(request.url.params["startTime"]) < one_hour_ms
        for request in time_requests
    )
    assert [row.aggregate_id for row in rows] == [100]
    assert requests[-1].url.params["fromId"] == "101"


@pytest.mark.asyncio
async def test_agg_trade_pagination_rejects_a_page_that_cannot_advance() -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=[agg(10, 1_767_225_600_000)])

    client, http_client = rest_client(handler)
    async with http_client:
        with pytest.raises(SourceContractError, match="^source_pagination_stalled$"):
            _ = [
                row
                async for row in client.iter_agg_trade_payloads(
                    symbol="BTCUSDT",
                    start=utc("2026-01-01T00:00:00Z"),
                    end=utc("2026-01-01T00:01:00Z"),
                )
            ]

    assert calls == 2


@pytest.mark.asyncio
async def test_retry_after_is_bounded_before_a_successful_retry() -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(429, headers={"Retry-After": "99"})
        return httpx.Response(200, json={"serverTime": 1, "symbols": []})

    client, http_client = rest_client(handler, sleeps=sleeps)
    async with http_client:
        payload = await client.fetch_exchange_info()

    assert payload.server_time == 1
    assert sleeps == [60.0]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [500, 501, 505, 599])
async def test_every_server_error_is_retried(status: int) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(status)
        return httpx.Response(200, json={"serverTime": 1, "symbols": []})

    client, http_client = rest_client(handler, sleeps=sleeps)
    async with http_client:
        payload = await client.fetch_exchange_info()

    assert payload.server_time == 1
    assert calls == 2
    assert sleeps == [1.0]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 401, 404, 418])
async def test_non_retryable_client_error_fails_once_with_sanitized_code(status: int) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status, text="api-secret-that-must-not-escape")

    client, http_client = rest_client(handler)
    async with http_client:
        with pytest.raises(SourceUnavailable) as caught:
            await client.fetch_exchange_info()

    assert calls == 1
    assert caught.value.code == "source_http_error"
    assert str(caught.value) == "source_http_error"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("retry_after", "expected_delay"),
    [
        ("5", 5.0),
        ("Thu, 01 Jan 2026 00:00:10 GMT", 10.0),
        ("not-a-retry-date", 1.0),
    ],
)
async def test_retry_after_supports_seconds_http_date_and_safe_fallback(
    retry_after: str,
    expected_delay: float,
) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, headers={"Retry-After": retry_after})
        return httpx.Response(200, json={"serverTime": 1, "symbols": []})

    client, http_client = rest_client(handler, sleeps=sleeps)
    async with http_client:
        await client.fetch_exchange_info()

    assert sleeps == [expected_delay]


@pytest.mark.asyncio
async def test_timeout_is_retried_then_exposed_as_sanitized_transport_failure() -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ReadTimeout("provider-url-and-secret", request=request)

    client, http_client = rest_client(handler, sleeps=sleeps)
    async with http_client:
        with pytest.raises(SourceUnavailable) as caught:
            await client.fetch_exchange_info()

    assert calls == 3
    assert sleeps == [1.0, 2.0]
    assert caught.value.code == "source_transport_error"
    assert str(caught.value) == "source_transport_error"


@pytest.mark.asyncio
async def test_transport_failure_has_a_stable_sanitized_error() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("secret=https://should-not-escape.example")

    client, http_client = rest_client(handler)
    async with http_client:
        with pytest.raises(SourceUnavailable) as caught:
            await client.fetch_exchange_info()

    assert caught.value.code == "source_transport_error"
    assert str(caught.value) == "source_transport_error"


@pytest.mark.asyncio
async def test_request_cancellation_propagates_without_retry() -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise asyncio.CancelledError

    client, http_client = rest_client(handler)
    async with http_client:
        with pytest.raises(asyncio.CancelledError):
            await client.fetch_exchange_info()

    assert calls == 1


@pytest.mark.asyncio
async def test_recent_source_returns_canonical_records() -> None:
    calls = 0
    start_ms = 1_767_225_600_000

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=[agg(10, start_ms)] if calls == 1 else [])

    client, http_client = rest_client(handler)
    source = BinanceRecentSource(
        {MarketType.SPOT: client},
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    async with http_client:
        rows = [
            row
            async for row in source.fetch(
                instrument_id=7,
                market_type=MarketType.SPOT,
                symbol="BTCUSDT",
                feed_type=FeedType.AGG_TRADE,
                start=utc("2026-01-01T00:00:00Z"),
                end=utc("2026-01-01T00:01:00Z"),
            )
        ]

    assert len(rows) == 1
    assert isinstance(rows[0], AggTrade)
    assert rows[0].source == "rest_repair"
    assert rows[0].received_time == utc("2026-01-01T00:01:01Z")


@pytest.mark.asyncio
async def test_usdm_time_series_use_the_locked_native_endpoints() -> None:
    calls_by_path: dict[str, int] = {}
    requests: list[httpx.Request] = []
    start_ms = 1_767_225_600_000

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        path = request.url.path
        calls_by_path[path] = calls_by_path.get(path, 0) + 1
        if path == "/fapi/v1/openInterest":
            return httpx.Response(
                200,
                json={"symbol": "BTCUSDT", "openInterest": "123.4", "time": start_ms},
            )
        if calls_by_path[path] > 1:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/klines":
            row = [
                start_ms,
                "10",
                "12",
                "9",
                "11",
                "2",
                start_ms + 59_999,
                "22",
                3,
                "1",
                "11",
                "0",
            ]
            return httpx.Response(
                200,
                json=[row, row],
            )
        if path == "/fapi/v1/fundingRate":
            row = {
                "symbol": "BTCUSDT",
                "fundingTime": start_ms,
                "fundingRate": "0.0001",
                "markPrice": "11",
            }
            return httpx.Response(
                200,
                json=[row, row],
            )
        if path == "/futures/data/openInterestHist":
            row = {
                "symbol": "BTCUSDT",
                "sumOpenInterest": "123.4",
                "sumOpenInterestValue": "1357.4",
                "timestamp": start_ms,
            }
            return httpx.Response(
                200,
                json=[row, row],
            )
        raise AssertionError(f"unexpected path: {path}")

    client, http_client = rest_client(handler, market_type=MarketType.USD_M_PERPETUAL)
    time_range = {
        "symbol": "BTCUSDT",
        "start": utc("2026-01-01T00:00:00Z"),
        "end": utc("2026-01-01T00:01:00Z"),
    }
    async with http_client:
        klines = [
            row
            async for row in client.iter_kline_payloads(
                **time_range,
                interval_seconds=60,
            )
        ]
        funding = [row async for row in client.iter_funding_payloads(**time_range)]
        open_interest = [
            row
            async for row in client.iter_open_interest_payloads(
                **time_range,
                resolution_seconds=300,
            )
        ]
        current = await client.fetch_current_open_interest(symbol="BTCUSDT")

    assert (len(klines), len(funding), len(open_interest)) == (1, 1, 1)
    assert current.open_interest == "123.4"
    assert {request.url.path for request in requests} == {
        "/fapi/v1/klines",
        "/fapi/v1/fundingRate",
        "/futures/data/openInterestHist",
        "/fapi/v1/openInterest",
    }
    history_request = next(
        request for request in requests if request.url.path == "/futures/data/openInterestHist"
    )
    assert history_request.url.params["period"] == "5m"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("feed_type", "expected_type", "expected_source"),
    [
        (FeedType.CANDLE, Candle, "exchange_rest"),
        (FeedType.FUNDING, FundingSettlement, "funding_rate_rest"),
        (FeedType.OPEN_INTEREST, OpenInterestSample, "historical_rest"),
    ],
)
async def test_recent_source_dispatches_each_non_trade_feed(
    feed_type: FeedType,
    expected_type: type[Candle] | type[FundingSettlement] | type[OpenInterestSample],
    expected_source: str,
) -> None:
    calls = 0
    start_ms = 1_767_225_600_000

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls > 1:
            return httpx.Response(200, json=[])
        if request.url.path == "/fapi/v1/klines":
            return httpx.Response(
                200,
                json=[
                    [
                        start_ms,
                        "10",
                        "12",
                        "9",
                        "11",
                        "2",
                        start_ms + 59_999,
                        "22",
                        3,
                        "1",
                        "11",
                        "0",
                    ]
                ],
            )
        if request.url.path == "/fapi/v1/fundingRate":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "BTCUSDT",
                        "fundingTime": start_ms,
                        "fundingRate": "0.0001",
                        "markPrice": "11",
                    }
                ],
            )
        if request.url.path == "/futures/data/openInterestHist":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "BTCUSDT",
                        "sumOpenInterest": "123.4",
                        "sumOpenInterestValue": "1357.4",
                        "timestamp": start_ms,
                    }
                ],
            )
        raise AssertionError(f"unexpected path: {request.url.path}")

    client, http_client = rest_client(handler, market_type=MarketType.USD_M_PERPETUAL)
    source = BinanceRecentSource(
        {MarketType.USD_M_PERPETUAL: client},
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    async with http_client:
        rows = [
            row
            async for row in source.fetch(
                instrument_id=7,
                market_type=MarketType.USD_M_PERPETUAL,
                symbol="BTCUSDT",
                feed_type=feed_type,
                start=utc("2026-01-01T00:00:00Z"),
                end=utc("2026-01-01T00:01:00Z"),
            )
        ]

    assert len(rows) == 1
    assert isinstance(rows[0], expected_type)
    assert rows[0].source == expected_source


@pytest.mark.asyncio
async def test_recent_source_rejects_missing_market_and_unsupported_market_feed() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("unsupported source must fail before HTTP")

    spot_client, http_client = rest_client(handler)
    source = BinanceRecentSource(
        {MarketType.SPOT: spot_client},
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    common = {
        "instrument_id": 7,
        "symbol": "BTCUSDT",
        "start": utc("2026-01-01T00:00:00Z"),
        "end": utc("2026-01-01T00:01:00Z"),
    }
    async with http_client:
        with pytest.raises(SourceContractError, match="^unsupported_market$"):
            _ = [
                row
                async for row in source.fetch(
                    **common,
                    market_type=MarketType.USD_M_PERPETUAL,
                    feed_type=FeedType.FUNDING,
                )
            ]
        with pytest.raises(SourceContractError, match="^unsupported_source_endpoint$"):
            _ = [
                row
                async for row in source.fetch(
                    **common,
                    market_type=MarketType.SPOT,
                    feed_type=FeedType.FUNDING,
                )
            ]


@pytest.mark.asyncio
async def test_open_interest_history_rejects_non_native_resolution() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("invalid resolution must fail before HTTP")

    client, http_client = rest_client(handler, market_type=MarketType.USD_M_PERPETUAL)
    async with http_client:
        with pytest.raises(SourceContractError, match="^unsupported_resolution$"):
            _ = [
                row
                async for row in client.iter_open_interest_payloads(
                    symbol="BTCUSDT",
                    start=utc("2026-01-01T00:00:00Z"),
                    end=utc("2026-01-01T01:00:00Z"),
                    resolution_seconds=900,
                )
            ]


@pytest.mark.asyncio
async def test_open_interest_history_outside_provider_window_is_terminal() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("unavailable history must fail before HTTP")

    client, http_client = rest_client(handler, market_type=MarketType.USD_M_PERPETUAL)
    async with http_client:
        with pytest.raises(SourceUnavailable) as caught:
            _ = [
                row
                async for row in client.iter_open_interest_payloads(
                    symbol="BTCUSDT",
                    start=utc("2025-01-01T00:00:00Z"),
                    end=utc("2025-01-02T00:00:00Z"),
                    resolution_seconds=300,
                )
            ]
    assert caught.value.code == "provider_history_unavailable"


@pytest.mark.asyncio
async def test_usdm_server_time_uses_provider_clock_endpoint() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/fapi/v1/time"
        return httpx.Response(200, json={"serverTime": 1_767_225_600_123})

    client, http_client = rest_client(handler, market_type=MarketType.USD_M_PERPETUAL)
    async with http_client:
        assert await client.fetch_server_time() == utc("2026-01-01T00:00:00.123Z")


@pytest.mark.asyncio
async def test_oi_history_fetches_all_rows_when_api_returns_latest_limit_in_range() -> None:
    start = utc("2026-01-01T00:00:00Z")
    start_ms = 1_767_225_600_000
    native_times = [start_ms + index * 300_000 for index in range(502)]

    def handler(request: httpx.Request) -> httpx.Response:
        params = request.url.params
        selected = [
            stamp
            for stamp in native_times
            if int(params["startTime"]) <= stamp <= int(params["endTime"])
        ]
        return httpx.Response(
            200,
            json=[
                {
                    "symbol": "BTCUSDT",
                    "sumOpenInterest": "123.4",
                    "sumOpenInterestValue": "1357.4",
                    "timestamp": stamp,
                }
                for stamp in selected[-int(params["limit"]) :]
            ],
        )

    client, http_client = rest_client(handler, market_type=MarketType.USD_M_PERPETUAL)
    async with http_client:
        rows = [
            row
            async for row in client.iter_open_interest_payloads(
                symbol="BTCUSDT",
                start=start,
                end=start + timedelta(minutes=502 * 5),
                resolution_seconds=300,
            )
        ]
    assert len(rows) == 502
    assert [row.sample_time for row in rows] == native_times
