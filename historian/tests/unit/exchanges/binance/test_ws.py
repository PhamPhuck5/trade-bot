from __future__ import annotations

import asyncio
import json
import logging
from collections import deque
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from historian.domain.market import AggTrade, Candle, FeedType, MarketType
from historian.exchanges.binance.ws import BinanceLiveClient, live_session, stream_name
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.ingestion.base import StreamBinding
from historian.runtime.models import StreamRequirement


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def binding(feed_type: FeedType, instrument_id: int = 7) -> StreamBinding:
    return StreamBinding(
        requirement=StreamRequirement(
            stream_key=f"binance_primary:spot:BTCUSDT:{feed_type.value}",
            provider_id="binance_primary",
            required_for_ready=True,
            max_lag_seconds=30,
            disconnect_grace_seconds=45,
        ),
        instrument_id=instrument_id,
        market_type=MarketType.SPOT,
        symbol="BTCUSDT",
        feed_type=feed_type,
    )


def agg_frame(stream: str = "btcusdt@aggTrade") -> str:
    return json.dumps(
        {
            "stream": stream,
            "data": {
                "e": "aggTrade",
                "E": 1_767_225_605_100,
                "s": "BTCUSDT",
                "a": 10,
                "p": "97500.1",
                "q": "0.01",
                "f": 10,
                "l": 10,
                "T": 1_767_225_605_000,
                "m": False,
                "M": True,
            },
        }
    )


def candle_frame() -> str:
    return json.dumps(
        {
            "stream": "btcusdt@kline_1m",
            "data": {
                "e": "kline",
                "E": 1_767_225_660_100,
                "s": "BTCUSDT",
                "k": {
                    "t": 1_767_225_600_000,
                    "T": 1_767_225_659_999,
                    "s": "BTCUSDT",
                    "i": "1m",
                    "f": 1,
                    "L": 2,
                    "o": "97500.1",
                    "c": "97510.2",
                    "h": "97520.3",
                    "l": "97490.0",
                    "v": "1.25",
                    "n": 2,
                    "x": True,
                    "q": "121880.25",
                    "V": "0.75",
                    "Q": "73132.65",
                    "B": "0",
                },
            },
        }
    )


class FakeWebSocket:
    def __init__(self, frames: Sequence[str | bytes]) -> None:
        self.frames = deque(frames)
        self.closed = asyncio.Event()
        self.close_calls = 0

    async def recv(self) -> str | bytes:
        if self.frames:
            return self.frames.popleft()
        await self.closed.wait()
        raise StopAsyncIteration

    async def close(self) -> None:
        self.close_calls += 1
        self.closed.set()

    async def wait_closed(self) -> None:
        await self.closed.wait()


class FlakyCloseWebSocket(FakeWebSocket):
    async def close(self) -> None:
        self.close_calls += 1
        if self.close_calls == 1:
            raise OSError("first close fails")
        self.closed.set()


class FiniteWebSocket(FakeWebSocket):
    async def recv(self) -> str | bytes:
        if self.frames:
            return self.frames.popleft()
        raise StopAsyncIteration


def test_stream_name_is_stable() -> None:
    assert stream_name("BTCUSDT", FeedType.AGG_TRADE) == "btcusdt@aggTrade"
    assert stream_name("BTCUSDT", FeedType.CANDLE) == "btcusdt@kline_1m"


@pytest.mark.asyncio
async def test_combined_frames_capture_frontiers_and_route_canonical_events() -> None:
    socket = FakeWebSocket([candle_frame(), agg_frame()])
    connected_streams: tuple[str, ...] | None = None

    async def connector(streams: tuple[str, ...]) -> FakeWebSocket:
        nonlocal connected_streams
        connected_streams = streams
        return socket

    bindings = (binding(FeedType.AGG_TRADE), binding(FeedType.CANDLE))
    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )

    async with live_session(client, bindings) as session:
        events = session.events()
        first = await anext(events)
        second = await anext(events)

    assert connected_streams == ("btcusdt@aggTrade", "btcusdt@kline_1m")
    assert set(session.frontiers) == {
        "binance_primary:spot:BTCUSDT:agg_trade",
        "binance_primary:spot:BTCUSDT:candle",
    }
    assert isinstance(first[1], Candle)
    assert isinstance(second[1], AggTrade)
    assert first[0].endswith(":candle")
    assert second[0].endswith(":agg_trade")
    assert socket.close_calls == 1


@pytest.mark.asyncio
async def test_malformed_frame_raises_sanitized_error_without_logging_payload(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = "api-secret-that-must-not-escape"
    socket = FakeWebSocket([json.dumps({"stream": "btcusdt@aggTrade", "data": secret})])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    with caplog.at_level(logging.DEBUG):
        with pytest.raises(SourceContractError) as caught:
            await client.connect((binding(FeedType.AGG_TRADE),))

    assert caught.value.code == "source_contract_error"
    assert str(caught.value) == "source_contract_error"
    assert secret not in caplog.text
    assert socket.close_calls == 1


@pytest.mark.asyncio
async def test_cancelling_frontier_capture_closes_once_and_propagates() -> None:
    socket = FakeWebSocket([])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    task = asyncio.create_task(client.connect((binding(FeedType.AGG_TRADE),)))
    await asyncio.sleep(0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert socket.close_calls == 1


@pytest.mark.asyncio
async def test_receive_loop_remains_owned_and_alive_after_frontier_capture() -> None:
    socket = FakeWebSocket([agg_frame(), agg_frame()])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    session = await client.connect((binding(FeedType.AGG_TRADE),))
    await asyncio.sleep(0)

    assert not socket.frames
    await session.aclose()
    assert socket.close_calls == 1


@pytest.mark.asyncio
async def test_close_does_not_block_when_ingress_queue_is_full() -> None:
    socket = FiniteWebSocket([agg_frame()])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
        event_queue_maxsize=1,
    )
    session = await client.connect((binding(FeedType.AGG_TRADE),))

    with pytest.raises(SourceUnavailable, match="^source_websocket_closed$"):
        await asyncio.wait_for(session.wait_closed(), timeout=0.1)

    assert socket.close_calls == 1


@pytest.mark.asyncio
async def test_hot_stream_before_all_frontiers_fails_bounded_intake() -> None:
    socket = FakeWebSocket([agg_frame()] * 5_000)

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )

    with pytest.raises(SourceUnavailable, match="^source_live_buffer_overflow$"):
        await asyncio.wait_for(
            client.connect((binding(FeedType.AGG_TRADE), binding(FeedType.CANDLE))),
            timeout=1,
        )

    assert socket.frames
    assert socket.close_calls == 1


@pytest.mark.asyncio
async def test_silent_stream_frontier_capture_times_out_and_closes() -> None:
    socket = FakeWebSocket([agg_frame()])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
        frontier_timeout_seconds=0.01,
    )

    with pytest.raises(SourceUnavailable, match="^source_frontier_timeout$"):
        await client.connect((binding(FeedType.AGG_TRADE), binding(FeedType.CANDLE)))

    assert socket.close_calls == 1


@pytest.mark.asyncio
async def test_receive_failure_after_frontier_reaches_events_consumer() -> None:
    socket = FakeWebSocket([agg_frame(), "malformed-secret-frame"])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    session = await client.connect((binding(FeedType.AGG_TRADE),))
    events = session.events()
    first = await anext(events)

    assert isinstance(first[1], AggTrade)
    with pytest.raises(SourceContractError, match="^source_contract_error$"):
        await anext(events)
    await session.aclose()


@pytest.mark.asyncio
async def test_wait_closed_surfaces_receive_failure_and_closes_socket() -> None:
    socket = FakeWebSocket([agg_frame(), "malformed-secret-frame"])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    session = await client.connect((binding(FeedType.AGG_TRADE),))

    with pytest.raises(SourceContractError, match="^source_contract_error$"):
        await asyncio.wait_for(session.wait_closed(), timeout=0.1)
    assert socket.close_calls == 1


@pytest.mark.asyncio
async def test_cancelling_wait_closed_closes_socket_and_propagates() -> None:
    socket = FakeWebSocket([agg_frame()])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    session = await client.connect((binding(FeedType.AGG_TRADE),))
    waiter = asyncio.create_task(session.wait_closed())
    await asyncio.sleep(0)
    waiter.cancel()

    try:
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(waiter, timeout=0.1)
        assert socket.close_calls == 1
    finally:
        await session.aclose()


@pytest.mark.asyncio
async def test_failed_close_can_be_retried_then_becomes_idempotent() -> None:
    socket = FlakyCloseWebSocket([agg_frame()])

    async def connector(_streams: tuple[str, ...]) -> FakeWebSocket:
        return socket

    client = BinanceLiveClient(
        MarketType.SPOT,
        connector,
        clock=lambda: utc("2026-01-01T00:01:01Z"),
    )
    session = await client.connect((binding(FeedType.AGG_TRADE),))

    with pytest.raises(SourceUnavailable, match="^source_websocket_close_error$"):
        await session.aclose()
    await session.aclose()
    await session.aclose()
    assert socket.close_calls == 2


@pytest.mark.parametrize("feed_type", [FeedType.FUNDING, FeedType.OPEN_INTEREST])
def test_rest_polled_feed_is_explicitly_rejected_as_websocket(feed_type: FeedType) -> None:
    with pytest.raises(SourceContractError, match="^unsupported_live_feed$"):
        stream_name("BTCUSDT", feed_type)
