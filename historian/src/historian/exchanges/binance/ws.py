"""Injected Binance combined-stream primitives with owned resource lifetimes."""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Final, Protocol

from historian.domain.market import AggTrade, Candle, FeedType, MarketRecord, MarketType
from historian.exchanges.binance.models import decode_ws_agg_trade, decode_ws_kline
from historian.exchanges.binance.normalize import (
    normalize_agg_trade,
    normalize_candle,
    require_utc,
)
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.ingestion.base import StreamBinding

_KLINE_INTERVALS: Final = MappingProxyType(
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
DEFAULT_CANDLE_INTERVAL_SECONDS: Final = 60
DEFAULT_EVENT_QUEUE_MAXSIZE: Final = 1_024


class WebSocketConnection(Protocol):
    async def recv(self) -> str | bytes: ...

    async def close(self) -> None: ...

    async def wait_closed(self) -> None: ...


Connector = Callable[[tuple[str, ...]], Awaitable[WebSocketConnection]]
Clock = Callable[[], datetime]


def stream_name(
    symbol: str,
    feed_type: FeedType,
    *,
    interval_seconds: int | None = None,
) -> str:
    """Return a native Binance stream name without accepting URL-shaped symbols."""
    source_symbol = _source_symbol(symbol).lower()
    if feed_type is FeedType.AGG_TRADE:
        if interval_seconds is not None:
            raise SourceContractError("source_contract_error")
        return f"{source_symbol}@aggTrade"
    if feed_type is FeedType.CANDLE:
        interval = _kline_interval(
            DEFAULT_CANDLE_INTERVAL_SECONDS if interval_seconds is None else interval_seconds
        )
        return f"{source_symbol}@kline_{interval}"
    # Funding and open interest are live REST polling feeds, not Binance WS streams.
    raise SourceContractError("unsupported_live_feed")


class BinanceLiveClient:
    """Open an injected combined-stream connection and capture every initial frontier."""

    def __init__(
        self,
        market_type: MarketType,
        connector: Connector,
        *,
        clock: Clock,
        candle_interval_seconds: int = DEFAULT_CANDLE_INTERVAL_SECONDS,
        event_queue_maxsize: int = DEFAULT_EVENT_QUEUE_MAXSIZE,
        frontier_timeout_seconds: float | None = None,
    ) -> None:
        if market_type not in (MarketType.SPOT, MarketType.USD_M_PERPETUAL):
            raise SourceContractError("unsupported_market")
        _kline_interval(candle_interval_seconds)
        if (
            isinstance(event_queue_maxsize, bool)
            or not isinstance(event_queue_maxsize, int)
            or event_queue_maxsize <= 0
        ):
            raise SourceContractError("invalid_live_queue_maxsize")
        if frontier_timeout_seconds is not None and (
            isinstance(frontier_timeout_seconds, bool)
            or not isinstance(frontier_timeout_seconds, (int, float))
            or not math.isfinite(frontier_timeout_seconds)
            or frontier_timeout_seconds <= 0
        ):
            raise SourceContractError("invalid_frontier_timeout")
        self._market_type = market_type
        self._connector = connector
        self._clock = clock
        self._candle_interval_seconds = candle_interval_seconds
        self._event_queue_maxsize = event_queue_maxsize
        self._frontier_timeout_seconds = frontier_timeout_seconds

    async def connect(self, bindings: tuple[StreamBinding, ...]) -> BinanceLiveSession:
        if not bindings:
            raise SourceContractError("live_bindings_empty")
        bindings_by_stream: dict[str, StreamBinding] = {}
        for binding in bindings:
            if binding.market_type is not self._market_type:
                raise SourceContractError("live_binding_market_mismatch")
            native_name = stream_name(
                binding.symbol,
                binding.feed_type,
                interval_seconds=(
                    self._candle_interval_seconds if binding.feed_type is FeedType.CANDLE else None
                ),
            )
            if native_name in bindings_by_stream:
                raise SourceContractError("duplicate_live_stream")
            bindings_by_stream[native_name] = binding

        ordered_names = tuple(sorted(bindings_by_stream))
        try:
            connection = await self._connector(ordered_names)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise SourceUnavailable("source_websocket_connect_error") from exc

        session = BinanceLiveSession(
            connection,
            bindings_by_stream,
            clock=self._clock,
            candle_interval_seconds=self._candle_interval_seconds,
            event_queue_maxsize=self._event_queue_maxsize,
        )
        try:
            timeout_seconds = self._frontier_timeout_seconds
            if timeout_seconds is None:
                timeout_seconds = max(
                    binding.requirement.disconnect_grace_seconds for binding in bindings
                )
            await session.capture_frontiers(timeout_seconds)
        except BaseException:
            with suppress(Exception):
                await session.aclose()
            raise
        return session


class BinanceLiveSession:
    """Single-consumer decoded stream whose socket is closed exactly once."""

    def __init__(
        self,
        connection: WebSocketConnection,
        bindings_by_stream: Mapping[str, StreamBinding],
        *,
        clock: Clock,
        candle_interval_seconds: int,
        event_queue_maxsize: int,
    ) -> None:
        self._connection = connection
        self._bindings = MappingProxyType(dict(bindings_by_stream))
        self._clock = clock
        self._candle_interval_seconds = candle_interval_seconds
        self._frontiers: dict[str, datetime] = {}
        self._queue: asyncio.Queue[tuple[str, MarketRecord] | _StreamEnd] = asyncio.Queue(
            maxsize=event_queue_maxsize
        )
        self._frontier_signal = asyncio.Event()
        self._failure: SourceContractError | SourceUnavailable | None = None
        self._closed = False
        self._close_lock = asyncio.Lock()
        self._events_started = False
        self._receive_task = asyncio.create_task(self._receive_loop())

    @property
    def frontiers(self) -> Mapping[str, datetime]:
        return MappingProxyType(dict(self._frontiers))

    async def capture_frontiers(self, timeout_seconds: float) -> None:
        required = {binding.requirement.stream_key for binding in self._bindings.values()}
        if set(self._frontiers) != required:
            try:
                async with asyncio.timeout(timeout_seconds):
                    await self._frontier_signal.wait()
            except TimeoutError:
                raise SourceUnavailable("source_frontier_timeout") from None
        if set(self._frontiers) != required:
            if self._failure is not None:
                raise self._failure
            raise SourceUnavailable("source_websocket_closed_before_frontier")

    async def events(self) -> AsyncIterator[tuple[str, MarketRecord]]:
        if self._events_started:
            raise SourceContractError("live_events_already_consumed")
        self._events_started = True
        while True:
            item = await self._queue.get()
            if isinstance(item, _StreamEnd):
                if item.failure is not None:
                    raise item.failure
                return
            yield item

    async def wait_closed(self) -> None:
        if self._closed:
            return
        try:
            await self._receive_task
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                with suppress(Exception):
                    await self.aclose()
                raise
        failure = self._failure
        try:
            await self.aclose()
        except SourceUnavailable:
            if failure is None:
                raise
        if failure is not None:
            raise failure

    async def aclose(self) -> None:
        async with self._close_lock:
            if self._closed:
                return
            self._receive_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._receive_task
            try:
                await self._connection.close()
                await self._connection.wait_closed()
            except asyncio.CancelledError:
                raise
            except Exception:
                raise SourceUnavailable("source_websocket_close_error") from None
            self._closed = True

    async def _receive_loop(self) -> None:
        required = {binding.requirement.stream_key for binding in self._bindings.values()}
        try:
            while True:
                routed = await self._receive_event()
                stream_key, record = routed
                self._frontiers.setdefault(stream_key, _record_time(record))
                if set(self._frontiers) == required:
                    self._frontier_signal.set()
                self._queue.put_nowait(routed)
        except asyncio.CancelledError:
            raise
        except StopAsyncIteration:
            self._failure = SourceUnavailable("source_websocket_closed")
        except asyncio.QueueFull:
            self._failure = SourceUnavailable("source_live_buffer_overflow")
        except (SourceContractError, SourceUnavailable) as exc:
            self._failure = exc
        except Exception:
            self._failure = SourceUnavailable("source_websocket_receive_error")
        finally:
            self._frontier_signal.set()
            self._publish_end()

    def _publish_end(self) -> None:
        end = _StreamEnd(self._failure)
        try:
            self._queue.put_nowait(end)
        except asyncio.QueueFull:
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            self._queue.put_nowait(end)

    async def _receive_event(self) -> tuple[str, MarketRecord]:
        try:
            frame = await self._connection.recv()
        except asyncio.CancelledError:
            raise
        except StopAsyncIteration:
            raise
        except Exception as exc:
            raise SourceUnavailable("source_websocket_receive_error") from exc

        source = _decode_combined_frame(frame)
        native_name = source["stream"]
        data = source["data"]
        if not isinstance(native_name, str) or not isinstance(data, Mapping):
            raise SourceContractError("source_contract_error")
        try:
            binding = self._bindings[native_name]
        except KeyError:
            raise SourceContractError("source_contract_error") from None
        if data.get("s") != binding.symbol.upper():
            raise SourceContractError("source_contract_error")

        received_time = require_utc(self._clock())
        if binding.feed_type is FeedType.AGG_TRADE:
            if data.get("e") != "aggTrade":
                raise SourceContractError("source_contract_error")
            record: MarketRecord = normalize_agg_trade(
                decode_ws_agg_trade(data),
                binding.instrument_id,
                "websocket",
                received_time,
                timestamp_unit="milliseconds",
            )
        elif binding.feed_type is FeedType.CANDLE:
            kline = data.get("k")
            if data.get("e") != "kline" or not isinstance(kline, Mapping):
                raise SourceContractError("source_contract_error")
            if kline.get("i") != _kline_interval(self._candle_interval_seconds):
                raise SourceContractError("source_contract_error")
            record = normalize_candle(
                decode_ws_kline(data),
                binding.instrument_id,
                self._candle_interval_seconds,
                "exchange_ws",
                received_time,
                timestamp_unit="milliseconds",
            )
        else:
            raise SourceContractError("unsupported_live_feed")
        return binding.requirement.stream_key, record


@dataclass(frozen=True, slots=True)
class _StreamEnd:
    failure: SourceContractError | SourceUnavailable | None


@asynccontextmanager
async def live_session(
    client: BinanceLiveClient,
    bindings: Sequence[StreamBinding],
) -> AsyncIterator[BinanceLiveSession]:
    session = await client.connect(tuple(bindings))
    try:
        expected = {item.requirement.stream_key for item in bindings}
        if set(session.frontiers) != expected:
            raise SourceContractError("live_frontier_incomplete")
        yield session
    finally:
        await session.aclose()


def _decode_combined_frame(frame: str | bytes) -> Mapping[str, object]:
    if not isinstance(frame, (str, bytes)):
        raise SourceContractError("source_contract_error")
    try:
        decoded = json.loads(frame)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise SourceContractError("source_contract_error") from None
    if not isinstance(decoded, Mapping) or set(decoded) != {"stream", "data"}:
        raise SourceContractError("source_contract_error")
    return decoded


def _record_time(record: MarketRecord) -> datetime:
    if isinstance(record, AggTrade):
        return record.event_time
    if isinstance(record, Candle):
        return record.open_time
    raise SourceContractError("source_contract_error")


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


def _kline_interval(interval_seconds: int) -> str:
    if isinstance(interval_seconds, bool):
        raise SourceContractError("unsupported_interval")
    try:
        return _KLINE_INTERVALS[interval_seconds]
    except KeyError:
        raise SourceContractError("unsupported_interval") from None
