"""Polling source for sparse Binance USD-M market records."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType

from historian.domain.market import FeedType, MarketRecord, MarketType
from historian.exchanges.binance.normalize import (
    normalize_funding,
    normalize_open_interest,
    require_utc,
)
from historian.exchanges.binance.rest import BinanceRestClient
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.ingestion.base import StreamBinding

Clock = Callable[[], datetime]
Sleeper = Callable[[float], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class PollFrontier:
    source_time: datetime
    latest_event_time: datetime | None


@dataclass(frozen=True, slots=True)
class SuccessfulQuery:
    query_frontier: datetime


class BinancePollingSource:
    def __init__(
        self,
        clients: Mapping[MarketType, BinanceRestClient],
        *,
        clock: Clock,
        sleeper: Sleeper = asyncio.sleep,
    ) -> None:
        self._clients = MappingProxyType(dict(clients))
        self._clock = clock
        self._sleeper = sleeper
        self._funding_seen: dict[str, datetime] = {}

    async def capture_frontier(self, binding: StreamBinding) -> PollFrontier:
        client = self._client(binding)
        source_time = await client.fetch_server_time()
        if binding.feed_type is FeedType.OPEN_INTEREST:
            oi_payload = await client.fetch_current_open_interest(
                symbol=binding.symbol.replace("/", "")
            )
            record = normalize_open_interest(
                oi_payload,
                binding.instrument_id,
                60,
                "current_poll",
                require_utc(self._clock()),
            )
            return PollFrontier(source_time, record.sample_time)
        if binding.feed_type is FeedType.FUNDING:
            latest = None
            start = source_time - timedelta(days=1)
            async for funding_payload in client.iter_funding_payloads(
                symbol=binding.symbol.replace("/", ""), start=start, end=source_time
            ):
                latest = normalize_funding(
                    funding_payload,
                    binding.instrument_id,
                    "funding_rate_rest",
                    require_utc(self._clock()),
                ).funding_time
            return PollFrontier(source_time, latest)
        raise SourceContractError("unsupported_polling_feed")

    async def events(
        self, binding: StreamBinding, poll_seconds: int
    ) -> AsyncIterator[MarketRecord | SuccessfulQuery]:
        if isinstance(poll_seconds, bool) or poll_seconds <= 0:
            raise SourceContractError("invalid_poll_seconds")
        client = self._client(binding)
        while True:
            try:
                if binding.feed_type is FeedType.OPEN_INTEREST:
                    oi_payload = await client.fetch_current_open_interest(
                        symbol=binding.symbol.replace("/", "")
                    )
                    yield normalize_open_interest(
                        oi_payload,
                        binding.instrument_id,
                        60,
                        "current_poll",
                        require_utc(self._clock()),
                    )
                elif binding.feed_type is FeedType.FUNDING:
                    now = require_utc(self._clock())
                    key = binding.requirement.stream_key
                    last_seen = self._funding_seen.get(key)
                    start = last_seen if last_seen is not None else now - timedelta(days=1)
                    async for funding_payload in client.iter_funding_payloads(
                        symbol=binding.symbol.replace("/", ""),
                        start=start,
                        end=now + timedelta(microseconds=1),
                    ):
                        record = normalize_funding(
                            funding_payload,
                            binding.instrument_id,
                            "funding_rate_rest",
                            require_utc(self._clock()),
                        )
                        if last_seen is None or record.funding_time > last_seen:
                            self._funding_seen[key] = record.funding_time
                            last_seen = record.funding_time
                            yield record
                    yield SuccessfulQuery(now)
                else:
                    raise SourceContractError("unsupported_polling_feed")
            except asyncio.CancelledError:
                raise
            except SourceUnavailable:
                pass
            await self._sleeper(float(poll_seconds))

    def _client(self, binding: StreamBinding) -> BinanceRestClient:
        if binding.market_type is not MarketType.USD_M_PERPETUAL:
            raise SourceContractError("unsupported_polling_market")
        try:
            client = self._clients[binding.market_type]
        except KeyError:
            raise SourceContractError("unsupported_market") from None
        if client.market_type is not binding.market_type:
            raise SourceContractError("source_client_market_mismatch")
        return client
