from typing import Any

import pytest

from historian.domain.market import MarketType
from historian.runtime.models import RedactedCredentials
from historian.runtime.trade_runtime import live_factory


@pytest.mark.parametrize(
    ("market", "expected_url"),
    [
        (MarketType.USD_M_PERPETUAL, "wss://fstream.binance.com/market/stream"),
        (MarketType.SPOT, "wss://stream.binance.com:9443/stream"),
    ],
)
async def test_live_factory_routes_streams_to_active_binance_endpoint(
    monkeypatch: pytest.MonkeyPatch, market: MarketType, expected_url: str
) -> None:
    requested: list[str] = []

    async def capture_connection(url: str, **kwargs: Any) -> object:
        requested.append(url)
        return object()

    monkeypatch.setattr("historian.runtime.trade_runtime.connect", capture_connection)
    async with live_factory(market, RedactedCredentials({})) as client:
        await client._connector(("btcusdt@kline_1m", "ethusdt@kline_1m"))

    assert requested == [f"{expected_url}?streams=btcusdt@kline_1m/ethusdt@kline_1m"]
