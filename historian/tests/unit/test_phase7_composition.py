from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path

import pytest

from historian.config import Settings
from historian.db.pool import Database
from historian.domain.market import FeedType, MarketType
from historian.ingestion.tasks.candles import CandlePipeline
from historian.ingestion.tasks.funding import FundingPipeline
from historian.ingestion.tasks.open_interest import OpenInterestPipeline
from historian.ingestion.tasks.trades import TradeCollector
from historian.runtime.providers import load_provider_configuration
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.trade_runtime import Phase6TradeRuntime


def test_phase7_runtime_registers_real_pipelines_once_and_polling_requirements() -> None:
    configuration = load_provider_configuration(Path(__file__).parents[2] / "providers.phase7.json")
    settings = Settings(
        database_url="postgresql://unused",
        api_key="unused",
        provider_config_path=Path("unused"),
        mcp_allowed_hosts=("localhost",),
    )
    runtime = Phase6TradeRuntime(
        Database("postgresql://unused", min_size=1, max_size=1, command_timeout=1),
        configuration,
        settings,
        ReadinessRegistry(recovery_stable_seconds=0),
    )

    assert isinstance(runtime.pipelines.require(FeedType.AGG_TRADE), TradeCollector)
    assert isinstance(runtime.pipelines.require(FeedType.CANDLE), CandlePipeline)
    assert isinstance(runtime.pipelines.require(FeedType.FUNDING), FundingPipeline)
    assert isinstance(runtime.pipelines.require(FeedType.OPEN_INTEREST), OpenInterestPipeline)

    provider = runtime.provider_registry().build_all(
        configuration.providers, configuration.credentials
    )[0]
    funding = tuple(
        requirement
        for requirement in provider.requirements
        if requirement.stream_key.endswith(":funding")
    )
    assert funding and all(item.poll_seconds == 300 for item in funding)


@pytest.mark.asyncio
async def test_same_market_providers_keep_instrument_feed_scope_and_candle_only_instruments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configuration = load_provider_configuration(Path(__file__).parents[2] / "providers.phase7.json")
    original = configuration.providers[0]
    spot = original.markets[0]
    trade = replace(
        original,
        id="trade_provider",
        markets=(
            replace(spot, symbols=("BTCUSDT",), feeds={"agg_trade": spot.feeds["agg_trade"]}),
        ),
    )
    candle = replace(
        original,
        id="candle_provider",
        markets=(
            replace(spot, symbols=("BTCUSDT", "ETHUSDT"), feeds={"candle": spot.feeds["candle"]}),
        ),
    )
    configuration = replace(
        configuration,
        providers=(trade, candle),
        credentials={
            trade.id: configuration.credentials[original.id],
            candle.id: configuration.credentials[original.id],
        },
    )
    settings = Settings(
        database_url="postgresql://unused",
        api_key="unused",
        provider_config_path=Path("unused"),
        mcp_allowed_hosts=("localhost",),
    )
    runtime = Phase6TradeRuntime(
        Database("postgresql://unused", min_size=1, max_size=1, command_timeout=1),
        configuration,
        settings,
        ReadinessRegistry(recovery_stable_seconds=0),
    )
    assert runtime.coordinator.enabled_for_instrument(
        MarketType.SPOT, "BTCUSDT", "trade_provider"
    ) == frozenset({FeedType.AGG_TRADE})
    assert runtime.coordinator.enabled_for_instrument(
        MarketType.SPOT, "ETHUSDT", "candle_provider"
    ) == frozenset({FeedType.CANDLE})
    assert runtime.coordinator.enabled_for_instrument(
        MarketType.SPOT, "BTCUSDT", "candle_provider"
    ) == frozenset({FeedType.CANDLE})

    async def load_cached(provider_id: str) -> tuple[object, ...]:
        return ()

    async def resolve(provider_id: str, market: MarketType, symbol: str) -> int:
        return {"BTCUSDT": 1, "ETHUSDT": 2}[symbol]

    class Connection:
        async def fetch(self, query: str, ids: list[int]) -> list[dict[str, object]]:
            return [
                {"id": item, "market_type": "spot", "exchange_symbol": symbol, "onboard_time": None}
                for item, symbol in ((1, "BTCUSDT"), (2, "ETHUSDT"))
                if item in ids
            ]

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield Connection()

    runtime.metadata.load_cached = load_cached  # type: ignore[method-assign]
    runtime.metadata.resolve_instrument_id = resolve  # type: ignore[method-assign]
    runtime.database = Pool()  # type: ignore[assignment]
    assert [item["id"] for item in await runtime._instruments()] == [1, 2]

    planned: list[tuple[int, str]] = []

    class Planner:
        async def plan(self, request):
            planned.append((request.instrument_id, request.data_type))
            return ()

    class Rebuilder:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        async def run_once(self, at: object) -> int:
            return 0

    @asynccontextmanager
    async def resources():
        planner = Planner()
        yield {"aggTrades": planner, "klines": planner}, None, None

    monkeypatch.setattr("historian.runtime.trade_runtime.RetentionExpansionRebuilder", Rebuilder)
    runtime.archive_resources = resources  # type: ignore[method-assign]
    await runtime.plan_archives()
    assert (2, "klines") in planned
    assert (2, "aggTrades") not in planned


@pytest.mark.asyncio
async def test_candle_only_archive_planning_runs_retention_expansion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configuration = load_provider_configuration(Path(__file__).parents[2] / "providers.phase7.json")
    original = configuration.providers[0]
    spot = original.markets[0]
    configuration = replace(
        configuration,
        providers=(
            replace(original, markets=(replace(spot, feeds={"candle": spot.feeds["candle"]}),)),
        ),
    )
    runtime = Phase6TradeRuntime(
        Database("postgresql://unused", min_size=1, max_size=1, command_timeout=1),
        configuration,
        Settings(
            database_url="postgresql://unused",
            api_key="unused",
            provider_config_path=Path("unused"),
            mcp_allowed_hosts=("localhost",),
        ),
        ReadinessRegistry(recovery_stable_seconds=0),
    )
    planned: list[str] = []
    rebuilt: list[object] = []

    class Planner:
        async def plan(self, request):
            planned.append(request.data_type)
            return ()

    class Rebuilder:
        def __init__(self, *args: object, planner: object, **kwargs: object) -> None:
            rebuilt.append(planner)

        async def run_once(self, at: object) -> int:
            return 0

    async def instruments():
        return (
            {"id": 1, "market_type": "spot", "exchange_symbol": "BTCUSDT", "onboard_time": None},
        )

    @asynccontextmanager
    async def resources():
        yield {"klines": Planner()}, None, None

    monkeypatch.setattr("historian.runtime.trade_runtime.RetentionExpansionRebuilder", Rebuilder)
    runtime._instruments = instruments  # type: ignore[method-assign]
    runtime.archive_resources = resources  # type: ignore[method-assign]

    await runtime.plan_archives()

    assert planned and set(planned) == {"klines"}
    assert rebuilt == [None]
