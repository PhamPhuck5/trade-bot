from pathlib import Path

from historian.config import Settings
from historian.db.pool import Database
from historian.domain.market import FeedType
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
