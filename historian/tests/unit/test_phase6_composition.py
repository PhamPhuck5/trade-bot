from dataclasses import replace
from pathlib import Path

import pytest

from historian.config import Settings
from historian.db.pool import Database
from historian.domain.market import FeedType
from historian.exchanges.errors import ProviderConfigError
from historian.runtime.providers import load_provider_configuration
from historian.runtime.readiness import ReadinessRegistry


def test_default_trade_runtime_installs_real_hot_pipeline_and_owned_background_jobs() -> None:
    from historian.runtime.trade_runtime import Phase6TradeRuntime

    configuration = load_provider_configuration(
        Path(__file__).parents[2] / "providers.example.json"
    )
    spec = configuration.providers[0]
    configuration = replace(
        configuration,
        providers=(
            replace(
                spec,
                markets=tuple(
                    replace(market, feeds={"agg_trade": market.feeds["agg_trade"]})
                    for market in spec.markets
                ),
            ),
        ),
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
    providers = runtime.provider_registry().build_all(
        configuration.providers, configuration.credentials
    )
    assert len(providers) == 1
    assert len(providers[0].requirements) == 6
    assert runtime.pipelines.require(FeedType.AGG_TRADE).feed_type is FeedType.AGG_TRADE
    with pytest.raises(ProviderConfigError, match="feed_pipeline_not_registered"):
        runtime.pipelines.require(FeedType.CANDLE)
    assert {name for name, _, _ in runtime.background_jobs()} == {
        "archive-plan",
        "archive",
        "reconciliation",
        "raw-retention",
        "statistics-eol",
        "data-health",
        "metadata",
    }
