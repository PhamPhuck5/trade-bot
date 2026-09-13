from pathlib import Path
from typing import cast

from historian.app import create_binance_provider_composition
from historian.db.pool import Database
from historian.domain.market import FeedType
from historian.exchanges.binance.adapter import LiveFactory, RestFactory
from historian.ingestion.base import FeedPipelineRegistry
from historian.runtime.providers import load_provider_configuration


class StubPipeline:
    def __init__(self, feed_type: FeedType) -> None:
        self.feed_type = feed_type


def test_binance_composition_registers_runtime_with_database_owned_dependencies() -> None:
    database = Database(
        "postgresql://unused",
        min_size=1,
        max_size=1,
        command_timeout=1,
    )
    configuration = load_provider_configuration(
        Path(__file__).parents[2] / "providers.example.json"
    )
    pipeline_database: list[Database] = []

    def pipelines(current_database: Database) -> FeedPipelineRegistry:
        pipeline_database.append(current_database)
        registry = FeedPipelineRegistry()
        registry.register(StubPipeline(FeedType.AGG_TRADE))  # type: ignore[arg-type]
        registry.register(StubPipeline(FeedType.CANDLE))  # type: ignore[arg-type]
        return registry

    composition = create_binance_provider_composition(
        rest_factory=cast(RestFactory, object()),
        live_factory=cast(LiveFactory, object()),
        pipeline_registry_factory=pipelines,
    )

    registry = composition(database, configuration)
    runtimes = registry.build_all(configuration.providers, configuration.credentials)

    assert pipeline_database == [database]
    assert [runtime.provider_id for runtime in runtimes] == ["binance_primary"]
