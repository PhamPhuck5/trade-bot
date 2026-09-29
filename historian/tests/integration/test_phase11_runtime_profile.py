from pathlib import Path

from historian.app import create_app
from historian.config import Settings
from historian.db.pool import Database
from historian.domain.lifecycle import RuntimeProfile
from historian.runtime.policy import RuntimePolicy
from historian.runtime.providers import ProviderRegistry, load_provider_configuration
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.trade_runtime import Phase6TradeRuntime


def settings(profile: RuntimeProfile) -> Settings:
    return Settings(
        database_url="postgresql://unused",
        api_key="unused",
        provider_config_path=Path("unused"),
        mcp_allowed_hosts=("localhost",),
        runtime_profile=profile,
    )


def runtime(profile: RuntimeProfile) -> Phase6TradeRuntime:
    configuration = load_provider_configuration(
        Path(__file__).parents[2] / "providers.example.json"
    )
    return Phase6TradeRuntime(
        Database("postgresql://unused", min_size=1, max_size=1, command_timeout=1),
        configuration,
        settings(profile),
        ReadinessRegistry(recovery_stable_seconds=0),
    )


def test_training_runtime_keeps_archives_but_omits_live_raw_trade_and_retention() -> None:
    actual = runtime(RuntimeProfile.TRAINING_V1)

    providers = actual.provider_registry().build_all(
        actual.configuration.providers,
        actual.configuration.credentials,
    )
    assert all(
        not requirement.stream_key.endswith(":agg_trade")
        for provider in providers
        for requirement in provider.requirements
    )
    assert actual._archive_data_types() == ("aggTrades", "klines")
    assert {name for name, _, _ in actual.background_jobs()} == {
        "archive-plan",
        "archive",
        "reconciliation",
        "statistics-eol",
        "data-health",
        "metadata",
    }


def test_normal_runtime_keeps_live_raw_trade_and_retention() -> None:
    actual = runtime(RuntimeProfile.NORMAL)

    providers = actual.provider_registry().build_all(
        actual.configuration.providers,
        actual.configuration.credentials,
    )
    assert any(
        requirement.stream_key.endswith(":agg_trade")
        for provider in providers
        for requirement in provider.requirements
    )
    assert "raw-retention" in {name for name, _, _ in actual.background_jobs()}


def test_application_exposes_resolved_runtime_policy() -> None:
    app = create_app(
        settings=settings(RuntimeProfile.TRAINING_V1),
        provider_registry=ProviderRegistry(),
        background_jobs_factory=lambda *_args: (),
    )

    assert app.state.runtime_policy == RuntimePolicy.for_profile(RuntimeProfile.TRAINING_V1)
