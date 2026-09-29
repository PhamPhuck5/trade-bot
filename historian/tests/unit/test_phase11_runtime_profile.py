from historian.domain.lifecycle import RuntimeProfile
from historian.domain.market import FeedType
from historian.exchanges.binance.adapter import BinanceAdapter
from historian.runtime.models import (
    FeedSpec,
    MarketSpec,
    ProviderSpec,
    RedactedCredentials,
)
from historian.runtime.policy import RuntimePolicy, project_live_provider_configuration
from historian.runtime.providers import ProviderConfiguration


def provider_configuration() -> ProviderConfiguration:
    feeds = {
        FeedType.AGG_TRADE.value: FeedSpec(True, True, 30, None),
        FeedType.CANDLE.value: FeedSpec(True, True, 150, None),
        FeedType.FUNDING.value: FeedSpec(True, False, 32_400, 300),
        FeedType.OPEN_INTEREST.value: FeedSpec(True, False, 180, 60),
    }
    provider = ProviderSpec(
        id="binance_primary",
        adapter="binance",
        enabled=True,
        required_for_ready=True,
        environment="production",
        markets=(MarketSpec("usd_m_perpetual", ("BTCUSDT",), feeds),),
        disconnect_grace_seconds=30,
        credential_env={},
    )
    return ProviderConfiguration(
        providers=(provider,),
        credentials={provider.id: RedactedCredentials({})},
    )


def test_training_policy_disables_only_live_raw_trade_ownership() -> None:
    policy = RuntimePolicy.for_profile(RuntimeProfile.TRAINING_V1)

    assert not policy.collect_live_agg_trade
    assert not policy.run_raw_trade_retention
    assert policy.process_agg_trade_archive
    assert policy.collect_candles
    assert policy.collect_funding
    assert policy.collect_open_interest


def test_normal_policy_preserves_all_existing_runtime_ownership() -> None:
    policy = RuntimePolicy.for_profile(RuntimeProfile.NORMAL)

    assert policy.collect_live_agg_trade
    assert policy.run_raw_trade_retention
    assert policy.process_agg_trade_archive
    assert policy.collect_candles
    assert policy.collect_funding
    assert policy.collect_open_interest


def test_training_projection_removes_only_agg_trade_from_live_requirements() -> None:
    original = provider_configuration()

    projected = project_live_provider_configuration(
        original,
        RuntimePolicy.for_profile(RuntimeProfile.TRAINING_V1),
    )

    requirements = BinanceAdapter().expand_requirements(projected.providers[0])
    assert {requirement.stream_key.rsplit(":", 1)[-1] for requirement in requirements} == {
        "candle",
        "funding",
        "open_interest",
    }
    original_feeds = original.providers[0].markets[0].feeds
    assert all(original_feeds[name].enabled for name in original_feeds)
    assert projected.credentials is original.credentials
