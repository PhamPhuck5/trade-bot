"""Versioned runtime ownership policies and live-provider projections."""

from __future__ import annotations

from dataclasses import dataclass, replace

from historian.domain.lifecycle import RuntimeProfile
from historian.domain.market import FeedType
from historian.runtime.providers import ProviderConfiguration


@dataclass(frozen=True, slots=True)
class RuntimePolicy:
    collect_live_agg_trade: bool
    run_raw_trade_retention: bool
    process_agg_trade_archive: bool
    collect_candles: bool
    collect_funding: bool
    collect_open_interest: bool

    @classmethod
    def for_profile(cls, profile: RuntimeProfile) -> RuntimePolicy:
        if profile is RuntimeProfile.TRAINING_V1:
            return cls(
                collect_live_agg_trade=False,
                run_raw_trade_retention=False,
                process_agg_trade_archive=True,
                collect_candles=True,
                collect_funding=True,
                collect_open_interest=True,
            )
        return cls(
            collect_live_agg_trade=True,
            run_raw_trade_retention=True,
            process_agg_trade_archive=True,
            collect_candles=True,
            collect_funding=True,
            collect_open_interest=True,
        )


def project_live_provider_configuration(
    configuration: ProviderConfiguration,
    policy: RuntimePolicy,
) -> ProviderConfiguration:
    """Disable policy-owned live feeds without changing archive/source configuration."""

    enabled_by_feed = {
        FeedType.AGG_TRADE.value: policy.collect_live_agg_trade,
        FeedType.CANDLE.value: policy.collect_candles,
        FeedType.FUNDING.value: policy.collect_funding,
        FeedType.OPEN_INTEREST.value: policy.collect_open_interest,
    }
    providers = tuple(
        replace(
            provider,
            markets=tuple(
                replace(
                    market,
                    feeds={
                        name: replace(
                            feed,
                            enabled=feed.enabled and enabled_by_feed.get(name, True),
                        )
                        for name, feed in market.feeds.items()
                    },
                )
                for market in provider.markets
            ),
        )
        for provider in configuration.providers
    )
    return ProviderConfiguration(providers, configuration.credentials, configuration.api_only)
