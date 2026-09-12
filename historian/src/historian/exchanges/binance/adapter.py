"""Binance adapter capabilities and provider expansion."""

from types import MappingProxyType

from historian.domain.market import FeedType, MarketType
from historian.exchanges.base import MarketCapabilities, build_stream_key
from historian.exchanges.errors import ProviderConfigError
from historian.runtime.models import ProviderSpec, RedactedCredentials, StreamRequirement
from historian.runtime.providers import ProviderRegistry, ProviderRuntime

BINANCE_CAPABILITIES = MappingProxyType(
    {
        MarketType.SPOT: MarketCapabilities(
            live=frozenset({FeedType.AGG_TRADE, FeedType.CANDLE}),
            recent_backfill=frozenset({FeedType.AGG_TRADE, FeedType.CANDLE}),
            archive=frozenset({FeedType.AGG_TRADE, FeedType.CANDLE}),
            metadata=True,
        ),
        MarketType.USD_M_PERPETUAL: MarketCapabilities(
            live=frozenset(FeedType),
            recent_backfill=frozenset(FeedType),
            archive=frozenset({FeedType.AGG_TRADE, FeedType.CANDLE}),
            metadata=True,
        ),
    }
)


class BinanceAdapter:
    name = "binance"

    @staticmethod
    def capabilities(market_type: MarketType) -> MarketCapabilities:
        try:
            return BINANCE_CAPABILITIES[market_type]
        except KeyError:
            raise ProviderConfigError("unsupported_market") from None

    def expand_requirements(self, spec: ProviderSpec) -> tuple[StreamRequirement, ...]:
        requirements: list[StreamRequirement] = []
        stream_keys: set[str] = set()
        for market in spec.markets:
            try:
                market_type = MarketType(market.type)
            except ValueError:
                raise ProviderConfigError("unsupported_market") from None
            capabilities = self.capabilities(market_type)
            for symbol in market.symbols:
                for feed_name, feed in market.feeds.items():
                    if not feed.enabled:
                        continue
                    try:
                        feed_type = FeedType(feed_name)
                    except ValueError:
                        raise ProviderConfigError("unsupported_feed") from None
                    if feed_type not in capabilities.live:
                        code = (
                            "unsupported_required_live_feed"
                            if spec.required_for_ready and feed.required_for_ready
                            else "unsupported_feed"
                        )
                        raise ProviderConfigError(code)
                    if feed.max_lag_seconds is None:
                        raise ProviderConfigError("max_lag_seconds_required")
                    stream_key = build_stream_key(spec.id, market_type, symbol, feed_type)
                    if stream_key in stream_keys:
                        raise ProviderConfigError("duplicate_stream_key")
                    stream_keys.add(stream_key)
                    requirements.append(
                        StreamRequirement(
                            stream_key=stream_key,
                            provider_id=spec.id,
                            required_for_ready=(
                                spec.required_for_ready and feed.required_for_ready
                            ),
                            max_lag_seconds=feed.max_lag_seconds,
                            disconnect_grace_seconds=spec.disconnect_grace_seconds,
                        )
                    )
        return tuple(sorted(requirements, key=lambda item: item.stream_key))

    def build_runtime(
        self, spec: ProviderSpec, credentials: RedactedCredentials
    ) -> ProviderRuntime:
        raise ProviderConfigError("binance_runtime_not_implemented")


def register_binance(registry: ProviderRegistry, adapter: BinanceAdapter) -> None:
    registry.register(adapter.name, adapter.build_runtime)
