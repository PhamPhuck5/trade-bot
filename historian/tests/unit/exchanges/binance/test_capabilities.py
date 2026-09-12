import pytest

from historian.domain.market import FeedType, MarketType
from historian.exchanges.base import build_stream_key
from historian.exchanges.binance.adapter import BinanceAdapter, register_binance
from historian.exchanges.errors import ProviderConfigError as CanonicalProviderConfigError
from historian.ingestion.base import FeedPipelineRegistry
from historian.runtime.models import (
    FeedSpec,
    MarketSpec,
    ProviderSpec,
    RedactedCredentials,
)
from historian.runtime.providers import ProviderConfigError, ProviderRegistry


@pytest.mark.parametrize(
    ("market", "feed", "live", "recent", "archive"),
    [
        (MarketType.SPOT, FeedType.AGG_TRADE, True, True, True),
        (MarketType.SPOT, FeedType.CANDLE, True, True, True),
        (MarketType.USD_M_PERPETUAL, FeedType.FUNDING, True, True, False),
        (MarketType.USD_M_PERPETUAL, FeedType.OPEN_INTEREST, True, True, False),
    ],
)
def test_binance_capability_matrix(
    market: MarketType,
    feed: FeedType,
    live: bool,
    recent: bool,
    archive: bool,
) -> None:
    caps = BinanceAdapter.capabilities(market)

    assert (feed in caps.live, feed in caps.recent_backfill, feed in caps.archive) == (
        live,
        recent,
        archive,
    )


@pytest.mark.parametrize("market", list(MarketType))
def test_binance_supports_metadata_for_each_market(market: MarketType) -> None:
    assert BinanceAdapter.capabilities(market).metadata is True


def feed(
    *,
    enabled: bool = True,
    required_for_ready: bool = True,
    max_lag_seconds: int | None = 30,
) -> FeedSpec:
    return FeedSpec(
        enabled=enabled,
        required_for_ready=required_for_ready,
        max_lag_seconds=max_lag_seconds,
        poll_seconds=None,
    )


def provider(
    *,
    required_for_ready: bool = True,
    markets: tuple[MarketSpec, ...] | None = None,
) -> ProviderSpec:
    return ProviderSpec(
        id="binance_primary",
        adapter="binance",
        enabled=True,
        required_for_ready=required_for_ready,
        environment="test",
        markets=markets
        or (
            MarketSpec(
                type="spot",
                symbols=("ethusdt", "BTCUSDT"),
                feeds={
                    "candle": feed(required_for_ready=False, max_lag_seconds=90),
                    "agg_trade": feed(),
                    "funding": feed(enabled=False),
                },
            ),
        ),
        disconnect_grace_seconds=45,
        credential_env={},
    )


def test_stream_key_is_canonical() -> None:
    assert (
        build_stream_key("binance_primary", MarketType.USD_M_PERPETUAL, "btcusdt", FeedType.CANDLE)
        == "binance_primary:usd_m_perpetual:BTCUSDT:candle"
    )


def test_expansion_is_sorted_omits_disabled_feeds_and_combines_readiness() -> None:
    requirements = BinanceAdapter().expand_requirements(provider())

    assert [item.stream_key for item in requirements] == [
        "binance_primary:spot:BTCUSDT:agg_trade",
        "binance_primary:spot:BTCUSDT:candle",
        "binance_primary:spot:ETHUSDT:agg_trade",
        "binance_primary:spot:ETHUSDT:candle",
    ]
    assert [item.required_for_ready for item in requirements] == [True, False, True, False]
    assert [item.max_lag_seconds for item in requirements] == [30, 90, 30, 90]
    assert {item.disconnect_grace_seconds for item in requirements} == {45}

    optional_provider = provider(required_for_ready=False)
    assert not any(
        item.required_for_ready for item in BinanceAdapter().expand_requirements(optional_provider)
    )


def test_expansion_rejects_duplicate_stream_keys() -> None:
    market = MarketSpec(
        type="spot",
        symbols=("BTCUSDT", "btcusdt"),
        feeds={"agg_trade": feed()},
    )

    with pytest.raises(ProviderConfigError, match="duplicate_stream_key"):
        BinanceAdapter().expand_requirements(provider(markets=(market,)))


@pytest.mark.parametrize(
    ("market", "expected_code"),
    [
        (
            MarketSpec("unsupported", ("BTCUSDT",), {"agg_trade": feed()}),
            "unsupported_market",
        ),
        (
            MarketSpec("spot", ("BTCUSDT",), {"unknown": feed()}),
            "unsupported_feed",
        ),
        (
            MarketSpec("spot", ("BTCUSDT",), {"funding": feed()}),
            "unsupported_required_live_feed",
        ),
        (
            MarketSpec(
                "spot",
                ("BTCUSDT",),
                {"funding": feed(required_for_ready=False)},
            ),
            "unsupported_feed",
        ),
    ],
)
def test_expansion_rejects_unsupported_enabled_streams(
    market: MarketSpec, expected_code: str
) -> None:
    with pytest.raises(ProviderConfigError, match=expected_code):
        BinanceAdapter().expand_requirements(provider(markets=(market,)))


def test_provider_config_error_is_the_canonical_exchange_error() -> None:
    assert ProviderConfigError is CanonicalProviderConfigError


class StubPipeline:
    def __init__(self, feed_type: FeedType) -> None:
        self._feed_type = feed_type

    @property
    def feed_type(self) -> FeedType:
        return self._feed_type


def test_feed_pipeline_registry_rejects_duplicate_and_missing_handlers() -> None:
    registry = FeedPipelineRegistry()
    pipeline = StubPipeline(FeedType.AGG_TRADE)
    registry.register(pipeline)

    assert registry.require(FeedType.AGG_TRADE) is pipeline
    with pytest.raises(ProviderConfigError, match="duplicate_feed_pipeline"):
        registry.register(StubPipeline(FeedType.AGG_TRADE))
    with pytest.raises(ProviderConfigError, match="feed_pipeline_not_registered"):
        registry.require(FeedType.CANDLE)


class StubBinanceAdapter(BinanceAdapter):
    def build_runtime(self, spec: ProviderSpec, credentials: RedactedCredentials) -> object:
        return (spec, credentials)


def test_register_binance_composes_provider_factory_once() -> None:
    registry = ProviderRegistry()
    adapter = StubBinanceAdapter()
    register_binance(registry, adapter)
    spec = provider()
    credentials = RedactedCredentials({})

    assert registry.build_all((spec,), {spec.id: credentials}) == ((spec, credentials),)
    with pytest.raises(ProviderConfigError, match="duplicate_provider_adapter"):
        register_binance(registry, adapter)
