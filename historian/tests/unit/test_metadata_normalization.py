from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from historian.domain.market import InstrumentSnapshot, MarketType
from historian.repositories.instruments import MetadataApplyResult, canonical_metadata_hash
from historian.runtime.models import FeedSpec, MarketSpec, ProviderSpec
from historian.services.metadata import MetadataService


def snapshot(**changes: object) -> InstrumentSnapshot:
    base = InstrumentSnapshot(
        exchange="binance",
        market_type=MarketType.SPOT,
        symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        base_asset="BTC",
        quote_asset="USDT",
        margin_asset=None,
        contract_type=None,
        contract_size=None,
        status="TRADING",
        price_precision=2,
        quantity_precision=5,
        tick_size=Decimal("0.10"),
        step_size=Decimal("0.00001"),
        min_qty=Decimal("0.00001"),
        max_qty=Decimal("9000"),
        min_notional=Decimal("5"),
        funding_interval_minutes=None,
        onboard_time=None,
        delivery_time=None,
        metadata={"filters": {"b": 2, "a": Decimal("1.00")}},
    )
    return replace(base, **changes)


def provider_spec(*symbols: str) -> ProviderSpec:
    return ProviderSpec(
        id="primary",
        adapter="binance",
        enabled=True,
        required_for_ready=True,
        environment="production",
        markets=(
            MarketSpec(
                MarketType.SPOT.value,
                symbols,
                {
                    "agg_trade": FeedSpec(
                        enabled=True,
                        required_for_ready=True,
                        max_lag_seconds=10,
                        poll_seconds=None,
                    )
                },
            ),
        ),
        disconnect_grace_seconds=10,
        credential_env={},
    )


def test_canonical_hash_is_independent_of_mapping_order_and_decimal_scale() -> None:
    first = snapshot(metadata={"filters": {"a": Decimal("1.00"), "b": 2}})
    second = snapshot(metadata={"filters": {"b": 2, "a": Decimal("1.0")}})

    assert canonical_metadata_hash(first) == canonical_metadata_hash(second)
    assert len(canonical_metadata_hash(first)) == 64


@pytest.mark.parametrize(
    "changes",
    [
        {"tick_size": Decimal("0.01")},
        {"step_size": Decimal("0.001")},
        {"price_precision": 3},
        {"quantity_precision": 6},
    ],
)
def test_canonical_hash_changes_when_a_trading_rule_changes(
    changes: dict[str, object],
) -> None:
    assert canonical_metadata_hash(snapshot()) != canonical_metadata_hash(snapshot(**changes))


class FakeMetadataRepository:
    def __init__(self, cached: tuple[InstrumentSnapshot, ...]) -> None:
        self.cached = cached
        self.applied: list[InstrumentSnapshot] = []

    async def load_current(self, exchange: str) -> tuple[InstrumentSnapshot, ...]:
        assert exchange == "binance"
        return self.cached

    async def apply(self, item: InstrumentSnapshot, observed_at: datetime) -> MetadataApplyResult:
        assert observed_at == datetime(2026, 1, 1, tzinfo=UTC)
        self.applied.append(item)
        return MetadataApplyResult(len(self.applied), True, "a" * 64)


class FakeMetadataSource:
    def __init__(self, snapshots: tuple[InstrumentSnapshot, ...]) -> None:
        self.snapshots = snapshots
        self.calls = 0

    async def fetch_instruments(self) -> tuple[InstrumentSnapshot, ...]:
        self.calls += 1
        return self.snapshots


@pytest.mark.asyncio
async def test_cached_load_performs_no_provider_io() -> None:
    cached = (snapshot(),)
    repository = FakeMetadataRepository(cached)
    source = FakeMetadataSource(())
    service = MetadataService(
        repository, {"primary": provider_spec("BTCUSDT")}, {"primary": source}
    )

    assert await service.load_cached("primary") == cached
    assert source.calls == 0


@pytest.mark.asyncio
async def test_refresh_applies_present_allowlist_and_reports_missing_as_degraded() -> None:
    repository = FakeMetadataRepository(())
    source = FakeMetadataSource((snapshot(), snapshot(exchange_symbol="UNCONFIGURED")))
    degraded: list[tuple[str, str]] = []

    async def report(provider_id: str, reason_code: str) -> None:
        degraded.append((provider_id, reason_code))

    service = MetadataService(
        repository,
        {"primary": provider_spec("BTCUSDT", "ETHUSDT")},
        {"primary": source},
        degraded=report,
    )

    results = await service.refresh_provider("primary", datetime(2026, 1, 1, tzinfo=UTC))

    assert len(results) == 1
    assert [item.exchange_symbol for item in repository.applied] == ["BTCUSDT"]
    assert degraded == [("primary", "metadata_allowlist_missing")]
    assert source.calls == 1
