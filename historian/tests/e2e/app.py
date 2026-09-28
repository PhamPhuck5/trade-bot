"""Compose-only app factory built through the production dependency hooks."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from fastapi import FastAPI

from historian.app import create_app as create_production_app
from historian.config import get_settings
from historian.db.pool import Database
from historian.domain.market import FeedType, InstrumentSnapshot, MarketType
from historian.repositories.instruments import MetadataRepository
from historian.runtime.models import ProviderSpec, RedactedCredentials
from historian.runtime.providers import ProviderConfiguration, ProviderRegistry
from historian.runtime.trade_runtime import Phase6TradeRuntime
from tests.e2e.control import create_control_router
from tests.e2e.fake_runtime import (
    DeterministicProviderRuntime,
    E2EHarness,
    FakeRuntimeControlState,
    FixtureArchiveSource,
    ManualClock,
)

_START = datetime(2026, 1, 1, tzinfo=UTC)


def create_app() -> FastAPI:
    settings = get_settings()
    token = os.environ.get("HISTORIAN_E2E_CONTROL_TOKEN", "")
    harness = E2EHarness(
        state=FakeRuntimeControlState(
            clock=ManualClock(_START),
            seed=0xA10,
            initially_connected=(os.environ.get("HISTORIAN_E2E_START_DISCONNECTED") != "1"),
        ),
        archive=FixtureArchiveSource(Path(__file__).with_name("fixtures") / "archive_records.json"),
    )
    database_holder: dict[str, Database] = {}

    def compose(database: Database, configuration: ProviderConfiguration) -> ProviderRegistry:
        database_holder["database"] = database
        metadata = MetadataRepository(database)
        services = Phase6TradeRuntime(database, configuration, settings, app.state.readiness)
        registry = ProviderRegistry()

        def build(
            spec: ProviderSpec, credentials: RedactedCredentials
        ) -> DeterministicProviderRuntime:
            del credentials
            runtime = DeterministicProviderRuntime(
                spec,
                state=harness.state,
                metadata=metadata,
                pipelines={
                    feed: services.pipelines.require(feed)
                    for feed in (
                        FeedType.AGG_TRADE,
                        FeedType.CANDLE,
                        FeedType.FUNDING,
                        FeedType.OPEN_INTEREST,
                    )
                },
            )
            harness.bind_runtime(runtime)
            return runtime

        registry.register("e2e", build)
        return registry

    @asynccontextmanager
    async def seed_metadata() -> AsyncIterator[object]:
        database = database_holder["database"]
        await MetadataRepository(database).apply(_instrument(), harness.state.clock.now())
        yield None

    app = create_production_app(
        settings=settings,
        provider_composition=compose,
        runtime_contexts=(seed_metadata,),
        background_jobs_factory=lambda _database, _configuration, _health: (),
        runtime_clock=harness.state.clock.now,
    )
    app.state.e2e_harness = harness
    app.include_router(create_control_router(harness, token))
    return app


def _instrument() -> InstrumentSnapshot:
    return InstrumentSnapshot(
        exchange="e2e_primary",
        market_type=MarketType.USD_M_PERPETUAL,
        symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        base_asset="BTC",
        quote_asset="USDT",
        margin_asset="USDT",
        contract_type="perpetual",
        contract_size=Decimal("1"),
        status="trading",
        price_precision=2,
        quantity_precision=3,
        tick_size=Decimal("0.10"),
        step_size=Decimal("0.001"),
        min_qty=Decimal("0.001"),
        max_qty=Decimal("1000"),
        min_notional=Decimal("5"),
        funding_interval_minutes=480,
        onboard_time=_START,
        delivery_time=None,
        metadata={"source": "deterministic-e2e"},
    )
