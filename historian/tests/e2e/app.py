"""Compose-only app factory built through the production dependency hooks."""

from __future__ import annotations

import json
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
from historian.domain.statistics import (
    DurationCode,
    TradeCoverage,
    TradeNamespaceWrite,
    bucket_for,
)
from historian.ingestion.tasks.statistics import NAMESPACES, MarketStatisticsCoordinator
from historian.ingestion.tasks.trades import TradeMinuteFinalizer
from historian.repositories.gaps import GapRepository
from historian.repositories.instruments import MetadataRepository
from historian.runtime.models import ProviderSpec, RedactedCredentials
from historian.runtime.providers import ProviderConfiguration, ProviderRegistry
from historian.runtime.trade_runtime import Phase6TradeRuntime
from historian.statistics.trades import reduce_trades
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
                gaps=GapRepository(database),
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
            coordinator = MarketStatisticsCoordinator(
                database,
                services.statistics,
                bootstrap_start=_START,
                enabled_feeds={
                    (
                        spec.id,
                        MarketType.USD_M_PERPETUAL,
                        "BTCUSDT",
                    ): frozenset(
                        {
                            FeedType.AGG_TRADE,
                            FeedType.CANDLE,
                            FeedType.FUNDING,
                            FeedType.OPEN_INTEREST,
                        }
                    )
                },
            )
            finalizer = TradeMinuteFinalizer(
                trade_repository=services.trades,
                statistics_repository=services.statistics,
                required_namespaces=NAMESPACES,
            )

            async def reconcile() -> int:
                instant = harness.state.clock.now()
                changed = await finalizer.run_once(instant)
                bindings = await runtime.resolve_bindings()
                trade_binding = next(
                    item for item in bindings if item.feed_type is FeedType.AGG_TRADE
                )
                minute = bucket_for(DurationCode.PT1M, _START)
                trades = await services.trades.read_range(
                    trade_binding.instrument_id,
                    minute.start,
                    minute.end,
                )
                verified = TradeNamespaceWrite(
                    trade_binding.instrument_id,
                    minute,
                    1,
                    minute.end,
                    reduce_trades(trades),
                    TradeCoverage(
                        state="verified",
                        terminal=True,
                        complete=True,
                        source="binance_archive",
                        source_checksum="a" * 64,
                        archive_import_ids=(),
                        first_event_time=trades[0].event_time if trades else None,
                        last_event_time=trades[-1].event_time if trades else None,
                        known_gap_ids=(),
                    ),
                )
                async with database.acquire() as connection, connection.transaction():
                    await services.statistics.replace_trades_namespace(
                        connection,
                        verified,
                        required_namespaces=NAMESPACES,
                    )
                for binding in bindings:
                    if binding.feed_type is not FeedType.AGG_TRADE:
                        changed += await coordinator.recompute_dirty_stream(
                            binding.requirement.stream_key,
                            instant,
                        )
                return changed

            harness.bind_reconciler(reconcile)
            return runtime

        registry.register("e2e", build)
        return registry

    @asynccontextmanager
    async def seed_metadata() -> AsyncIterator[object]:
        database = database_holder["database"]
        await MetadataRepository(database).apply(_instrument(), harness.state.clock.now())
        async with database.acquire() as connection:
            await connection.execute(
                "CREATE TABLE IF NOT EXISTS e2e_shutdown_evidence("
                "pending_tasks integer NOT NULL,recorded_at timestamptz NOT NULL)"
            )
        try:
            yield None
        finally:
            supervisor = getattr(app.state, "supervisor", None)
            pending = getattr(supervisor, "pending_count", -1)
            async with database.acquire() as connection:
                await connection.execute(
                    "INSERT INTO e2e_shutdown_evidence(pending_tasks,recorded_at) "
                    "VALUES($1,clock_timestamp())",
                    pending,
                )

    app = create_production_app(
        settings=settings,
        provider_composition=compose,
        runtime_contexts=(seed_metadata,),
        background_jobs_factory=lambda _database, _configuration, _health: (),
        runtime_clock=harness.state.clock.now,
    )

    async def resource_snapshot() -> dict[str, int]:
        arrow_rows = 0
        part_rows = 0
        for manifest_path in settings.export_dir.glob("*/manifest.json"):
            document = json.loads(manifest_path.read_text(encoding="utf-8"))
            for artifact in document.get("artifacts", ()):
                rows = artifact.get("row_count", 0)
                if isinstance(rows, int) and not isinstance(rows, bool):
                    arrow_rows = max(arrow_rows, min(rows, settings.export_arrow_batch_rows))
                    part_rows = max(part_rows, rows)
        supervisor = getattr(app.state, "supervisor", None)
        pending = getattr(supervisor, "pending_count", 0)
        database = getattr(app.state, "database", None)
        pool = getattr(database, "_pool", None)
        checked_out = 0 if pool is None else pool.get_size() - pool.get_idle_size()
        return {
            "arrow_batch_rows": arrow_rows,
            "parquet_part_rows": part_rows,
            "db_pool_checked_out": checked_out,
            "supervisor_pending_tasks": pending,
        }

    harness.bind_resource_snapshot(resource_snapshot)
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
