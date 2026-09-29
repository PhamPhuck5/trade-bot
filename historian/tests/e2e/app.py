"""Compose-only app factory built through the production dependency hooks."""

from __future__ import annotations

import asyncio
import hashlib
import os
import zipfile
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
from historian.domain.statistics import DurationCode, bucket_for
from historian.exchanges.binance.archive.catalog import ArchiveObject, ArchivePeriodKind
from historian.exchanges.binance.archive.download import VerifiedArchive
from historian.ingestion.tasks.archive import ArchiveWorker
from historian.ingestion.tasks.statistics import NAMESPACES, MarketStatisticsCoordinator
from historian.ingestion.tasks.trades import TradeMinuteFinalizer
from historian.repositories.archive_imports import ArchiveRegistration
from historian.repositories.gaps import GapRepository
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


class _FixtureArchiveDownloader:
    def __init__(self, verified: VerifiedArchive) -> None:
        self._verified = verified

    async def fetch_checksum(self, _archive: ArchiveObject) -> str:
        return self._verified.actual_sha256

    async def fetch(self, _archive: ArchiveObject, expected_sha256: str) -> VerifiedArchive:
        if expected_sha256 != self._verified.actual_sha256:
            raise ValueError("fixture_archive_checksum_mismatch")
        return self._verified

    async def discard(self, path: Path) -> None:
        await asyncio.to_thread(path.unlink, missing_ok=True)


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
                trades=services.trades,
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
                verified = await _write_fixture_trade_archive(settings.archive_temp_dir, trades)
                source_url = "https://fixture.invalid/BTCUSDT-aggTrades-2026-01-01.zip"
                await services.imports.register(
                    ArchiveRegistration(
                        instrument_id=trade_binding.instrument_id,
                        data_type="aggTrades",
                        resolution="",
                        period_kind=ArchivePeriodKind.DAILY,
                        period_start=minute.start,
                        period_end=minute.end,
                        source_url=source_url,
                        content_length=verified.byte_count,
                    )
                )
                archive_worker = ArchiveWorker(
                    database,
                    services.imports,
                    services.statistics,
                    _FixtureArchiveDownloader(verified),
                    retention=services.retention,
                    feature_schema_version=1,
                    required_namespaces=NAMESPACES,
                    batch_size=settings.archive_statistics_batch_rows,
                    observe_reducer_buckets=lambda value: harness.state.observe_counter(
                        "archive_reducer_bucket_count", value
                    ),
                )
                changed += await archive_worker.run_once(instant)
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
        export_worker = getattr(app.state, "export_worker", None)
        supervisor = getattr(app.state, "supervisor", None)
        database = getattr(app.state, "database", None)
        return {
            "arrow_batch_rows": getattr(export_worker, "peak_arrow_batch_rows", 0),
            "parquet_part_rows": getattr(export_worker, "peak_parquet_part_rows", 0),
            "db_pool_checked_out": getattr(database, "peak_checked_out", 0),
            "supervisor_pending_tasks": getattr(supervisor, "peak_pending_count", 0),
        }

    harness.bind_resource_snapshot(resource_snapshot)
    app.state.e2e_harness = harness
    app.include_router(create_control_router(harness, token))
    return app


async def _write_fixture_trade_archive(root: Path, trades: tuple[object, ...]) -> VerifiedArchive:
    from historian.domain.market import AggTrade

    typed = tuple(item for item in trades if isinstance(item, AggTrade))
    if len(typed) != len(trades) or not typed:
        raise ValueError("fixture_archive_trades_required")
    path = root / "BTCUSDT-aggTrades-2026-01-01.zip"
    member = "BTCUSDT-aggTrades-2026-01-01.csv"
    rows = "".join(
        f"{trade.native_aggregate_id},{trade.price},{trade.quantity},"
        f"{trade.first_native_trade_id or ''},{trade.last_native_trade_id or ''},"
        f"{int(trade.event_time.timestamp() * 1000)},"
        f"{'true' if trade.buyer_is_maker else 'false'},true\n"
        for trade in typed
    )

    def write() -> None:
        root.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            entry = zipfile.ZipInfo(member, date_time=(2026, 1, 1, 0, 0, 0))
            entry.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(entry, rows)

    await asyncio.to_thread(write)
    payload = await asyncio.to_thread(path.read_bytes)
    return VerifiedArchive(path, hashlib.sha256(payload).hexdigest(), len(payload))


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
