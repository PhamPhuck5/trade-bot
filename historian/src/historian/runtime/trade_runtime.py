"""Single-process Binance trade composition and bounded background maintenance."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast

import httpx
from websockets.asyncio.client import connect

from historian.config import Settings
from historian.db.pool import Database
from historian.domain.errors import RangeNotFinalizedError
from historian.domain.export_profiles import training_full_v1_selections
from historian.domain.lifecycle import RuntimeProfile
from historian.domain.market import FeedType, InstrumentSnapshot, MarketType
from historian.domain.statistics import DurationCode, bucket_for
from historian.exchanges.binance.adapter import BinanceAdapter
from historian.exchanges.binance.archive.catalog import ArchiveObject, BinanceArchiveCatalog
from historian.exchanges.binance.archive.download import (
    ArchiveDownloader,
    HttpResponse,
    ScratchBudget,
)
from historian.exchanges.binance.archive.kline_catalog import BinanceKlineArchiveCatalog
from historian.exchanges.binance.archive.planner import (
    ArchivePlanner,
    ArchivePlanRequest,
    ArchivePurpose,
)
from historian.exchanges.binance.normalize import normalize_instruments
from historian.exchanges.binance.rest import BinanceRestClient
from historian.exchanges.binance.ws import BinanceLiveClient, WebSocketConnection
from historian.exchanges.errors import ProviderConfigError, SourceUnavailable
from historian.ingestion.base import FeedPipelineRegistry
from historian.ingestion.tasks.archive import ArchiveWorker
from historian.ingestion.tasks.candle_archive import CandleArchiveWorker
from historian.ingestion.tasks.candles import CandlePipeline
from historian.ingestion.tasks.funding import FundingPipeline
from historian.ingestion.tasks.open_interest import OpenInterestPipeline
from historian.ingestion.tasks.retention import (
    RawTradeRetentionWorker,
    RetentionExpansionRebuilder,
    StatisticsEolWorker,
    StatisticsReconciler,
)
from historian.ingestion.tasks.statistics import NAMESPACES, MarketStatisticsCoordinator
from historian.ingestion.tasks.trades import TradeMinuteFinalizer, register_trade_pipeline
from historian.repositories.archive_imports import (
    ArchiveImportPlanningState,
    ArchiveImportRepository,
    ArchiveRegistration,
)
from historian.repositories.candles import CandleBatchWriter, CandleRepository
from historian.repositories.checkpoints import IngestionUnitOfWork
from historian.repositories.funding import FundingBatchWriter, FundingRepository
from historian.repositories.gaps import GapRepository
from historian.repositories.instruments import MetadataRepository
from historian.repositories.open_interest import OpenInterestBatchWriter, OpenInterestRepository
from historian.repositories.static_cutoffs import StaticCutoffRepository
from historian.repositories.statistics import StatisticsRepository
from historian.repositories.trades import TradeBatchWriter, TradeRepository
from historian.runtime.data_health import (
    default_lifecycle_health,
    project_lifecycle_health,
    safe_code,
)
from historian.runtime.models import LifecycleHealthSnapshot, RedactedCredentials
from historian.runtime.policy import RuntimePolicy, project_live_provider_configuration
from historian.runtime.providers import (
    ProviderConfiguration,
    ProviderRegistry,
    ProviderTransientError,
)
from historian.runtime.readiness import ReadinessRegistry
from historian.services.metadata import MetadataService
from historian.services.static_cutoffs import StaticCutoffService
from historian.statistics.retention import StatisticsRetentionPolicy

logger = logging.getLogger(__name__)
Job = tuple[str, Callable[[], Awaitable[None]], float]


def now() -> datetime:
    return datetime.now(UTC)


@asynccontextmanager
async def rest_factory(
    market: MarketType, credentials: RedactedCredentials
) -> AsyncIterator[BinanceRestClient]:
    del credentials  # Public market data never sends configured private credentials.
    url = "https://api.binance.com" if market is MarketType.SPOT else "https://fapi.binance.com"
    async with httpx.AsyncClient(base_url=url, timeout=10) as client:
        yield BinanceRestClient(market, client, clock=now, sleeper=asyncio.sleep)


@asynccontextmanager
async def live_factory(
    market: MarketType, credentials: RedactedCredentials
) -> AsyncIterator[BinanceLiveClient]:
    del credentials
    url = (
        "wss://stream.binance.com:9443"
        if market is MarketType.SPOT
        else "wss://fstream.binance.com/market"
    )

    async def connector(streams: tuple[str, ...]) -> WebSocketConnection:
        try:
            return await connect(
                f"{url}/stream?streams={'/'.join(streams)}", open_timeout=10, max_queue=16
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            raise SourceUnavailable("source_websocket_connect_error") from None

    yield BinanceLiveClient(market, connector, clock=now)


class _MetadataSource:
    def __init__(self, markets: tuple[MarketType, ...], credentials: RedactedCredentials) -> None:
        self._markets = markets
        self._credentials = credentials

    async def fetch_instruments(self) -> tuple[InstrumentSnapshot, ...]:
        snapshots: list[InstrumentSnapshot] = []
        for market in self._markets:
            async with rest_factory(market, self._credentials) as client:
                snapshots.extend(
                    normalize_instruments(await client.fetch_exchange_info(), market_type=market)
                )
        return tuple(snapshots)


class _BootstrapMetadata(MetadataService):
    async def load_cached(self, provider_id: str) -> tuple[InstrumentSnapshot, ...]:
        cached = await super().load_cached(provider_id)
        if not cached:
            try:
                await self.refresh_provider(provider_id, now())
            except (SourceUnavailable, OSError, TimeoutError):
                raise ProviderTransientError("metadata_unavailable") from None
            cached = await super().load_cached(provider_id)
        return cached


class _ArchiveHTTP:
    """Adapt httpx's send(stream=True) to the downloader's injected contract."""

    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client

    async def get(self, url: str, **kwargs: object) -> HttpResponse:
        response = await self.client.send(
            self.client.build_request("GET", url), stream=kwargs.get("stream") is True
        )
        return cast(HttpResponse, response)


class _KlineArchiveCatalog:
    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        clock: Callable[[], datetime],
        daily_publication_grace: timedelta,
        monthly_publication_grace: timedelta,
    ) -> None:
        self._client = client
        self._clock = clock
        self._daily_publication_grace = daily_publication_grace
        self._monthly_publication_grace = monthly_publication_grace

    async def daily(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        day: datetime,
    ) -> ArchiveObject | None:
        catalog = BinanceKlineArchiveCatalog(
            self._client,
            instrument_id=instrument_id,
            market_type=market_type,
            exchange_symbol=exchange_symbol,
            clock=self._clock,
            daily_publication_grace=self._daily_publication_grace,
            monthly_publication_grace=self._monthly_publication_grace,
        )
        return await catalog.daily(day)

    async def monthly(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        month: datetime,
    ) -> ArchiveObject | None:
        catalog = BinanceKlineArchiveCatalog(
            self._client,
            instrument_id=instrument_id,
            market_type=market_type,
            exchange_symbol=exchange_symbol,
            clock=self._clock,
            daily_publication_grace=self._daily_publication_grace,
            monthly_publication_grace=self._monthly_publication_grace,
        )
        return await catalog.monthly(month)


class Phase6TradeRuntime:
    def __init__(
        self,
        database: Database,
        configuration: ProviderConfiguration,
        settings: Settings,
        readiness: ReadinessRegistry,
        policy: RuntimePolicy | None = None,
        static_cutoffs: StaticCutoffService | None = None,
    ) -> None:
        self.database = database
        self.configuration = configuration
        self.settings = settings
        self.readiness = readiness
        self.policy = policy or RuntimePolicy.for_profile(settings.runtime_profile)
        self.static_cutoffs = static_cutoffs or StaticCutoffService(
            StaticCutoffRepository(database), settings.static_policy, clock=now
        )
        self._training_profile_selections = training_full_v1_selections(settings)
        raw_trade_collector: Literal["enabled", "intentionally_disabled"] = (
            "enabled" if self.policy.collect_live_agg_trade else "intentionally_disabled"
        )
        self._lifecycle_health = default_lifecycle_health(
            settings.runtime_profile,
            raw_trade_collector=raw_trade_collector,
            policy=settings.static_policy,
        )
        self.live_configuration = project_live_provider_configuration(configuration, self.policy)
        self.specs = {
            spec.id: spec
            for spec in configuration.providers
            if spec.enabled and spec.adapter == "binance"
        }
        self.retention = StatisticsRetentionPolicy(days=settings.statistics_retention_days)
        self.statistics = StatisticsRepository(
            database,
            bootstrap_start=settings.bootstrap_start,
            required_namespaces=NAMESPACES,
        )
        self.trades = TradeRepository(database)
        self.imports = ArchiveImportRepository(database)
        sources = {
            key: _MetadataSource(
                tuple(MarketType(market.type) for market in spec.markets),
                configuration.credentials[key],
            )
            for key, spec in self.specs.items()
        }
        self.metadata = _BootstrapMetadata(MetadataRepository(database), self.specs, sources)
        self.pipelines = FeedPipelineRegistry()
        register_trade_pipeline(
            self.pipelines,
            ingestion_uow=IngestionUnitOfWork(database),
            trade_writer=TradeBatchWriter(),
            trade_repository=self.trades,
            statistics_repository=self.statistics,
            gaps=GapRepository(database),
        )
        self.candles = CandleRepository(database)
        self.funding = FundingRepository(database)
        self.open_interest = OpenInterestRepository(database)
        for pipeline in (
            CandlePipeline(
                ingestion_uow=IngestionUnitOfWork(database),
                candle_writer=CandleBatchWriter(),
                candle_repository=self.candles,
                gaps=GapRepository(database),
            ),
            FundingPipeline(
                ingestion_uow=IngestionUnitOfWork(database),
                writer=FundingBatchWriter(),
                repository=self.funding,
                gaps=GapRepository(database),
            ),
            OpenInterestPipeline(
                ingestion_uow=IngestionUnitOfWork(database),
                writer=OpenInterestBatchWriter(),
                repository=self.open_interest,
                gaps=GapRepository(database),
            ),
        ):
            self.pipelines.register(pipeline)
        enabled_feeds = {
            (spec.id, MarketType(market.type), symbol.upper()): frozenset(
                FeedType(name) for name, feed in market.feeds.items() if feed.enabled
            )
            for spec in self.specs.values()
            for market in spec.markets
            for symbol in market.symbols
        }
        self.coordinator = MarketStatisticsCoordinator(
            database,
            self.statistics,
            bootstrap_start=settings.bootstrap_start,
            enabled_feeds=enabled_feeds,
            dirty_replay_duration=(
                DurationCode.PT1M
                if settings.runtime_profile is RuntimeProfile.TRAINING_V1
                else None
            ),
        )
        self._cold_cursor: dict[int, datetime] = {}

    def provider_registry(self) -> ProviderRegistry:
        if any(spec.enabled and spec.adapter != "binance" for spec in self.configuration.providers):
            raise ProviderConfigError("provider_composition_required")
        registry = ProviderRegistry()
        adapter = BinanceAdapter(
            metadata=self.metadata,
            rest_factory=rest_factory,
            live_factory=live_factory,
            pipelines=self.pipelines,
        )
        live_specs = {spec.id: spec for spec in self.live_configuration.providers}
        registry.register(
            adapter.name,
            lambda spec, credentials: adapter.build_runtime(live_specs[spec.id], credentials),
        )
        return registry

    def _required_namespaces(self) -> frozenset[str]:
        return NAMESPACES

    def _archive_data_types(self) -> tuple[str, ...]:
        enabled = {
            feed_name
            for spec in self.specs.values()
            for market in spec.markets
            for feed_name, feed in market.feeds.items()
            if feed.enabled
        }
        return tuple(
            data_type
            for data_type, feed_name in (("aggTrades", "agg_trade"), ("klines", "candle"))
            if feed_name in enabled
            and (data_type != "aggTrades" or self.policy.process_agg_trade_archive)
        )

    @asynccontextmanager
    async def archive_resources(
        self,
    ) -> AsyncIterator[tuple[dict[str, ArchivePlanner], ArchiveWorker, CandleArchiveWorker]]:
        async with httpx.AsyncClient(timeout=30) as client:
            catalog = BinanceArchiveCatalog(
                client,
                clock=now,
                daily_publication_grace=timedelta(
                    hours=self.settings.archive_daily_publication_grace_hours
                ),
                monthly_publication_grace=timedelta(
                    days=self.settings.archive_monthly_publication_grace_days
                ),
            )
            downloader = ArchiveDownloader(
                _ArchiveHTTP(client),
                self.settings.archive_temp_dir,
                budget=ScratchBudget(
                    self.settings.archive_hard_max_bytes,
                    self.settings.archive_min_free_bytes,
                    self.settings.archive_min_free_ratio,
                    max_scratch_bytes=self.settings.archive_scratch_max_bytes,
                ),
            )
            planning_state = ArchiveImportPlanningState(self.database, downloader)
            instrument_ids = tuple(instrument["id"] for instrument in await self._instruments())
            planners = {
                "aggTrades": ArchivePlanner(
                    catalog,
                    monthly_archive_max_bytes=self.settings.monthly_archive_max_bytes,
                    planning_state=planning_state,
                    minute_only=self.settings.runtime_profile is RuntimeProfile.TRAINING_V1,
                ),
                "klines": ArchivePlanner(
                    _KlineArchiveCatalog(
                        client,
                        clock=now,
                        daily_publication_grace=timedelta(
                            hours=self.settings.archive_daily_publication_grace_hours
                        ),
                        monthly_publication_grace=timedelta(
                            days=self.settings.archive_monthly_publication_grace_days
                        ),
                    ),
                    monthly_archive_max_bytes=self.settings.monthly_archive_max_bytes,
                    planning_state=planning_state,
                ),
            }
            yield (
                {key: planners[key] for key in self._archive_data_types()},
                ArchiveWorker(
                    self.database,
                    self.imports,
                    self.statistics,
                    downloader,
                    retention=self.retention,
                    feature_schema_version=1,
                    required_namespaces=self._required_namespaces(),
                    batch_size=min(500, self.settings.archive_statistics_batch_rows),
                    minute_only=self.settings.runtime_profile is RuntimeProfile.TRAINING_V1,
                    instrument_ids=instrument_ids,
                ),
                CandleArchiveWorker(
                    self.database, self.imports, downloader, instrument_ids=instrument_ids
                ),
            )

    async def _instruments(self) -> tuple[Any, ...]:
        ids = []
        for spec in self.specs.values():
            await self.metadata.load_cached(spec.id)
            for market in spec.markets:
                if not any(
                    market.feeds.get(name) and market.feeds[name].enabled
                    for name in ("agg_trade", "candle")
                ):
                    continue
                for symbol in market.symbols:
                    ids.append(
                        await self.metadata.resolve_instrument_id(
                            spec.id, MarketType(market.type), symbol
                        )
                    )
        async with self.database.acquire() as connection:
            return tuple(
                await connection.fetch(
                    "SELECT id,market_type,exchange_symbol,onboard_time FROM instruments "
                    "WHERE id=ANY($1::bigint[]) ORDER BY id",
                    ids,
                )
            )

    async def plan_archives(self) -> None:
        instant = now()
        end = instant.replace(hour=0, minute=0, second=0, microsecond=0)
        async with self.archive_resources() as (planners, _worker, _candles):
            for instrument in await self._instruments():
                origin = max(
                    self.settings.bootstrap_start,
                    instrument["onboard_time"] or self.settings.bootstrap_start,
                )
                origin = origin.replace(hour=0, minute=0, second=0, microsecond=0)
                cold = self._cold_cursor.get(instrument["id"], origin)
                # One calendar-month slice per pass bounds planning memory and startup latency.
                cold_end = min(bucket_for(DurationCode.P1M, cold).end, end)
                for start, stop, purpose in (
                    (
                        max(origin, end - timedelta(days=7)),
                        end,
                        ArchivePurpose.ROLLING_FINALIZATION,
                    ),
                    (cold, cold_end, ArchivePurpose.COLD_BOOTSTRAP),
                ):
                    if start >= stop:
                        continue
                    try:
                        enabled = self.coordinator.enabled_for_instrument(
                            MarketType(instrument["market_type"]), instrument["exchange_symbol"]
                        )
                        for data_type, planner in planners.items():
                            if (data_type == "aggTrades" and FeedType.AGG_TRADE not in enabled) or (
                                data_type == "klines" and FeedType.CANDLE not in enabled
                            ):
                                continue
                            items = await planner.plan(
                                ArchivePlanRequest(
                                    instrument["id"],
                                    MarketType(instrument["market_type"]),
                                    instrument["exchange_symbol"],
                                    start,
                                    stop,
                                    instant,
                                    purpose,
                                    1,
                                    self.retention,
                                    data_type,
                                )
                            )
                            for item in items:
                                obj = item.archive
                                await self.imports.register(
                                    ArchiveRegistration(
                                        obj.instrument_id,
                                        obj.data_type,
                                        obj.resolution,
                                        obj.period_kind,
                                        obj.period_start,
                                        obj.period_end,
                                        obj.source_url,
                                        obj.content_length,
                                    )
                                )
                    except SourceUnavailable as error:
                        code = safe_code(str(error))
                        await self.readiness.degrade(code, (code,))
                        continue
                    if purpose is ArchivePurpose.COLD_BOOTSTRAP:
                        self._cold_cursor[instrument["id"]] = cold_end if cold_end < end else origin
            await RetentionExpansionRebuilder(
                self.database,
                self.statistics,
                retention=self.retention,
                bootstrap_start=self.settings.bootstrap_start,
                planner=planners.get("aggTrades"),
                imports=self.imports,
                health=self.readiness,
                market_statistics=self.coordinator,
            ).run_once(instant)

    async def run_archive(self) -> None:
        async with self.archive_resources() as (_planners, worker, candles):
            await worker.run_once(now())
            await candles.run_once(now())

    async def reconcile(self) -> None:
        instant = now()
        instruments = await self._instruments()
        if self.settings.runtime_profile is not RuntimeProfile.TRAINING_V1:
            await TradeMinuteFinalizer(
                trade_repository=self.trades, statistics_repository=self.statistics
            ).run_once(instant)
            reconciler = StatisticsReconciler(
                self.database,
                self.statistics,
                retention=self.retention,
                required_namespaces=self._required_namespaces(),
            )
            for instrument in instruments:
                await reconciler.recompute_range(
                    instrument["id"],
                    instant - timedelta(days=7),
                    instant,
                    1,
                    now=instant,
                    routine=True,
                )
        async with self.database.acquire() as connection:
            streams = await connection.fetch(
                "SELECT stream_key FROM collector_checkpoints WHERE feed_type IN "
                "('candle','funding','open_interest') "
                "AND checkpoint ? 'statistics_dirty_v1' "
                "AND instrument_id=ANY($1::bigint[]) ORDER BY stream_key",
                [instrument["id"] for instrument in instruments],
            )
        for stream in streams:
            await self.coordinator.recompute_dirty_stream(stream["stream_key"], instant)

    async def refresh_metadata(self) -> None:
        for key in self.specs:
            await self.metadata.refresh_provider(key, now())

    async def refresh_health(self) -> None:
        instant = now()
        expired = 0
        async with self.database.acquire() as connection:
            gaps = await connection.fetch(
                "SELECT stream_key,reason,max(gap_end) AS gap_end,count(*) AS count "
                "FROM ingestion_gaps WHERE status <> 'resolved' "
                "GROUP BY stream_key,reason ORDER BY stream_key,reason LIMIT 100"
            )
            archives = await connection.fetch(
                "SELECT status,last_error,count(*) AS count FROM archive_imports "
                "GROUP BY status,last_error ORDER BY status,last_error LIMIT 100"
            )
            eol = await connection.fetch(
                "SELECT instrument_id,duration_code,eol_through FROM statistics_retention_state "
                "ORDER BY instrument_id,duration_code LIMIT 100"
            )
            for duration, days in self.retention.days.items():
                if days is not None:
                    expired += await connection.fetchval(
                        "SELECT count(*) FROM (SELECT 1 FROM market_statistics "
                        "WHERE duration_code=$1 AND end_time <= $2 LIMIT 5001) expired",
                        duration.value,
                        instant - timedelta(days=days),
                    )
        if expired:
            await self.readiness.degrade("statistics_eol_lag", ("statistics_eol_lag",))
        else:
            await self.readiness.clear_degradation("statistics_eol_lag")
        if gaps:
            await self.readiness.degrade(
                "unresolved_gap", tuple(safe_code(row["reason"]) for row in gaps)
            )
        else:
            await self.readiness.clear_degradation("unresolved_gap")
        cold_errors = {safe_code(row["last_error"]) for row in archives if row["last_error"]}
        for code in (
            "archive_disk_pressure",
            "archive_checksum_mismatch",
            "archive_processing_failed",
        ):
            if code in cold_errors:
                await self.readiness.degrade(code, (code,))
            else:
                await self.readiness.clear_degradation(code)
        if any(row["status"] != "completed" for row in archives):
            await self.readiness.degrade(
                "archive_bootstrap_pending", ("archive_bootstrap_pending",)
            )
        else:
            await self.readiness.clear_degradation("archive_bootstrap_pending")
        requirements = {
            requirement.stream_key: requirement
            for spec in self.specs.values()
            for requirement in BinanceAdapter().expand_requirements(spec)
        }
        await self.readiness.set_hot_gaps(
            frozenset(
                row["stream_key"]
                for row in gaps
                if not row["reason"].startswith("archive_")
                and (requirement := requirements.get(row["stream_key"])) is not None
                and row["gap_end"]
                > instant
                - timedelta(
                    seconds=requirement.max_lag_seconds + requirement.disconnect_grace_seconds
                )
            )
        )
        await self.readiness.set_storage_details(
            {
                "gaps": [
                    {"reason_code": safe_code(row["reason"]), "count": row["count"]} for row in gaps
                ],
                "archive": [
                    {
                        "status": row["status"],
                        "reason_code": safe_code(row["last_error"]) if row["last_error"] else None,
                        "count": row["count"],
                    }
                    for row in archives
                ],
                "eol": [
                    {
                        "instrument_id": row["instrument_id"],
                        "duration": row["duration_code"],
                        "eol_through": row["eol_through"].isoformat(),
                    }
                    for row in eol
                ],
                "eol_pending_rows": expired,
            }
        )
        await self.refresh_lifecycle_health()
        await self.readiness.evaluate(now())

    async def refresh_lifecycle_health(self) -> None:
        raw_trade_collector: Literal["enabled", "intentionally_disabled"] = (
            "enabled" if self.policy.collect_live_agg_trade else "intentionally_disabled"
        )
        try:
            snapshot = await self.static_cutoffs.resolve(self._training_profile_selections)
        except RangeNotFinalizedError:
            self._lifecycle_health = default_lifecycle_health(
                self.settings.runtime_profile,
                raw_trade_collector=raw_trade_collector,
                static_cutoff_status="unavailable",
                policy=self.settings.static_policy,
            )
            return
        self._lifecycle_health = project_lifecycle_health(
            self.settings.runtime_profile,
            snapshot,
            raw_trade_collector=raw_trade_collector,
            policy=self.settings.static_policy,
        )

    def lifecycle_health_snapshot(self) -> LifecycleHealthSnapshot:
        return self._lifecycle_health

    def background_jobs(self) -> tuple[Job, ...]:
        if not self.specs:
            return ()
        eol = StatisticsEolWorker(
            self.database,
            self.statistics,
            retention=self.retention,
            batch_size=self.settings.statistics_retention_batch_rows,
        )

        async def eol_once() -> None:
            await eol.run_once(now())

        jobs: list[Job] = [
            ("archive-plan", self.plan_archives, 60),
            ("archive", self.run_archive, 5),
            ("reconciliation", self.reconcile, 60),
            ("statistics-eol", eol_once, self.settings.statistics_retention_interval_seconds),
            ("data-health", self.refresh_health, 1),
            ("metadata", self.refresh_metadata, 3600),
        ]
        if self.policy.run_raw_trade_retention:
            raw = RawTradeRetentionWorker(
                self.database,
                self.trades,
                raw_trade_retention_days=self.settings.raw_trade_retention_days,
                health=self.readiness,
            )

            async def raw_once() -> None:
                await self.readiness.clear_degradation("raw_retention_blocked")
                await raw.run_once(now())

            jobs.insert(3, ("raw-retention", raw_once, 60))
        return tuple(jobs)
