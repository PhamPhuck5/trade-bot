"""FastAPI application factory; all I/O is deferred to lifespan."""

import random
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError

from historian.api.auth import ApiKeyAuthMiddleware
from historian.api.errors import (
    SanitizedExceptionMiddleware,
    handle_historian_error,
    handle_request_validation,
)
from historian.api.readiness_gate import ReadinessGateMiddleware
from historian.api.router import create_v1_router
from historian.api.routes.health import create_health_router
from historian.config import Settings, get_settings
from historian.db.migrations import LATEST_SCHEMA_VERSION
from historian.db.pool import Database
from historian.domain.errors import HistorianError
from historian.domain.exports import ExportCapabilities
from historian.exchanges.binance.adapter import (
    BinanceAdapter,
    LiveFactory,
    RestFactory,
    register_binance,
)
from historian.exports.publication import ExportPublication
from historian.exports.schemas import ExportSchemaRegistry
from historian.exports.writer import WriterLimits
from historian.ingestion.base import FeedPipelineRegistry
from historian.ingestion.tasks.exports import ExportCleanupWorker, ExportWorker
from historian.ingestion.tasks.trades import register_trade_pipeline
from historian.lifespan import (
    BackgroundJob,
    BackgroundJobsFactory,
    ProviderComposition,
    RuntimeContextFactory,
    create_lifespan,
)
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp, mount_mcp
from historian.repositories.checkpoints import IngestionUnitOfWork
from historian.repositories.export_data import ExportDataRepository
from historian.repositories.exports import ExportRepository
from historian.repositories.gaps import GapRepository
from historian.repositories.instruments import MetadataRepository
from historian.repositories.queries import QueryRepository
from historian.repositories.static_cutoffs import StaticCutoffRepository
from historian.repositories.statistics import StatisticsRepository
from historian.repositories.trades import TradeBatchWriter, TradeRepository
from historian.runtime.bindings import ResolvedBindingCatalog
from historian.runtime.data_health import default_lifecycle_health
from historian.runtime.models import LifecycleHealthSnapshot, WorkerHealthSnapshot
from historian.runtime.policy import RuntimePolicy, project_live_provider_configuration
from historian.runtime.providers import ProviderConfiguration, ProviderRegistry
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.supervisor import Supervisor
from historian.runtime.trade_runtime import Phase6TradeRuntime
from historian.services.cursors import CursorCodec
from historian.services.exports import TrainingExportService
from historian.services.metadata import MetadataService, MetadataSource
from historian.services.queries import MarketDataService, MarketQueryService
from historian.services.static_cutoffs import StaticCutoffService

PipelineRegistryFactory = Callable[[Database], FeedPipelineRegistry]
MetadataSourcesFactory = Callable[[ProviderConfiguration], Mapping[str, MetadataSource]]


def create_trade_pipeline_registry(database: Database) -> FeedPipelineRegistry:
    """Construct the real hot pipeline explicitly, without opening any resources."""
    pipelines = FeedPipelineRegistry()
    register_trade_pipeline(
        pipelines,
        ingestion_uow=IngestionUnitOfWork(database),
        trade_writer=TradeBatchWriter(),
        trade_repository=TradeRepository(database),
        statistics_repository=StatisticsRepository(database),
        gaps=GapRepository(database),
    )
    return pipelines


def create_binance_provider_composition(
    *,
    rest_factory: RestFactory,
    live_factory: LiveFactory,
    pipeline_registry_factory: PipelineRegistryFactory,
    metadata_sources_factory: MetadataSourcesFactory | None = None,
) -> ProviderComposition:
    """Create the explicit phase-05 Binance composition hook.

    Callers must supply real feed pipelines and source factories. The default app
    deliberately does not install placeholder/no-op ingestion components.
    """

    def compose(database: Database, configuration: ProviderConfiguration) -> ProviderRegistry:
        providers = {
            spec.id: spec for spec in configuration.providers if spec.adapter == BinanceAdapter.name
        }
        sources = (
            {}
            if metadata_sources_factory is None
            else dict(metadata_sources_factory(configuration))
        )
        metadata = MetadataService(MetadataRepository(database), providers, sources)
        adapter = BinanceAdapter(
            metadata=metadata,
            rest_factory=rest_factory,
            live_factory=live_factory,
            pipelines=pipeline_registry_factory(database),
        )
        registry = ProviderRegistry()
        register_binance(registry, adapter)
        return registry

    return compose


def create_app(
    settings: Settings | None = None,
    provider_registry: ProviderRegistry | None = None,
    provider_composition: ProviderComposition | None = None,
    runtime_contexts: Sequence[RuntimeContextFactory] = (),
    background_jobs_factory: BackgroundJobsFactory | None = None,
    market_data_service: MarketDataService | None = None,
    export_service: TrainingExportService | None = None,
    runtime_clock: Callable[[], datetime] | None = None,
) -> FastAPI:
    if provider_registry is not None and provider_composition is not None:
        raise ValueError("provider_registry_and_composition_are_mutually_exclusive")
    require_provider_composition = provider_registry is None and provider_composition is None
    resolved_settings = settings or get_settings()
    runtime_policy = RuntimePolicy.for_profile(resolved_settings.runtime_profile)
    registry = provider_registry or ProviderRegistry()
    readiness = ReadinessRegistry(
        recovery_stable_seconds=resolved_settings.readiness_recovery_stable_seconds
    )
    binding_catalog = ResolvedBindingCatalog()
    default_runtime: Phase6TradeRuntime | None = None

    def default_composition(
        database: Database, configuration: ProviderConfiguration
    ) -> ProviderRegistry:
        nonlocal default_runtime
        default_runtime = Phase6TradeRuntime(
            database,
            configuration,
            resolved_settings,
            readiness,
            runtime_policy,
        )
        return default_runtime.provider_registry()

    def default_background_jobs(
        database: Database, configuration: ProviderConfiguration, health: ReadinessRegistry
    ) -> tuple[BackgroundJob, ...]:
        runtime = default_runtime or Phase6TradeRuntime(
            database,
            configuration,
            resolved_settings,
            health,
            runtime_policy,
        )
        return runtime.background_jobs()

    if require_provider_composition:
        provider_composition = default_composition
        require_provider_composition = False
    application_database = _ApplicationDatabase()
    if market_data_service is None:
        market_data_service = MarketDataService(
            MarketQueryService(
                QueryRepository(application_database),
                CursorCodec(
                    resolved_settings.api_key.get_secret_value().encode("utf-8"),
                    max_token_bytes=resolved_settings.cursor_max_bytes,
                ),
                readiness,
                binding_catalog,
                resolved_settings,
            ),
            max_response_bytes=resolved_settings.query_max_response_bytes,
        )
    capabilities = ExportCapabilities(
        candle_intervals_seconds=resolved_settings.export_candle_intervals_seconds,
        open_interest_resolutions_seconds=(
            resolved_settings.query_open_interest_resolutions_seconds
        ),
        statistics_durations=resolved_settings.query_statistics_durations,
        statistics_schema_versions=(resolved_settings.query_statistics_schema_versions),
        max_selections=resolved_settings.export_max_selections,
    )
    publication = ExportPublication(resolved_settings.export_dir)
    export_runtime_enabled = export_service is None
    if export_service is None:
        cutoff_clock = runtime_clock or (lambda: datetime.now(UTC))
        export_service = TrainingExportService(
            jobs=ExportRepository(
                application_database,
                max_attempts=resolved_settings.export_max_attempts,
                capabilities=capabilities,
            ),
            queries=QueryRepository(application_database),
            data=ExportDataRepository(),
            pool=application_database,
            publication=publication,
            capabilities=capabilities,
            profile_settings=resolved_settings,
            static_cutoffs=StaticCutoffService(
                StaticCutoffRepository(application_database),
                resolved_settings.static_policy,
                clock=cutoff_clock,
            ),
        )
    selected_background_jobs = background_jobs_factory or default_background_jobs

    def application_background_jobs(
        database: Database,
        configuration: ProviderConfiguration,
        health: ReadinessRegistry,
    ) -> tuple[BackgroundJob, ...]:
        base = selected_background_jobs(database, configuration, health)
        if not export_runtime_enabled:
            return base
        jobs = ExportRepository(
            database,
            max_attempts=resolved_settings.export_max_attempts,
            capabilities=capabilities,
        )
        export_worker = ExportWorker(
            pool=database,
            jobs=jobs,
            data=ExportDataRepository(),
            publication=publication,
            capabilities=capabilities,
            schemas=ExportSchemaRegistry(),
            writer_limits=WriterLimits(
                resolved_settings.export_arrow_batch_rows,
                resolved_settings.export_row_group_rows,
                resolved_settings.export_part_max_rows,
                resolved_settings.export_min_free_bytes,
                resolved_settings.export_min_free_ratio,
            ),
            fetch_rows=resolved_settings.export_fetch_rows,
            max_attempts=resolved_settings.export_max_attempts,
            retry_base_seconds=resolved_settings.export_retry_base_seconds,
            claim_stale_after=timedelta(seconds=resolved_settings.export_claim_stale_seconds),
            jitter=random.random,
        )
        cleanup_worker = ExportCleanupWorker(
            pool=database,
            jobs=jobs,
            publication=publication,
            cleanup_after=timedelta(hours=resolved_settings.export_cleanup_after_hours),
        )
        app.state.export_worker = export_worker
        app.state.export_cleanup_worker = cleanup_worker

        async def export_once() -> None:
            if not health.snapshot().ready:
                return
            completed = await export_worker.run_once(datetime.now(UTC))
            if completed:
                await health.clear_degradation("export_job_failed")
            elif export_worker.last_error_code is not None:
                await health.degrade("export_job_failed", (export_worker.last_error_code,))

        async def cleanup_once() -> None:
            if health.snapshot().ready:
                await cleanup_worker.run_once(datetime.now(UTC))

        return base + (
            ("export", export_once, 1),
            ("export-cleanup", cleanup_once, 3600),
        )

    mcp_context = MCPApplicationContext(
        BuildInfo("historian", "0.1.0", LATEST_SCHEMA_VERSION),
        readiness,
        market_data_service,
        resolved_settings.query_default_limit,
        export_service,
        resolved_settings.query_max_response_bytes,
    )
    mounted_mcp = create_mcp(
        mcp_context,
        resolved_settings,
    )
    app = FastAPI(
        title="Historian",
        version="0.1.0",
        lifespan=create_lifespan(
            settings=resolved_settings,
            provider_registry=registry,
            provider_composition=provider_composition,
            provider_configuration_projection=lambda configuration: (
                project_live_provider_configuration(configuration, runtime_policy)
            ),
            require_provider_composition=require_provider_composition,
            runtime_contexts=runtime_contexts,
            mounted_mcp=mounted_mcp,
            background_jobs_factory=application_background_jobs,
            binding_catalog=binding_catalog,
            clock=runtime_clock,
        ),
    )
    app.state.settings = resolved_settings
    app.state.runtime_policy = runtime_policy
    app.state.readiness = readiness
    application_database.bind(app)
    app.state.market_data_service = market_data_service
    app.state.export_service = export_service
    app.state.mcp_context = mcp_context
    app.state.binding_catalog = binding_catalog

    def worker_health() -> WorkerHealthSnapshot:
        supervisor = getattr(app.state, "supervisor", None)
        return (
            supervisor.health_snapshot()
            if isinstance(supervisor, Supervisor)
            else WorkerHealthSnapshot()
        )

    def lifecycle_health() -> LifecycleHealthSnapshot:
        if default_runtime is not None:
            return default_runtime.lifecycle_health_snapshot()
        return default_lifecycle_health(
            resolved_settings.runtime_profile,
            raw_trade_collector=(
                "enabled"
                if runtime_policy.collect_live_agg_trade
                else "intentionally_disabled"
            ),
            policy=resolved_settings.static_policy,
        )

    app.include_router(create_health_router(readiness, worker_health, lifecycle_health))
    app.include_router(create_v1_router())
    mount_mcp(app, mounted_mcp)
    app.state.mcp = mounted_mcp
    app.add_middleware(ReadinessGateMiddleware, readiness=readiness)
    app.add_middleware(
        ApiKeyAuthMiddleware,
        api_key=resolved_settings.api_key.get_secret_value(),
    )
    app.add_middleware(SanitizedExceptionMiddleware)
    app.add_exception_handler(HistorianError, handle_historian_error)  # type: ignore[arg-type]
    app.add_exception_handler(RequestValidationError, handle_request_validation)  # type: ignore[arg-type]
    return app


class _ApplicationDatabase(Database):
    """Route repositories borrow the pool created and owned by application lifespan."""

    def __init__(self) -> None:
        self._app: FastAPI | None = None

    def bind(self, app: FastAPI) -> None:
        if self._app is not None:
            raise RuntimeError("application_database_already_bound")
        self._app = app

    def acquire(self):  # type: ignore[no-untyped-def]
        if self._app is None:
            raise RuntimeError("application_database_not_bound")
        return self._app.state.database.acquire()
