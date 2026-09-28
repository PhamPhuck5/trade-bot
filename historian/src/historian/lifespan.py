"""Ordered application startup and bounded reverse-order shutdown."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from fastapi import FastAPI

from historian.config import Settings
from historian.db.migrations import MigrationRunner, default_migration_directory
from historian.db.pool import Database
from historian.db.schema import verify_schema
from historian.exchanges.errors import ProviderConfigError
from historian.logging import configure_logging
from historian.mcp.server import MountedMCP
from historian.runtime.bindings import ResolvedBindingCatalog
from historian.runtime.models import StartupPhase
from historian.runtime.providers import (
    ProviderConfiguration,
    ProviderRegistry,
    load_provider_configuration,
)
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.startup import StartupCoordinator
from historian.runtime.supervisor import Supervisor

RuntimeContextFactory = Callable[[], AbstractAsyncContextManager[object]]
ProviderComposition = Callable[[Database, ProviderConfiguration], ProviderRegistry]
BackgroundJob = tuple[str, Callable[[], Awaitable[None]], float]
BackgroundJobsFactory = Callable[
    [Database, ProviderConfiguration, ReadinessRegistry], tuple[BackgroundJob, ...]
]
logger = logging.getLogger(__name__)


def create_lifespan(
    *,
    settings: Settings,
    provider_registry: ProviderRegistry,
    provider_composition: ProviderComposition | None,
    require_provider_composition: bool,
    runtime_contexts: Sequence[RuntimeContextFactory],
    mounted_mcp: MountedMCP,
    background_jobs_factory: BackgroundJobsFactory,
    binding_catalog: ResolvedBindingCatalog,
) -> Callable[[FastAPI], AbstractAsyncContextManager[None]]:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_logging(settings.log_level)
        configuration = load_provider_configuration(settings.provider_config_path)
        readiness = app.state.readiness
        database = Database(
            settings.database_url.get_secret_value(),
            min_size=settings.db_pool_min_size,
            max_size=settings.db_pool_max_size,
            command_timeout=settings.db_command_timeout_seconds,
        )
        supervisor = Supervisor()
        shutdown_deadline: float | None = None
        stack = AsyncExitStack()
        stack_entered = False

        def shutdown_time_left() -> float:
            if shutdown_deadline is None:
                return float(settings.shutdown_timeout_seconds)
            return max(0.0, shutdown_deadline - asyncio.get_running_loop().time())

        async def close_runtime_stack() -> None:
            try:
                async with asyncio.timeout(shutdown_time_left()):
                    await stack.aclose()
            except TimeoutError:
                logger.warning(
                    "runtime context teardown timed out",
                    extra={"event": "runtime_context_teardown_timeout"},
                )
                # AsyncExitStack removes each callback before awaiting it. After cancellation,
                # another bounded close resumes the remaining LIFO callbacks without retrying
                # the callback that exceeded the shared deadline.
                try:
                    async with asyncio.timeout(shutdown_time_left()):
                        await stack.aclose()
                except TimeoutError:
                    logger.warning(
                        "remaining runtime context teardown exceeded shutdown deadline",
                        extra={"event": "runtime_context_teardown_timeout"},
                    )

        app.state.database = database
        app.state.supervisor = supervisor
        for component in ("database", "schema", "mcp_runtime", "supervisor"):
            await readiness.register_component(component, required=True)

        try:
            await readiness.set_startup_phase(StartupPhase.MIGRATING)
            logger.info(
                "database migration started",
                extra={"event": "startup_migration_started", "startup_phase": "migrating"},
            )
            await database.connect()
            await readiness.set_component("database", healthy=True)
            async with database.acquire() as connection:
                applied = await MigrationRunner(default_migration_directory()).run(connection)
                for migration in applied:
                    logger.info(
                        "database migration applied",
                        extra={
                            "event": "startup_migration_applied",
                            "startup_phase": "migrating",
                            "migration_version": migration.version,
                        },
                    )
                await verify_schema(connection)
            logger.info(
                "database migration completed",
                extra={"event": "startup_migration_completed", "startup_phase": "migrating"},
            )
            await readiness.set_component("schema", healthy=True)
            await readiness.set_startup_phase(StartupPhase.INITIALIZING)
            if require_provider_composition and any(
                spec.enabled for spec in configuration.providers
            ):
                raise ProviderConfigError("provider_composition_required")
            registry = (
                provider_registry
                if provider_composition is None
                else provider_composition(database, configuration)
            )
            providers = registry.build_all(configuration.providers, configuration.credentials)
            await binding_catalog.configure(
                {
                    provider.provider_id: frozenset(
                        requirement.stream_key for requirement in provider.requirements
                    )
                    for provider in providers
                }
            )

            await stack.__aenter__()
            stack_entered = True
            await stack.enter_async_context(mounted_mcp.server.session_manager.run())
            await readiness.set_component("mcp_runtime", healthy=True)
            for context_factory in runtime_contexts:
                await stack.enter_async_context(context_factory())
            await supervisor.start()
            await readiness.set_component("supervisor", healthy=True)
            for name, work, interval in background_jobs_factory(database, configuration, readiness):
                supervisor.create_periodic_task(
                    work, name=name, interval=interval, health=readiness
                )
            coordinator = StartupCoordinator(
                providers,
                readiness,
                retry_initial_seconds=settings.provider_retry_initial_seconds,
                retry_max_seconds=settings.provider_retry_max_seconds,
                progress_log_interval_seconds=(settings.startup_progress_log_interval_seconds),
                binding_catalog=binding_catalog,
            )
            supervisor.create_task(coordinator.run(), name="startup-coordinator", critical=True)
            yield
        except BaseException:
            await readiness.set_startup_phase(StartupPhase.FAILED)
            raise
        finally:
            if shutdown_deadline is None:
                shutdown_deadline = (
                    asyncio.get_running_loop().time() + settings.shutdown_timeout_seconds
                )
            logger.info(
                "startup shutdown started",
                extra={"event": "startup_shutdown_started", "startup_phase": "stopping"},
            )
            await readiness.set_startup_phase(StartupPhase.STOPPING)
            await readiness.set_component(
                "supervisor", healthy=False, reason_code="runtime_stopping"
            )
            try:
                await supervisor.stop(timeout=shutdown_time_left())
            finally:
                try:
                    if stack_entered:
                        try:
                            await close_runtime_stack()
                        finally:
                            stack_entered = False
                finally:
                    await database.close(grace_period=shutdown_time_left())
            logger.info(
                "startup shutdown completed",
                extra={"event": "startup_shutdown_completed", "startup_phase": "stopping"},
            )

    return lifespan
