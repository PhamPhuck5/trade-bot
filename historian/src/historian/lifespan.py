"""Ordered application startup and bounded reverse-order shutdown."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from types import TracebackType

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
ExitDetails = tuple[type[BaseException] | None, BaseException | None, TracebackType | None]
AsyncExit = Callable[
    [type[BaseException] | None, BaseException | None, TracebackType | None],
    Awaitable[bool | None],
]


async def _unwind_contexts(
    callbacks: list[AsyncExit],
    details: ExitDetails,
    *,
    deadline: float,
) -> ExitDetails:
    """Run each entered context's exit in LIFO order within one absolute deadline."""
    loop = asyncio.get_running_loop()
    while callbacks:
        callback = callbacks.pop()
        remaining = max(0.0, deadline - loop.time())
        timeout = asyncio.timeout(remaining)
        try:
            async with timeout:
                suppressed = await callback(*details)
        except TimeoutError as error:
            if timeout.expired():
                logger.warning(
                    "runtime context exit exceeded shutdown deadline",
                    extra={"event": "runtime_context_teardown_timeout"},
                )
            else:
                details = (type(error), error, error.__traceback__)
        except asyncio.CancelledError as cancellation:
            details = (asyncio.CancelledError, cancellation, cancellation.__traceback__)
        except BaseException as error:
            details = (type(error), error, error.__traceback__)
        else:
            if timeout.expired():
                logger.warning(
                    "runtime context exit exceeded shutdown deadline",
                    extra={"event": "runtime_context_teardown_timeout"},
                )
            if suppressed and details[1] is not None:
                details = (None, None, None)
    return details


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
        exit_callbacks: list[AsyncExit] = []
        exit_details: ExitDetails = (None, None, None)

        def shutdown_time_left() -> float:
            if shutdown_deadline is None:
                return float(settings.shutdown_timeout_seconds)
            return max(0.0, shutdown_deadline - asyncio.get_running_loop().time())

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

            mcp_context = mounted_mcp.server.session_manager.run()
            await mcp_context.__aenter__()
            exit_callbacks.append(mcp_context.__aexit__)
            await readiness.set_component("mcp_runtime", healthy=True)
            for context_factory in runtime_contexts:
                context = context_factory()
                await context.__aenter__()
                exit_callbacks.append(context.__aexit__)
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
        except BaseException as error:
            if shutdown_deadline is None:
                shutdown_deadline = (
                    asyncio.get_running_loop().time() + settings.shutdown_timeout_seconds
                )
            exit_details = (type(error), error, error.__traceback__)
            try:
                await readiness.set_startup_phase(StartupPhase.FAILED)
            except BaseException as phase_error:
                exit_details = (type(phase_error), phase_error, phase_error.__traceback__)
        finally:
            if shutdown_deadline is None:
                shutdown_deadline = (
                    asyncio.get_running_loop().time() + settings.shutdown_timeout_seconds
                )
            logger.info(
                "startup shutdown started",
                extra={"event": "startup_shutdown_started", "startup_phase": "stopping"},
            )
            try:
                await readiness.set_startup_phase(StartupPhase.STOPPING)
                await readiness.set_component(
                    "supervisor", healthy=False, reason_code="runtime_stopping"
                )
                await supervisor.stop(timeout=shutdown_time_left())
            except BaseException as stop_error:
                exit_details = (type(stop_error), stop_error, stop_error.__traceback__)
            exit_details = await _unwind_contexts(
                exit_callbacks,
                exit_details,
                deadline=shutdown_deadline,
            )
            try:
                await database.close(grace_period=shutdown_time_left())
            except BaseException as close_error:
                exit_details = (type(close_error), close_error, close_error.__traceback__)
            logger.info(
                "startup shutdown completed",
                extra={"event": "startup_shutdown_completed", "startup_phase": "stopping"},
            )
        if exit_details[1] is not None:
            raise exit_details[1].with_traceback(exit_details[2])

    return lifespan
