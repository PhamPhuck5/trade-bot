"""Ordered application startup and bounded reverse-order shutdown."""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime
from types import TracebackType
from urllib.parse import urlsplit

import asyncpg
from fastapi import FastAPI

from historian.config import Settings
from historian.db.migrations import MigrationRunner, default_migration_directory
from historian.db.pool import Database
from historian.db.schema import verify_schema
from historian.exchanges.errors import ProviderConfigError, SourceUnavailable
from historian.logging import configure_logging
from historian.mcp.server import MountedMCP
from historian.runtime.bindings import ResolvedBindingCatalog
from historian.runtime.models import StartupPhase
from historian.runtime.providers import (
    ProviderConfiguration,
    ProviderRegistry,
    ProviderTransientError,
    load_provider_configuration,
)
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.startup import StartupCoordinator
from historian.runtime.supervisor import Supervisor

RuntimeContextFactory = Callable[[], AbstractAsyncContextManager[object]]
ProviderComposition = Callable[[Database, ProviderConfiguration], ProviderRegistry]
ProviderConfigurationProjection = Callable[[ProviderConfiguration], ProviderConfiguration]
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


def _exception_chain_contains(start: BaseException | None, target: BaseException) -> bool:
    seen: set[int] = set()
    current = start
    while current is not None and id(current) not in seen:
        if current is target:
            return True
        seen.add(id(current))
        current = current.__context__
    return False


def _fix_exception_context(
    new_error: BaseException,
    old_error: BaseException | None,
    frame_exception: BaseException | None,
) -> None:
    """Link a replacement error like AsyncExitStack, without creating context cycles."""
    current = new_error
    seen: set[int] = set()
    while True:
        if current is old_error:
            return
        context = current.__context__
        if context is old_error:
            return
        if context is None:
            break
        if context is frame_exception:
            break
        if context is current or id(context) in seen:
            return
        seen.add(id(context))
        current = context
    if _exception_chain_contains(old_error, current):
        return
    current.__context__ = old_error


def _replace_exception(
    details: ExitDetails,
    new_error: BaseException,
    frame_exception: BaseException | None,
) -> ExitDetails:
    _fix_exception_context(new_error, details[1], frame_exception)
    return type(new_error), new_error, new_error.__traceback__


async def _unwind_contexts(
    callbacks: list[AsyncExit],
    details: ExitDetails,
    *,
    deadline: float,
    frame_exception: BaseException | None,
) -> ExitDetails:
    """Run each entered context's exit in LIFO order within one absolute deadline."""
    loop = asyncio.get_running_loop()
    while callbacks:
        if (error := details[1]) is not None:
            details = (type(error), error, error.__traceback__)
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
                details = _replace_exception(details, error, frame_exception)
        except asyncio.CancelledError as cancellation:
            details = _replace_exception(details, cancellation, frame_exception)
        except BaseException as error:
            details = _replace_exception(details, error, frame_exception)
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
    provider_configuration_projection: ProviderConfigurationProjection,
    require_provider_composition: bool,
    runtime_contexts: Sequence[RuntimeContextFactory],
    mounted_mcp: MountedMCP,
    background_jobs_factory: BackgroundJobsFactory,
    binding_catalog: ResolvedBindingCatalog,
    clock: Callable[[], datetime] | None = None,
) -> Callable[[FastAPI], AbstractAsyncContextManager[None]]:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configuration = load_provider_configuration(settings.provider_config_path)
        configure_logging(
            settings.log_level,
            secrets=_configured_secrets(settings, configuration),
        )
        readiness = app.state.readiness
        database = Database(
            settings.database_url.get_secret_value(),
            min_size=settings.db_pool_min_size,
            max_size=settings.db_pool_max_size,
            command_timeout=settings.db_command_timeout_seconds,
        )
        supervisor = Supervisor(health=readiness)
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
            live_configuration = provider_configuration_projection(configuration)
            providers = registry.build_all(
                live_configuration.providers,
                live_configuration.credentials,
            )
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
                    work,
                    name=name,
                    interval=interval,
                    health=readiness,
                    retry_initial=settings.provider_retry_initial_seconds,
                    retry_max=settings.provider_retry_max_seconds,
                    classify_retryable=_background_failure_is_retryable,
                )
            coordinator = StartupCoordinator(
                providers,
                readiness,
                retry_initial_seconds=settings.provider_retry_initial_seconds,
                retry_max_seconds=settings.provider_retry_max_seconds,
                progress_log_interval_seconds=(settings.startup_progress_log_interval_seconds),
                binding_catalog=binding_catalog,
                clock=clock,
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
                exit_details = _replace_exception(exit_details, phase_error, error)
        finally:
            # Python keeps the caller's exception active even after a callback
            # suppresses it. Splice this fixed ambient context out of new errors,
            # as AsyncExitStack does, rather than treating it as the active error.
            frame_exception = sys.exception()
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
            except BaseException as readiness_error:
                exit_details = _replace_exception(exit_details, readiness_error, frame_exception)
            try:
                await supervisor.stop(timeout=shutdown_time_left())
            except BaseException as stop_error:
                exit_details = _replace_exception(exit_details, stop_error, frame_exception)
            exit_details = await _unwind_contexts(
                exit_callbacks,
                exit_details,
                deadline=shutdown_deadline,
                frame_exception=frame_exception,
            )
            try:
                await database.close(grace_period=shutdown_time_left())
            except BaseException as close_error:
                exit_details = _replace_exception(exit_details, close_error, frame_exception)
            logger.info(
                "startup shutdown completed",
                extra={"event": "startup_shutdown_completed", "startup_phase": "stopping"},
            )
        if exit_details[1] is not None:
            final_error = exit_details[1]
            fixed_context = final_error.__context__
            try:
                raise final_error.with_traceback(exit_details[2])
            except BaseException:
                final_error.__context__ = fixed_context
                raise

    return lifespan


def _configured_secrets(
    settings: Settings, configuration: ProviderConfiguration
) -> tuple[str, ...]:
    database_url = settings.database_url.get_secret_value()
    database_password = urlsplit(database_url).password
    values = {
        settings.api_key.get_secret_value(),
        database_url,
        *(
            secret.get_secret_value()
            for credentials in configuration.credentials.values()
            for secret in credentials.values.values()
        ),
    }
    if database_password:
        values.add(database_password)
    return tuple(sorted((value for value in values if value), key=len, reverse=True))


def _background_failure_is_retryable(error: BaseException) -> bool:
    """Classify only transport/provider failures that can recover without code changes."""
    return (
        isinstance(
            error,
            (
                SourceUnavailable,
                ProviderTransientError,
                asyncpg.PostgresConnectionError,
                asyncpg.CannotConnectNowError,
                asyncpg.InterfaceError,
                ConnectionError,
                OSError,
                TimeoutError,
            ),
        )
        or getattr(error, "retryable", False) is True
    )
