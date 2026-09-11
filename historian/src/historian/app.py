"""FastAPI application factory; all I/O is deferred to lifespan."""

from collections.abc import Sequence

from fastapi import FastAPI

from historian.api.auth import ApiKeyAuthMiddleware
from historian.api.readiness_gate import ReadinessGateMiddleware
from historian.api.routes.health import create_health_router
from historian.config import Settings, get_settings
from historian.lifespan import RuntimeContextFactory, create_lifespan
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp, mount_mcp
from historian.runtime.providers import ProviderRegistry
from historian.runtime.readiness import ReadinessRegistry


def create_app(
    settings: Settings | None = None,
    provider_registry: ProviderRegistry | None = None,
    runtime_contexts: Sequence[RuntimeContextFactory] = (),
) -> FastAPI:
    resolved_settings = settings or get_settings()
    registry = provider_registry or ProviderRegistry()
    readiness = ReadinessRegistry(
        recovery_stable_seconds=resolved_settings.readiness_recovery_stable_seconds
    )
    mounted_mcp = create_mcp(
        MCPApplicationContext(BuildInfo("historian", "0.1.0", 6), readiness),
        resolved_settings,
    )
    app = FastAPI(
        title="Historian",
        version="0.1.0",
        lifespan=create_lifespan(
            settings=resolved_settings,
            provider_registry=registry,
            runtime_contexts=runtime_contexts,
            mounted_mcp=mounted_mcp,
        ),
    )
    app.state.settings = resolved_settings
    app.state.readiness = readiness
    app.include_router(create_health_router(readiness))
    mount_mcp(app, mounted_mcp)
    app.state.mcp = mounted_mcp
    app.add_middleware(ReadinessGateMiddleware, readiness=readiness)
    app.add_middleware(
        ApiKeyAuthMiddleware,
        api_key=resolved_settings.api_key.get_secret_value(),
    )
    return app
