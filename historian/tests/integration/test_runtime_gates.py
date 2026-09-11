from datetime import UTC, datetime

import httpx
import pytest
from fastapi import FastAPI

from historian.api.auth import ApiKeyAuthMiddleware
from historian.api.readiness_gate import ReadinessGateMiddleware
from historian.api.routes.health import create_health_router
from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.readiness import ReadinessRegistry

KEY = "test-api-key"
NOW = datetime(2026, 1, 1, tzinfo=UTC)


async def gated_app(*, ready: bool) -> FastAPI:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    for component in ("database", "schema", "supervisor"):
        await registry.register_component(component, required=True)
        await registry.set_component(component, healthy=True)
    requirement = StreamRequirement("required", "fake", True, 30, 0)
    await registry.register_stream(requirement)
    if ready:
        await registry.update_stream(
            "required",
            StreamProgress(StreamPhase.CURRENT, True, True, True, NOW, NOW, NOW, None),
        )
        await registry.evaluate(NOW)

    app = FastAPI()
    app.include_router(create_health_router(registry))

    @app.get("/v1/test")
    async def v1_test() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/mcp")
    async def mcp_test() -> dict[str, bool]:
        return {"ok": True}

    app.add_middleware(ReadinessGateMiddleware, readiness=registry)
    app.add_middleware(ApiKeyAuthMiddleware, api_key=KEY)
    return app


@pytest.mark.parametrize(
    ("path", "token", "ready", "expected"),
    [
        ("/health/live", None, False, 200),
        ("/health/ready", None, False, 503),
        ("/health/data", None, False, 200),
        ("/v1/test", None, False, 401),
        ("/v1/test", "wrong", False, 401),
        ("/v1/test", KEY, False, 503),
        ("/v1/test", KEY, True, 200),
        ("/mcp", KEY, False, 503),
    ],
)
@pytest.mark.asyncio
async def test_runtime_gate_matrix(
    path: str, token: str | None, ready: bool, expected: int
) -> None:
    app = await gated_app(ready=ready)
    headers = {} if token is None else {"Authorization": f"Bearer {token}"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(path, headers=headers)
    assert response.status_code == expected
    if expected == 503 and path.startswith(("/v1", "/mcp")):
        assert response.json()["error"]["code"] == "historian_not_ready"
        assert response.headers["Retry-After"] == "5"


@pytest.mark.asyncio
async def test_malformed_authorization_is_always_unauthorized() -> None:
    app = await gated_app(ready=True)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for value in ("test-api-key", "Basic abc", "Bearer", "Bearer a b"):
            assert (
                await client.get("/v1/test", headers={"Authorization": value})
            ).status_code == 401
