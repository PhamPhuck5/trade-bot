"""Public-safe process and data health routes."""

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from historian.runtime.readiness import ReadinessRegistry


def create_health_router(readiness: ReadinessRegistry) -> APIRouter:
    router = APIRouter(prefix="/health", tags=["health"])

    @router.get("/live")
    async def live() -> dict[str, str]:
        return {"status": "alive"}

    @router.get("/ready", response_model=None)
    async def ready() -> dict[str, object] | JSONResponse:
        snapshot = readiness.snapshot()
        body: dict[str, object] = {
            "status": "ready" if snapshot.ready else "not_ready",
            "startup_phase": snapshot.startup_phase.value,
            "blockers": list(snapshot.blockers),
            "required_streams_current": snapshot.required_streams_current,
            "required_streams_total": snapshot.required_streams_total,
        }
        if snapshot.ready:
            return body
        return JSONResponse(body, status_code=503)

    @router.get("/data")
    async def data() -> dict[str, object]:
        health = readiness.data_health()
        return {
            "status": health.status,
            "optional_streams_failed": health.optional_streams_failed,
            "stream_count": health.stream_count,
            **readiness.data_details(),
        }

    return router
