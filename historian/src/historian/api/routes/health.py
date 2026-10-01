"""Public-safe process and aggregate data health routes."""

from collections.abc import Callable

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from historian.api.schemas.health import (
    PublicDataHealth,
    PublicHealthCount,
    PublicLifecycleHealth,
    PublicLiveness,
    PublicReadiness,
    PublicRequiredStreams,
    PublicStaticSelectionHealth,
    PublicStorageHealth,
    PublicStreamHealth,
    PublicWorkerHealth,
)
from historian.runtime.data_health import project_data_health, project_readiness
from historian.runtime.models import LifecycleHealthSnapshot, WorkerHealthSnapshot
from historian.runtime.readiness import ReadinessRegistry

_NO_STORE = {"Cache-Control": "no-store"}


def create_health_router(
    readiness: ReadinessRegistry,
    worker_health: Callable[[], WorkerHealthSnapshot] | None = None,
    lifecycle_health: Callable[[], LifecycleHealthSnapshot] | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/health", tags=["health"])

    @router.get("/live", response_model=None)
    async def live() -> JSONResponse:
        return _response(PublicLiveness())

    @router.get("/ready", response_model=None)
    async def ready() -> JSONResponse:
        projection = project_readiness(await readiness.operational_snapshot())
        body = PublicReadiness(
            status=projection.status,  # type: ignore[arg-type]
            startup_phase=projection.startup_phase,  # type: ignore[arg-type]
            checked_at=projection.checked_at,
            required_streams=PublicRequiredStreams(
                current=projection.required_streams.current,
                total=projection.required_streams.total,
            ),
            blockers=tuple(
                PublicHealthCount(code=item.code, count=item.count) for item in projection.blockers
            ),
        )
        status_code = 200 if projection.status == "ready" else 503
        return _response(body, status_code=status_code)

    @router.get("/data", response_model=None)
    async def data() -> JSONResponse:
        workers = worker_health() if worker_health is not None else WorkerHealthSnapshot()
        lifecycle = lifecycle_health() if lifecycle_health is not None else None
        projection = project_data_health(await readiness.operational_snapshot(), workers, lifecycle)
        body = PublicDataHealth(
            status=projection.status,  # type: ignore[arg-type]
            checked_at=projection.checked_at,
            streams=PublicStreamHealth(
                required_current=projection.streams.required_current,
                required_total=projection.streams.required_total,
                optional_current=projection.streams.optional_current,
                optional_total=projection.streams.optional_total,
                unresolved_gaps=projection.streams.unresolved_gaps,
            ),
            workers=PublicWorkerHealth(
                running=projection.workers.running,
                retrying=projection.workers.retrying,
                failed=projection.workers.failed,
            ),
            issues=tuple(
                PublicHealthCount(code=item.code, count=item.count) for item in projection.issues
            ),
            storage=PublicStorageHealth(
                archive_disk_pressure=projection.storage.archive_disk_pressure,
                export_disk_pressure=projection.storage.export_disk_pressure,
                abandoned_export_directories=(projection.storage.abandoned_export_directories),
            ),
            lifecycle=PublicLifecycleHealth(
                runtime_profile=projection.lifecycle.runtime_profile,
                training_export_profile=projection.lifecycle.training_export_profile,
                raw_trade_collector=projection.lifecycle.raw_trade_collector,
                static_cutoff_status=projection.lifecycle.static_cutoff_status,
                evaluation_time=projection.lifecycle.evaluation_time,
                common_static_end=projection.lifecycle.common_static_end,
                selection_count=projection.lifecycle.selection_count,
                selection_static_cutoffs=tuple(
                    PublicStaticSelectionHealth(
                        static_end=item.static_end,
                        constrains_common_end=item.constrains_common_end,
                        state=item.state,
                    )
                    for item in projection.lifecycle.selection_static_cutoffs
                ),
                daily_archive_grace_seconds=(
                    projection.lifecycle.daily_archive_grace_seconds
                ),
                monthly_archive_grace_seconds=(
                    projection.lifecycle.monthly_archive_grace_seconds
                ),
            ),
        )
        return _response(body)

    return router


def _response(
    model: PublicLiveness | PublicReadiness | PublicDataHealth,
    *,
    status_code: int = 200,
) -> JSONResponse:
    return JSONResponse(
        model.model_dump(mode="json"),
        status_code=status_code,
        headers=_NO_STORE,
    )
