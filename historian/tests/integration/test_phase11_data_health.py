from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from historian.api.routes.health import create_health_router
from historian.config import Settings
from historian.db.pool import Database
from historian.domain.exports import CandleExportSelection, StatisticsExportSelection
from historian.domain.lifecycle import RuntimeProfile
from historian.runtime.models import LifecycleHealthSnapshot, WorkerHealthSnapshot
from historian.runtime.providers import load_provider_configuration
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.trade_runtime import Phase6TradeRuntime
from historian.services.static_cutoffs import StaticCutoffService

NOW = datetime(2026, 9, 30, 12, 35, tzinfo=UTC)
STATIC_END = datetime(2026, 9, 27, tzinfo=UTC)


class StaticCutoffReaderFake:
    def __init__(self) -> None:
        self.available = True

    async def latest_closed_candle_end(
        self, _selection: CandleExportSelection, _cutoff: datetime
    ) -> datetime | None:
        return STATIC_END if self.available else None

    async def latest_final_statistics_end(
        self, _selection: StatisticsExportSelection, _cutoff: datetime
    ) -> datetime | None:
        return STATIC_END if self.available else None


def settings() -> Settings:
    return Settings(
        database_url="postgresql://unused",
        api_key="unused",
        provider_config_path=Path("unused"),
        mcp_allowed_hosts=("localhost",),
        runtime_profile=RuntimeProfile.TRAINING_V1,
    )


def runtime(reader: StaticCutoffReaderFake | None = None) -> Phase6TradeRuntime:
    configuration = load_provider_configuration(
        Path(__file__).parents[2] / "providers.example.json"
    )
    configured = settings()
    return Phase6TradeRuntime(
        Database("postgresql://unused", min_size=1, max_size=1, command_timeout=1),
        configuration,
        configured,
        ReadinessRegistry(recovery_stable_seconds=0),
        static_cutoffs=StaticCutoffService(
            reader or StaticCutoffReaderFake(), configured.static_policy, clock=lambda: NOW
        ),
    )


async def ready_registry() -> ReadinessRegistry:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    for component in ("database", "schema", "mcp_runtime", "supervisor"):
        await registry.register_component(component, required=True)
        await registry.set_component(component, healthy=True)
    await registry.evaluate(NOW)
    return registry


@pytest.mark.asyncio
async def test_training_health_exposes_static_cutoffs_without_raw_worker_failure() -> None:
    actual = runtime()
    await actual.refresh_lifecycle_health()
    lifecycle = actual.lifecycle_health_snapshot()

    assert lifecycle.runtime_profile is RuntimeProfile.TRAINING_V1
    assert lifecycle.training_export_profile == "training_full_v1"
    assert lifecycle.raw_trade_collector == "intentionally_disabled"
    assert lifecycle.static_cutoff_status == "current"
    assert lifecycle.evaluation_time == NOW
    assert lifecycle.common_static_end == STATIC_END
    assert lifecycle.selection_count == 15
    assert len(lifecycle.selection_static_cutoffs) == 15
    constraining = tuple(
        item for item in lifecycle.selection_static_cutoffs if item.constrains_common_end
    )
    assert len(constraining) == 6
    assert all(item.static_end == STATIC_END for item in constraining)
    assert all(item.state.value == "static" for item in lifecycle.selection_static_cutoffs)

    registry = await ready_registry()
    app = FastAPI()
    app.include_router(
        create_health_router(
            registry,
            worker_health=lambda: WorkerHealthSnapshot(running=6),
            lifecycle_health=lambda: lifecycle,
        )
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.get("/health/data")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "healthy"
    assert body["workers"] == {"running": 6, "retrying": 0, "failed": 0}
    assert body["issues"] == []
    assert body["lifecycle"]["runtime_profile"] == "training_v1"
    assert body["lifecycle"]["raw_trade_collector"] == "intentionally_disabled"
    assert body["lifecycle"]["static_cutoff_status"] == "current"
    assert body["lifecycle"]["common_static_end"] == "2026-09-27T00:00:00.000000Z"
    assert body["lifecycle"]["selection_count"] == 15
    serialized = str(body)
    assert "BTCUSDT" not in serialized
    assert "ETHUSDT" not in serialized
    assert "SOLUSDT" not in serialized
    assert "postgresql://" not in serialized
    assert "provider_config_path" not in serialized


def test_lifecycle_health_defaults_are_public_safe() -> None:
    snapshot = LifecycleHealthSnapshot(
        runtime_profile=RuntimeProfile.NORMAL,
        training_export_profile="training_full_v1",
        raw_trade_collector="enabled",
    )

    assert snapshot.static_cutoff_status == "pending"
    assert snapshot.common_static_end is None
    assert snapshot.selection_static_cutoffs == ()


@pytest.mark.asyncio
async def test_failed_cutoff_refresh_clears_stale_snapshot_and_degrades_health() -> None:
    reader = StaticCutoffReaderFake()
    actual = runtime(reader)
    await actual.refresh_lifecycle_health()
    assert actual.lifecycle_health_snapshot().static_cutoff_status == "current"

    reader.available = False
    await actual.refresh_lifecycle_health()
    lifecycle = actual.lifecycle_health_snapshot()

    assert lifecycle.static_cutoff_status == "unavailable"
    assert lifecycle.evaluation_time is None
    assert lifecycle.common_static_end is None
    assert lifecycle.selection_count == 0
    assert lifecycle.selection_static_cutoffs == ()

    registry = await ready_registry()
    app = FastAPI()
    app.include_router(
        create_health_router(
            registry,
            lifecycle_health=lambda: lifecycle,
        )
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.get("/health/data")

    assert response.status_code == 200
    assert response.json()["status"] == "degraded"
    assert response.json()["issues"] == [
        {"code": "static_cutoff_unavailable", "count": 1}
    ]
