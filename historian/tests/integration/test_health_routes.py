from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import httpx
import pytest
from fastapi import FastAPI

from historian.api.routes.health import create_health_router
from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.readiness import ReadinessRegistry

NOW = datetime(2026, 9, 20, tzinfo=UTC)
DENIED_KEYS = {
    "provider_id",
    "stream_key",
    "symbol",
    "uuid",
    "path",
    "source_url",
    "dsn",
    "exception",
    "last_error",
}


async def health_app(*, ready: bool) -> tuple[FastAPI, ReadinessRegistry]:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    for name in ("database", "schema", "mcp_runtime", "supervisor"):
        await registry.register_component(name, required=True)
        await registry.set_component(name, healthy=True)
    requirement = StreamRequirement(
        "private-provider:spot:BTCUSDT:agg_trade",
        "private-provider",
        True,
        30,
        5,
    )
    await registry.register_stream(requirement)
    if ready:
        await registry.update_stream(
            requirement.stream_key,
            StreamProgress(StreamPhase.CURRENT, True, True, True, NOW, NOW, NOW, None),
        )
    await registry.evaluate(NOW)
    app = FastAPI()
    app.include_router(create_health_router(registry))
    return app, registry


def assert_no_denied_keys(value: object) -> None:
    if isinstance(value, Mapping):
        assert DENIED_KEYS.isdisjoint(value)
        for nested in value.values():
            assert_no_denied_keys(nested)
    elif isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        for nested in value:
            assert_no_denied_keys(nested)


@pytest.mark.asyncio
async def test_live_health_has_exact_versioned_no_store_response() -> None:
    app, _registry = await health_app(ready=False)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/health/live")

    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "no-store"
    assert response.json() == {"version": 1, "status": "alive"}


@pytest.mark.asyncio
async def test_ready_health_has_exact_status_schema_and_deterministic_time() -> None:
    not_ready_app, _registry = await health_app(ready=False)
    ready_app, _registry = await health_app(ready=True)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=not_ready_app), base_url="http://test"
    ) as client:
        not_ready = await client.get("/health/ready")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=ready_app), base_url="http://test"
    ) as client:
        ready = await client.get("/health/ready")

    assert not_ready.status_code == 503
    assert not_ready.headers["Cache-Control"] == "no-store"
    assert not_ready.json() == {
        "version": 1,
        "status": "not_ready",
        "startup_phase": "catching_up",
        "checked_at": "2026-09-20T00:00:00.000000Z",
        "required_streams": {"current": 0, "total": 1},
        "blockers": [{"code": "required_stream_not_subscribed", "count": 1}],
    }
    assert ready.status_code == 200
    assert ready.headers["Cache-Control"] == "no-store"
    assert ready.json() == {
        "version": 1,
        "status": "ready",
        "startup_phase": "serving",
        "checked_at": "2026-09-20T00:00:00.000000Z",
        "required_streams": {"current": 1, "total": 1},
        "blockers": [],
    }


@pytest.mark.asyncio
async def test_data_health_has_exact_aggregate_schema_and_recursive_privacy() -> None:
    app, registry = await health_app(ready=True)
    await registry.register_stream(
        StreamRequirement("private-provider:spot:ETHUSDT:candle", "private-provider", False, 30, 5)
    )
    await registry.update_stream(
        "private-provider:spot:ETHUSDT:candle",
        StreamProgress(
            StreamPhase.FAILED,
            True,
            False,
            False,
            None,
            None,
            NOW,
            "https://upstream.invalid/?token=seed-secret",
        ),
    )
    await registry.set_storage_details(
        {
            "gaps": [{"reason_code": "unresolved_gap", "count": 2}],
            "path": "C:/secret/export",
            "source_url": "https://upstream.invalid/?token=seed-secret",
        }
    )
    await registry.evaluate(NOW)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/health/data")

    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "no-store"
    body = response.json()
    assert body == {
        "version": 1,
        "status": "degraded",
        "checked_at": "2026-09-20T00:00:00.000000Z",
        "streams": {
            "required_current": 1,
            "required_total": 1,
            "optional_current": 0,
            "optional_total": 1,
            "unresolved_gaps": 2,
        },
        "workers": {"running": 0, "retrying": 0, "failed": 0},
        "issues": [
            {"code": "historical_gap_unresolved", "count": 2},
            {"code": "optional_stream_failed", "count": 1},
        ],
            "storage": {
                "archive_disk_pressure": False,
                "export_disk_pressure": False,
                "abandoned_export_directories": 0,
            },
            "lifecycle": {
                "runtime_profile": "normal",
                "training_export_profile": "training_full_v1",
                "raw_trade_collector": "enabled",
                "static_cutoff_status": "pending",
                "evaluation_time": None,
                "common_static_end": None,
                "selection_count": 0,
                "selection_static_cutoffs": [],
                "daily_archive_grace_seconds": 0,
                "monthly_archive_grace_seconds": 0,
            },
        }
    assert_no_denied_keys(body)
    assert "seed-secret" not in response.text
    assert "private-provider" not in response.text
    assert "BTCUSDT" not in response.text


@pytest.mark.asyncio
async def test_health_routes_are_unauthenticated() -> None:
    app, _registry = await health_app(ready=False)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        responses = [
            await client.get(path) for path in ("/health/live", "/health/ready", "/health/data")
        ]

    assert [response.status_code for response in responses] == [200, 503, 200]
    assert all(response.status_code != 401 for response in responses)
