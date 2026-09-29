import asyncio
import os

import httpx
import pytest

from historian.app import create_app
from historian.runtime.providers import ProviderRegistry

from ..helpers.runtime import FakeProvider
from .test_startup_lifecycle import reset_database, settings


@pytest.mark.database
async def test_lifespan_supervises_cold_work_after_migration_without_blocking_api() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    await reset_database(dsn)
    provider = FakeProvider()
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    started = asyncio.Event()
    stopped = asyncio.Event()

    def jobs(database, configuration, readiness):
        async def archive() -> None:
            async with database.acquire() as connection:
                assert await connection.fetchval("SELECT count(*) FROM schema_migrations") == 10
            await readiness.degrade("archive_disk_pressure", ("archive_disk_pressure",))
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        return (("archive", archive, 60),)

    app = create_app(
        settings=settings(dsn), provider_registry=registry, background_jobs_factory=jobs
    )
    async with app.router.lifespan_context(app):
        async with asyncio.timeout(3):
            await started.wait()
        assert app.state.supervisor.pending_count == 4
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            assert (await client.get("/health/live")).status_code == 200
            data = (await client.get("/health/data")).json()
            assert data["status"] == "degraded"
            assert "archive_disk_pressure" in {issue["code"] for issue in data["issues"]}
            assert "feeds" not in data
    assert stopped.is_set()
    assert not provider.live_active
    assert app.state.supervisor.pending_count == 0
