import asyncio
import os
from pathlib import Path

import asyncpg
import pytest

from historian.app import create_app
from historian.config import Settings
from historian.db.migrations import MigrationError, MigrationRunner
from historian.runtime.providers import (
    ProviderConfigError,
    ProviderConfiguration,
    ProviderRegistry,
)

from ..helpers.runtime import FakeProvider


def settings(dsn: str) -> Settings:
    return Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "test-api-key",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "readiness_recovery_stable_seconds": 0,
            "provider_retry_initial_seconds": 1,
            "provider_retry_max_seconds": 1,
            "mcp_allowed_hosts": ["testserver"],
        }
    )


async def reset_database(dsn: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await connection.close()


@pytest.mark.database
@pytest.mark.asyncio
async def test_lifespan_auto_migrates_before_starting_provider() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    await reset_database(dsn)
    provider = FakeProvider()
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    app = create_app(settings=settings(dsn), provider_registry=registry)

    async with app.router.lifespan_context(app):
        for _ in range(30):
            if provider.calls:
                break
            await asyncio.sleep(0)
        connection = await asyncpg.connect(dsn)
        try:
            assert await connection.fetchval("SELECT count(*) FROM schema_migrations") == 10
        finally:
            await connection.close()
        assert provider.calls[:2] == ["live_enter", "catch_up"]
        assert "component_unhealthy:mcp_runtime" not in app.state.readiness.snapshot().blockers

    assert provider.live_active is False
    assert app.state.supervisor.pending_count == 0


@pytest.mark.database
@pytest.mark.asyncio
async def test_checksum_failure_is_fatal_before_provider_io() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    await reset_database(dsn)
    connection = await asyncpg.connect(dsn)
    try:
        await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
        await connection.execute("UPDATE schema_migrations SET sha256=$1 WHERE version=6", "0" * 64)
    finally:
        await connection.close()
    provider = FakeProvider()
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    app = create_app(settings=settings(dsn), provider_registry=registry)

    try:
        with pytest.raises(MigrationError, match="checksum"):
            async with app.router.lifespan_context(app):
                pass
        assert provider.calls == []
    finally:
        await reset_database(dsn)
        connection = await asyncpg.connect(dsn)
        try:
            await MigrationRunner(Path(__file__).parents[2] / "migrations").run(connection)
        finally:
            await connection.close()


def test_each_app_factory_creates_a_fresh_mcp_runtime() -> None:
    dsn = "postgresql://historian:historian-dev@localhost:5432/historian"
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: FakeProvider())

    first = create_app(settings=settings(dsn), provider_registry=registry)
    second = create_app(settings=settings(dsn), provider_registry=registry)

    assert first.state.mcp.server is not second.state.mcp.server
    assert first.state.mcp.server.session_manager is not second.state.mcp.server.session_manager


@pytest.mark.database
@pytest.mark.asyncio
async def test_unknown_adapter_is_fatal_configuration_error() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    app = create_app(settings=settings(dsn), provider_registry=ProviderRegistry())

    with pytest.raises(ProviderConfigError, match="unknown_provider_adapter"):
        async with app.router.lifespan_context(app):
            pass


@pytest.mark.database
@pytest.mark.asyncio
async def test_enabled_provider_requires_explicit_production_composition() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    await reset_database(dsn)
    app = create_app(settings=settings(dsn))

    with pytest.raises(ProviderConfigError, match="^provider_composition_required$"):
        async with app.router.lifespan_context(app):
            pass


@pytest.mark.database
@pytest.mark.asyncio
async def test_provider_composition_runs_with_lifespan_owned_database() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    await reset_database(dsn)
    provider = FakeProvider()
    composed_databases: list[object] = []

    def compose(database: object, configuration: ProviderConfiguration) -> ProviderRegistry:
        assert configuration.providers[0].adapter == "fake"
        composed_databases.append(database)
        registry = ProviderRegistry()
        registry.register("fake", lambda _spec, _credentials: provider)
        return registry

    app = create_app(settings=settings(dsn), provider_composition=compose)

    async with app.router.lifespan_context(app):
        for _ in range(30):
            if provider.calls:
                break
            await asyncio.sleep(0)
        assert len(composed_databases) == 1
        assert provider.calls[:2] == ["live_enter", "catch_up"]


@pytest.mark.database
@pytest.mark.asyncio
async def test_phase5_api_only_compose_config_starts_without_fake_ingestion() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    await reset_database(dsn)
    phase5_settings = settings(dsn).model_copy(
        update={"provider_config_path": Path(__file__).parents[2] / "providers.phase5.json"}
    )
    app = create_app(settings=phase5_settings)

    async with app.router.lifespan_context(app):
        for _ in range(30):
            if app.state.readiness.snapshot().ready:
                break
            await asyncio.sleep(0)
        snapshot = app.state.readiness.snapshot()
        assert snapshot.ready is True
        assert snapshot.required_streams_total == 0
        assert app.state.supervisor.pending_count == 2
