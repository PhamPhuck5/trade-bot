"""Runtime readiness and MCP lifecycle regressions."""

import asyncio
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest

from historian.config import Settings
from historian.db.pool import Database
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp
from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.readiness import ReadinessRegistry
from historian.services.queries import MarketDataService


@pytest.mark.asyncio
async def test_required_hot_gap_and_poll_staleness_revoke_readiness() -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    readiness = ReadinessRegistry(recovery_stable_seconds=0)
    await readiness.register_stream(StreamRequirement("candle", "binance", True, 120, 30))
    await readiness.register_stream(StreamRequirement("funding", "binance", True, 300, 30, 300))
    await readiness.register_stream(StreamRequirement("open_interest", "binance", True, 60, 30, 60))
    await readiness.register_stream(StreamRequirement("optional", "binance", False, 60, 30))
    current = StreamProgress(StreamPhase.CURRENT, True, True, True, now, now, now, None)
    for key in ("candle", "funding", "open_interest"):
        await readiness.update_stream(key, current)
    assert (await readiness.evaluate(now)).ready

    await readiness.set_hot_gaps(frozenset({"candle"}))
    assert not (await readiness.evaluate(now)).ready
    await readiness.set_hot_gaps(frozenset())
    assert (await readiness.evaluate(now)).ready

    await readiness.update_stream(
        "optional",
        StreamProgress(
            StreamPhase.FAILED, False, False, False, None, None, None, "provider_unavailable"
        ),
    )
    assert (await readiness.evaluate(now)).ready
    assert readiness.data_health().status == "degraded"

    await readiness.degrade("archive_bootstrap_pending", ("archive_bootstrap_pending",))
    assert (await readiness.evaluate(now)).ready
    assert not (await readiness.evaluate(now + timedelta(seconds=91))).ready


def _mcp_settings() -> Settings:
    return Settings.model_validate(
        {
            "database_url": "postgresql://u:p@localhost/db",
            "api_key": "secret",
            "provider_config_path": Path("providers.json"),
            "mcp_allowed_hosts": ["testserver"],
        }
    )


@pytest.mark.asyncio
async def test_fresh_mcp_instances_each_mount_exactly_eleven_tools_once() -> None:
    first = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, object()),
        ),
        _mcp_settings(),
    )
    second = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, object()),
        ),
        _mcp_settings(),
    )

    first_names = [tool.name for tool in await first.server.list_tools()]
    second_names = [tool.name for tool in await second.server.list_tools()]
    assert len(first_names) == len(set(first_names)) == 11
    assert second_names == first_names
    assert first.server is not second.server


@pytest.mark.asyncio
async def test_one_mcp_session_manager_cannot_be_started_twice() -> None:
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, object()),
        ),
        _mcp_settings(),
    )

    async with mounted.server.session_manager.run():
        pass
    with pytest.raises(RuntimeError, match="can only be called once"):
        async with mounted.server.session_manager.run():
            pass


@pytest.mark.database
@pytest.mark.asyncio
async def test_shutdown_pool_waits_for_active_database_read_before_close() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    database = Database(dsn, min_size=1, max_size=2, command_timeout=5)
    await database.connect()
    acquired = asyncio.Event()
    release = asyncio.Event()

    async def active_read() -> None:
        async with database.acquire() as db:
            assert await db.fetchval("SELECT 1") == 1
            acquired.set()
            await release.wait()

    reader = asyncio.create_task(active_read())
    await asyncio.wait_for(acquired.wait(), timeout=2)
    shutdown = asyncio.create_task(database.close())
    await asyncio.sleep(0.05)
    assert shutdown.done() is False

    release.set()
    await asyncio.wait_for(reader, timeout=2)
    await asyncio.wait_for(shutdown, timeout=2)
    assert await database.is_available() is False
