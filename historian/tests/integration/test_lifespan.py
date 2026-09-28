"""Runtime readiness and MCP lifecycle regressions."""

import asyncio
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import asyncpg
import httpx
import httpx2
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from historian.app import create_app
from historian.config import Settings
from historian.db.pool import Database
from historian.lifespan import _fix_exception_context
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp
from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.providers import ProviderRegistry
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.supervisor import Supervisor
from historian.services.queries import MarketDataService
from tests.helpers.runtime import FakeProvider


def test_exception_context_fix_preserves_existing_chain_and_avoids_cycles() -> None:
    active = ValueError("active")
    replacement = LookupError("replacement")
    bridge = OSError("existing bridge")
    replacement.__context__ = bridge
    bridge.__context__ = active

    _fix_exception_context(replacement, active, frame_exception=None)

    assert replacement.__context__ is bridge
    assert bridge.__context__ is active

    cyclic_active = ValueError("cyclic active")
    cyclic_replacement = LookupError("already in active chain")
    cyclic_active.__context__ = cyclic_replacement

    _fix_exception_context(cyclic_replacement, cyclic_active, frame_exception=None)

    assert cyclic_active.__context__ is cyclic_replacement
    assert cyclic_replacement.__context__ is None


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


@pytest.mark.database
@pytest.mark.asyncio
async def test_cancelled_pool_close_terminates_and_propagates_cancellation() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    database = Database(dsn, min_size=1, max_size=1, command_timeout=5)
    await database.connect()
    pool = database._pool
    assert pool is not None
    lease = database.acquire()
    await lease.__aenter__()
    shutdown = asyncio.create_task(database.close(grace_period=30))
    try:
        for _ in range(100):
            if pool.is_closing():
                break
            await asyncio.sleep(0.01)
        assert pool.is_closing()
        shutdown.cancel()
        with pytest.raises(asyncio.CancelledError):
            await shutdown
        assert pool.is_closing()
        assert await database.is_available() is False
    finally:
        if not shutdown.done():
            shutdown.cancel()
            await asyncio.gather(shutdown, return_exceptions=True)
        pool.terminate()
        await lease.__aexit__(None, None, None)


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize("transport", ["rest", "mcp"])
async def test_app_shutdown_bounds_stuck_rest_and_mcp_queries(
    transport: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    reset = await asyncpg.connect(dsn)
    try:
        await reset.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await reset.close()
    provider = FakeProvider(frontier=datetime.now(UTC))
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "shutdown-test-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
            "shutdown_timeout_seconds": 1,
        }
    )
    app = create_app(settings=settings, provider_registry=registry)
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    request_task: asyncio.Task[object] | None = None
    pool = None
    lifespan_exited = False
    try:
        for _ in range(200):
            if app.state.readiness.snapshot().ready:
                break
            await asyncio.sleep(0.01)
        assert app.state.readiness.snapshot().ready is True
        async with app.state.database.acquire() as db:
            instrument_id = await db.fetchval(
                "INSERT INTO instruments(exchange,market_type,symbol,exchange_symbol,"
                "base_asset,quote_asset,status) VALUES('fake','spot','BTCUSDT','BTCUSDT',"
                "'BTC','USDT','TRADING') RETURNING id"
            )
            await db.execute(
                "INSERT INTO raw_trade_retention_state(instrument_id,retained_from) "
                "VALUES($1,clock_timestamp() - interval '1 hour')",
                instrument_id,
            )

        entered_repository = asyncio.Event()
        repository = app.state.market_data_service._queries._repository

        async def held_repository_read(*_args: object) -> list[object]:
            async with app.state.database.acquire() as connection:
                entered_repository.set()
                return await connection.fetch("SELECT clock_timestamp() FROM pg_sleep(30)")

        monkeypatch.setattr(repository, "read_trades", held_repository_read)
        start = datetime.now(UTC) - timedelta(minutes=1)
        end = datetime.now(UTC) + timedelta(minutes=1)
        query = {
            "exchange": "fake",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "start": start.isoformat(),
            "end": end.isoformat(),
        }
        if transport == "rest":
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://testserver"
            ) as client:
                request_task = asyncio.create_task(
                    client.get(
                        "/v1/trades",
                        params=query,
                        headers={"Authorization": "Bearer shutdown-test-secret"},
                    )
                )
                try:
                    await asyncio.wait_for(entered_repository.wait(), timeout=2)
                except TimeoutError:
                    assert request_task.done(), "REST query did not enter the repository"
                    response = request_task.result()
                    raise AssertionError(
                        f"REST query returned before repository read: {response.status_code}"
                    ) from None
                pool = app.state.database._pool
                assert pool is not None
                loop = asyncio.get_running_loop()
                began = loop.time()
                async with asyncio.timeout(2):
                    await lifespan.__aexit__(None, None, None)
                lifespan_exited = True
                elapsed = loop.time() - began
                assert 0.9 <= elapsed < 1.5
                assert pool.is_closing()
                try:
                    await asyncio.wait_for(request_task, timeout=1)
                except Exception:
                    pass
                assert request_task.done()
                shutdown_log = capsys.readouterr().err
                assert '"event":"database_pool_shutdown_timeout"' in shutdown_log
                assert "shutdown-test-secret" not in shutdown_log
                assert "phase7-test-only" not in shutdown_log
                assert app.state.supervisor.pending_count == 0
        else:

            async def call_mcp_tool() -> object:
                async with httpx2.AsyncClient(
                    transport=httpx2.ASGITransport(app=app),
                    base_url="http://testserver",
                    headers={"Authorization": "Bearer shutdown-test-secret"},
                ) as mcp_http:
                    async with streamable_http_client(
                        "http://testserver/mcp", http_client=mcp_http
                    ) as streams:
                        async with ClientSession(*streams) as client:
                            await client.initialize()
                            return await client.call_tool(
                                "get_trades",
                                {
                                    "exchange": "fake",
                                    "market_type": "spot",
                                    "symbol": "BTCUSDT",
                                    "start": start.isoformat(),
                                    "end": end.isoformat(),
                                },
                            )

            request_task = asyncio.create_task(call_mcp_tool())
            try:
                await asyncio.wait_for(entered_repository.wait(), timeout=2)
            except TimeoutError:
                assert request_task.done(), "MCP query did not enter the repository"
                raise AssertionError(
                    f"MCP query returned before repository read: {request_task.result()}"
                ) from None
            pool = app.state.database._pool
            assert pool is not None
            loop = asyncio.get_running_loop()
            began = loop.time()
            async with asyncio.timeout(2):
                await lifespan.__aexit__(None, None, None)
            lifespan_exited = True
            assert loop.time() - began < 1.5
            assert pool.is_closing()
            try:
                await asyncio.wait_for(request_task, timeout=1)
            except Exception:
                pass
            assert request_task.done()
            assert app.state.supervisor.pending_count == 0
    finally:
        if pool is not None and not pool.is_closing():
            pool.terminate()
        if request_task is not None and not request_task.done():
            request_task.cancel()
            await asyncio.gather(request_task, return_exceptions=True)
        if not lifespan_exited:
            await lifespan.__aexit__(None, None, None)


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize("exit_mode", ["stuck", "slow"])
async def test_runtime_teardown_shares_deadline_and_resumes_remaining_contexts(
    exit_mode: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    reset = await asyncpg.connect(dsn)
    try:
        await reset.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await reset.close()

    hanging_canceled = asyncio.Event()
    following_canceled = asyncio.Event()
    events: list[str] = []
    never = asyncio.Event()

    class HangingContext:
        async def __aenter__(self) -> object:
            events.append("hanging_enter")
            return self

        async def __aexit__(self, *_exc: object) -> bool:
            events.append("hanging_exit")
            try:
                if exit_mode == "stuck":
                    await never.wait()
                else:
                    await asyncio.sleep(5)
            except asyncio.CancelledError:
                hanging_canceled.set()
                raise
            return False

    class FollowingContext:
        async def __aenter__(self) -> object:
            events.append("following_enter")
            return self

        async def __aexit__(self, *_exc: object) -> bool:
            events.append("following_exit")
            try:
                await never.wait()
            except asyncio.CancelledError:
                following_canceled.set()
                raise
            return False

    provider = FakeProvider(frontier=datetime.now(UTC))
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "runtime-exit-test-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
            "shutdown_timeout_seconds": 1,
        }
    )
    app = create_app(
        settings=settings,
        provider_registry=registry,
        runtime_contexts=(FollowingContext, HangingContext),
    )
    original_close = Database.close
    close_grace_periods: list[float | None] = []

    async def tracked_close(database: Database, *, grace_period: float | None = None) -> None:
        events.append("database_close")
        close_grace_periods.append(grace_period)
        await original_close(database, grace_period=grace_period)

    monkeypatch.setattr(Database, "close", tracked_close)
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    began = asyncio.get_running_loop().time()
    async with asyncio.timeout(2):
        await lifespan.__aexit__(None, None, None)
    elapsed = asyncio.get_running_loop().time() - began

    assert elapsed < 1.5
    assert hanging_canceled.is_set()
    assert following_canceled.is_set()
    assert events.index("hanging_exit") < events.index("following_exit")
    assert events.index("following_exit") < events.index("database_close")
    assert events.count("hanging_exit") == 1
    assert events.count("following_exit") == 1
    assert events.count("database_close") == 1
    assert len(close_grace_periods) == 1
    assert close_grace_periods[0] is not None and close_grace_periods[0] <= 0.05
    assert await app.state.database.is_available() is False
    log_output = capsys.readouterr().err
    assert "runtime_context_teardown_timeout" in log_output
    assert "StreamableHTTP session manager shutting down" in log_output
    assert "runtime-exit-test-secret" not in log_output
    assert "phase7-test-only" not in log_output


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exit_behavior", ["suppress", "replace", "suppress_then_replace", "traceback_change"]
)
async def test_runtime_context_exit_preserves_exception_suppression_and_replacement(
    exit_behavior: str,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    reset = await asyncpg.connect(dsn)
    try:
        await reset.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await reset.close()
    seen: list[tuple[type[BaseException] | None, BaseException | None]] = []
    after_suppression = LookupError("failure after suppression")

    class ObserveContext:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            _tb: object,
        ) -> bool:
            assert _tb is (exc.__traceback__ if exc is not None else None)
            seen.append((exc_type, exc))
            if exit_behavior == "suppress_then_replace":
                raise after_suppression
            return False

    class ChangeContext:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            _tb: object,
        ) -> bool:
            seen.append((exc_type, exc))
            if exit_behavior in {"suppress", "suppress_then_replace"}:
                return True
            if exit_behavior == "traceback_change":
                assert exc is not None
                exc.__traceback__ = None
                return False
            raise LookupError("replacement failure")

    provider = FakeProvider(frontier=datetime.now(UTC))
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "runtime-exit-test-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
            "shutdown_timeout_seconds": 1,
        }
    )
    app = create_app(
        settings=settings,
        provider_registry=registry,
        runtime_contexts=(ObserveContext, ChangeContext),
    )
    lifespan = app.router.lifespan_context(app)
    if exit_behavior == "suppress":
        async with lifespan:
            raise ValueError("body failure")
    else:
        with pytest.raises(ExceptionGroup):
            async with lifespan:
                raise ValueError("body failure")

    expected_exception_types = {
        "replace": [ValueError, LookupError],
        "traceback_change": [ValueError, ValueError],
        "suppress": [ValueError, None],
        "suppress_then_replace": [ValueError, None],
    }[exit_behavior]
    assert [item[0] for item in seen] == expected_exception_types
    assert isinstance(seen[0][1], ValueError)
    if exit_behavior == "replace":
        assert isinstance(seen[1][1], LookupError)
    if exit_behavior == "suppress_then_replace":
        assert after_suppression.__context__ is None


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize("body_fails", [False, True])
async def test_nested_exit_replacements_preserve_original_exception_chain(
    body_fails: bool,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    reset = await asyncpg.connect(dsn)
    try:
        await reset.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await reset.close()
    body_error = ValueError("body failure")
    inner_error = LookupError("inner exit failure")
    outer_error = RuntimeError("outer exit failure")
    seen: list[tuple[str, BaseException | None]] = []

    class OuterReplacementContext:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(self, _type: object, exc: BaseException | None, _tb: object) -> bool:
            assert exc is not None and _type is type(exc) and _tb is exc.__traceback__
            seen.append(("outer", exc))
            raise outer_error

    class InnerReplacementContext:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(self, _type: object, exc: BaseException | None, _tb: object) -> bool:
            assert (_type, _tb) == (
                (type(exc), exc.__traceback__) if exc is not None else (None, None)
            )
            seen.append(("inner", exc))
            raise inner_error

    provider = FakeProvider(frontier=datetime.now(UTC))
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "runtime-exit-test-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
            "shutdown_timeout_seconds": 1,
        }
    )
    app = create_app(
        settings=settings,
        provider_registry=registry,
        runtime_contexts=(OuterReplacementContext, InnerReplacementContext),
    )
    with pytest.raises(ExceptionGroup) as caught:
        async with app.router.lifespan_context(app):
            if body_fails:
                raise body_error

    assert seen == [("inner", body_error if body_fails else None), ("outer", inner_error)]
    assert inner_error.__context__ is (body_error if body_fails else None)
    assert outer_error.__context__ is inner_error
    assert inner_error.__context__ is not outer_error
    assert caught.value.__context__ is outer_error
    assert await app.state.database.is_available() is False


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize("failure_source", ["readiness", "stopping", "supervisor", "database"])
async def test_shutdown_failure_replacements_keep_active_exception_chain(
    failure_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    reset = await asyncpg.connect(dsn)
    try:
        await reset.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await reset.close()
    body_error = ValueError("body failure")
    cleanup_error = LookupError(f"{failure_source} shutdown failure")
    seen: list[BaseException | None] = []

    class ObserveContext:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(self, _type: object, exc: BaseException | None, _tb: object) -> bool:
            seen.append(exc)
            return False

    provider = FakeProvider(frontier=datetime.now(UTC))
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "runtime-exit-test-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
            "shutdown_timeout_seconds": 1,
        }
    )
    app = create_app(
        settings=settings,
        provider_registry=registry,
        runtime_contexts=(ObserveContext,),
    )
    if failure_source in {"readiness", "stopping"}:
        original_set_phase = app.state.readiness.set_startup_phase

        async def fail_set_phase(phase: object) -> None:
            if phase.name == ("FAILED" if failure_source == "readiness" else "STOPPING"):
                raise cleanup_error
            await original_set_phase(phase)

        monkeypatch.setattr(app.state.readiness, "set_startup_phase", fail_set_phase)
    elif failure_source == "supervisor":
        original_stop = Supervisor.stop

        async def fail_supervisor_stop(
            _supervisor: Supervisor,
            *,
            timeout: float,  # noqa: ASYNC109
        ) -> None:
            await original_stop(_supervisor, timeout=timeout)
            raise cleanup_error

        monkeypatch.setattr(Supervisor, "stop", fail_supervisor_stop)
    else:
        original_close = Database.close

        async def fail_database_close(
            database: Database, *, grace_period: float | None = None
        ) -> None:
            await original_close(database, grace_period=grace_period)
            raise cleanup_error

        monkeypatch.setattr(Database, "close", fail_database_close)

    final_error: BaseException | None = None
    try:
        async with app.router.lifespan_context(app):
            raise body_error
    except BaseException as error:
        final_error = error
    else:
        pytest.fail("the body or shutdown failure should propagate")

    assert len(seen) == 1
    if failure_source != "database":
        assert seen[0] is cleanup_error

    def chain_contains(error: BaseException | None, target: BaseException) -> bool:
        visited: set[int] = set()
        pending = [error]
        while pending:
            current = pending.pop()
            if current is None or id(current) in visited:
                continue
            if current is target:
                return True
            visited.add(id(current))
            pending.append(current.__context__)
            if isinstance(current, BaseExceptionGroup):
                pending.extend(current.exceptions)
        return False

    assert final_error is not None
    assert chain_contains(final_error, cleanup_error)
    assert chain_contains(cleanup_error, body_error)
    assert chain_contains(body_error, cleanup_error) is False
    assert app.state.supervisor.pending_count == 0
    assert await app.state.database.is_available() is False


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize("replace_cancellation", [False, True])
async def test_outer_cancellation_reaches_context_exit_and_is_reraised(
    replace_cancellation: bool,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    reset = await asyncpg.connect(dsn)
    try:
        await reset.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await reset.close()
    entered = asyncio.Event()
    seen: list[tuple[type[BaseException] | None, BaseException | None]] = []
    replacement_error = LookupError("cancelled shutdown cleanup failed")

    class ObserveCancellationContext:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            _tb: object,
        ) -> bool:
            seen.append((exc_type, exc))
            if replace_cancellation:
                raise replacement_error
            return False

    provider = FakeProvider(frontier=datetime.now(UTC))
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "runtime-exit-test-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
            "shutdown_timeout_seconds": 1,
        }
    )
    app = create_app(
        settings=settings,
        provider_registry=registry,
        runtime_contexts=(ObserveCancellationContext,),
    )
    never = asyncio.Event()

    async def serve() -> None:
        async with app.router.lifespan_context(app):
            entered.set()
            await never.wait()

    serving = asyncio.create_task(serve())
    await asyncio.wait_for(entered.wait(), timeout=5)
    serving.cancel()
    if replace_cancellation:
        with pytest.raises(ExceptionGroup):
            await serving
        assert replacement_error.__context__ is seen[0][1]
    else:
        with pytest.raises(asyncio.CancelledError):
            await serving
    assert len(seen) == 1
    assert seen[0][0] is asyncio.CancelledError
    assert isinstance(seen[0][1], asyncio.CancelledError)


@pytest.mark.database
@pytest.mark.asyncio
@pytest.mark.parametrize("replace_startup_error", [False, True])
async def test_startup_context_enter_failure_unwinds_previously_entered_contexts(
    replace_startup_error: bool,
) -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")
    reset = await asyncpg.connect(dsn)
    try:
        await reset.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    finally:
        await reset.close()
    seen: list[tuple[type[BaseException] | None, BaseException | None]] = []
    cleanup_error = LookupError("startup cleanup failed")

    class EnteredContext:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            _tb: object,
        ) -> bool:
            seen.append((exc_type, exc))
            if replace_startup_error:
                raise cleanup_error
            return False

    class FailingContext:
        async def __aenter__(self) -> object:
            raise RuntimeError("runtime context startup failed")

        async def __aexit__(self, *_exc: object) -> bool:
            raise AssertionError("context exit registered before enter succeeded")

    provider = FakeProvider(frontier=datetime.now(UTC))
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: provider)
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": "runtime-exit-test-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
            "shutdown_timeout_seconds": 1,
        }
    )
    app = create_app(
        settings=settings,
        provider_registry=registry,
        runtime_contexts=(EnteredContext, FailingContext),
    )
    with pytest.raises(ExceptionGroup):
        async with app.router.lifespan_context(app):
            pytest.fail("startup should fail before yielding")
    assert len(seen) == 1
    assert seen[0][0] is RuntimeError
    assert isinstance(seen[0][1], RuntimeError)
    if replace_startup_error:
        assert cleanup_error.__context__ is seen[0][1]
    assert await app.state.database.is_available() is False
