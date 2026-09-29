import asyncio
import os

import asyncpg
import pytest

from historian.db.pool import Database


@pytest.mark.asyncio
async def test_connect_and_close_are_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    class FakeConnection:
        async def fetchval(self, query: str) -> int:
            calls.append(query)
            return 1

    class AcquireContext:
        async def __aenter__(self) -> FakeConnection:
            return FakeConnection()

        async def __aexit__(self, *_args: object) -> None:
            return None

    class FakePool:
        def acquire(self) -> AcquireContext:
            return AcquireContext()

        async def close(self) -> None:
            calls.append("close")

    async def fake_create_pool(**_kwargs: object) -> FakePool:
        calls.append("connect")
        return FakePool()

    monkeypatch.setattr(asyncpg, "create_pool", fake_create_pool)
    database = Database("postgresql://example", min_size=2, max_size=10, command_timeout=30)

    await database.connect()
    await database.connect()
    assert await database.is_available() is True
    assert database.checked_out == 0
    assert database.peak_checked_out == 1
    await database.close()
    await database.close()

    assert calls == ["connect", "SELECT 1", "close"]


@pytest.mark.asyncio
async def test_is_available_returns_false_for_expected_database_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class BrokenConnection:
        async def fetchval(self, _query: str) -> int:
            raise asyncpg.CannotConnectNowError("not ready")

    class AcquireContext:
        async def __aenter__(self) -> BrokenConnection:
            return BrokenConnection()

        async def __aexit__(self, *_args: object) -> None:
            return None

    class FakePool:
        def acquire(self) -> AcquireContext:
            return AcquireContext()

        async def close(self) -> None:
            return None

    async def fake_create_pool(**_kwargs: object) -> FakePool:
        return FakePool()

    monkeypatch.setattr(asyncpg, "create_pool", fake_create_pool)
    database = Database("postgresql://example", min_size=1, max_size=2, command_timeout=1)
    await database.connect()

    assert await database.is_available() is False


@pytest.mark.asyncio
async def test_is_available_propagates_cancellation(monkeypatch: pytest.MonkeyPatch) -> None:
    class CancelledConnection:
        async def fetchval(self, _query: str) -> int:
            raise asyncio.CancelledError

    class AcquireContext:
        async def __aenter__(self) -> CancelledConnection:
            return CancelledConnection()

        async def __aexit__(self, *_args: object) -> None:
            return None

    class FakePool:
        def acquire(self) -> AcquireContext:
            return AcquireContext()

        async def close(self) -> None:
            return None

    async def fake_create_pool(**_kwargs: object) -> FakePool:
        return FakePool()

    monkeypatch.setattr(asyncpg, "create_pool", fake_create_pool)
    database = Database("postgresql://example", min_size=1, max_size=2, command_timeout=1)
    await database.connect()

    with pytest.raises(asyncio.CancelledError):
        await database.is_available()


@pytest.mark.database
@pytest.mark.asyncio
async def test_real_timescale_pool_round_trip() -> None:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set")

    database = Database(dsn, min_size=1, max_size=2, command_timeout=5)
    await database.connect()
    try:
        assert await database.is_available() is True
    finally:
        await database.close()
