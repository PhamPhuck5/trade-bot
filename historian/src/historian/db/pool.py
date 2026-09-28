"""Small asyncpg pool lifecycle wrapper."""

from __future__ import annotations

import asyncio
import logging
from contextlib import AbstractAsyncContextManager
from typing import cast

import asyncpg

logger = logging.getLogger(__name__)


class Database:
    """Own an asyncpg pool while keeping connections short lived."""

    def __init__(self, dsn: str, *, min_size: int, max_size: int, command_timeout: int) -> None:
        self._dsn = dsn
        self._min_size = min_size
        self._max_size = max_size
        self._command_timeout = command_timeout
        self._pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        if self._pool is not None:
            return
        self._pool = await asyncpg.create_pool(
            dsn=self._dsn,
            min_size=self._min_size,
            max_size=self._max_size,
            command_timeout=self._command_timeout,
        )

    async def close(self, *, grace_period: float | None = None) -> None:
        pool, self._pool = self._pool, None
        if pool is not None:
            try:
                if grace_period is None:
                    await pool.close()
                else:
                    async with asyncio.timeout(grace_period):
                        await pool.close()
            except TimeoutError:
                logger.warning(
                    "database pool graceful shutdown timed out",
                    extra={"event": "database_pool_shutdown_timeout"},
                )
                pool.terminate()
            except asyncio.CancelledError:
                pool.terminate()
                raise

    def acquire(self) -> AbstractAsyncContextManager[asyncpg.Connection]:
        if self._pool is None:
            raise RuntimeError("database pool is not connected")
        return cast(AbstractAsyncContextManager[asyncpg.Connection], self._pool.acquire())

    async def is_available(self) -> bool:
        if self._pool is None:
            return False
        try:
            async with self.acquire() as connection:
                result = cast(int, await connection.fetchval("SELECT 1"))
                return result == 1
        except (asyncpg.PostgresError, OSError, TimeoutError):
            return False
