"""Ownership and bounded shutdown for runtime asyncio tasks."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from typing import Any


class Supervisor:
    def __init__(self) -> None:
        self._tasks: dict[asyncio.Task[None], tuple[str, bool]] = {}
        self._started = False
        self._critical_failure: BaseException | None = None

    async def start(self) -> None:
        self._started = True

    def create_task(
        self, coroutine: Coroutine[Any, Any, None], *, name: str, critical: bool
    ) -> asyncio.Task[None]:
        if not self._started:
            coroutine.close()
            raise RuntimeError("supervisor is not started")
        task = asyncio.create_task(coroutine, name=name)
        self._tasks[task] = (name, critical)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task[None]) -> None:
        metadata = self._tasks.pop(task, None)
        if metadata is None or task.cancelled():
            return
        _, critical = metadata
        error = task.exception()
        if critical and error is not None and self._critical_failure is None:
            self._critical_failure = error

    async def stop(self, *, timeout: float) -> None:  # noqa: ASYNC109
        self._started = False
        await asyncio.sleep(0)
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        if not tasks:
            return
        try:
            async with asyncio.timeout(timeout):
                await asyncio.gather(*tasks, return_exceptions=True)
        except TimeoutError:
            for task in tasks:
                task.cancel()

    @property
    def pending_count(self) -> int:
        return sum(not task.done() for task in self._tasks)

    @property
    def critical_failure(self) -> BaseException | None:
        if self._critical_failure is None:
            for task, (_, critical) in tuple(self._tasks.items()):
                if critical and task.done() and not task.cancelled():
                    if (error := task.exception()) is not None:
                        self._critical_failure = error
                        break
        return self._critical_failure
