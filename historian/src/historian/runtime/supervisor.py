"""Ownership and bounded shutdown for runtime asyncio tasks."""

from __future__ import annotations

import asyncio
import logging
import math
import random
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any, Literal

from historian.runtime.models import WorkerHealthSnapshot
from historian.runtime.readiness import ReadinessRegistry

logger = logging.getLogger(__name__)

WorkerState = Literal["running", "retrying"]
WorkerKind = Literal["noncritical", "archive", "export"]
RetryClassifier = Callable[[BaseException], bool]
Sleep = Callable[[float], Awaitable[None]]


@dataclass(slots=True)
class _TaskRecord:
    name: str
    critical: bool
    failure_kind: WorkerKind
    state: WorkerState = "running"


class Supervisor:
    def __init__(
        self,
        *,
        health: ReadinessRegistry | None = None,
        sleep: Sleep = asyncio.sleep,
        random_value: Callable[[], float] = random.random,
    ) -> None:
        self._tasks: dict[asyncio.Task[None], _TaskRecord] = {}
        self._failed: dict[str, _TaskRecord] = {}
        self._started = False
        self._peak_pending_count = 0
        self._critical_failure: BaseException | None = None
        self._health = health
        self._sleep = sleep
        self._random_value = random_value

    async def start(self) -> None:
        self._started = True

    def create_task(
        self,
        coroutine: Coroutine[Any, Any, None],
        *,
        name: str,
        critical: bool,
        failure_kind: WorkerKind = "noncritical",
    ) -> asyncio.Task[None]:
        if not self._started:
            coroutine.close()
            raise RuntimeError("supervisor is not started")
        if any(record.name == name for record in self._tasks.values()):
            coroutine.close()
            raise ValueError("duplicate_supervised_task")
        self._failed.pop(name, None)

        async def owned() -> None:
            try:
                await coroutine
            except asyncio.CancelledError:
                raise
            except BaseException:
                if critical and self._health is not None:
                    try:
                        await self._health.set_component(
                            "supervisor",
                            healthy=False,
                            reason_code="critical_worker_failed",
                        )
                    except Exception:
                        logger.error(
                            "critical worker readiness update failed",
                            extra={
                                "event": "critical_worker_readiness_update_failed",
                                "reason_code": "worker_failed",
                                "task_name": name,
                            },
                        )
                raise

        task = asyncio.create_task(owned(), name=name)
        self._tasks[task] = _TaskRecord(name, critical, failure_kind)
        self._peak_pending_count = max(self._peak_pending_count, self.pending_count)
        task.add_done_callback(self._task_done)
        return task

    def create_periodic_task(
        self,
        work: Callable[[], Awaitable[None]],
        *,
        name: str,
        interval: float,
        health: ReadinessRegistry,
        retry_initial: float = 1,
        retry_max: float = 60,
        retry_jitter_ratio: float = 0.2,
        classify_retryable: RetryClassifier | None = None,
        critical: bool = False,
        failure_kind: WorkerKind | None = None,
    ) -> asyncio.Task[None]:
        if interval <= 0 or retry_initial <= 0 or retry_max < retry_initial:
            raise ValueError("invalid_worker_timing")
        if not 0 <= retry_jitter_ratio <= 1:
            raise ValueError("invalid_worker_retry_jitter")
        classifier = classify_retryable or _default_retryable
        kind = failure_kind or _worker_kind(name)

        async def run() -> None:
            code = f"worker_{name.replace('-', '_')}_failed"
            attempt = 0
            while True:
                try:
                    await work()
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    if not classifier(error):
                        await health.clear_degradation(code)
                        logger.error(
                            "background worker stopped after fatal failure",
                            extra={
                                "event": "background_worker_fatal",
                                "reason_code": "worker_failed",
                                "task_name": name,
                            },
                            exc_info=(type(error), error, error.__traceback__),
                        )
                        raise
                    attempt += 1
                    self._set_current_state("retrying")
                    await health.degrade(code, ("worker_failed",))
                    logger.warning(
                        "background worker retry scheduled",
                        extra={
                            "event": "background_worker_retry",
                            "reason_code": "worker_failed",
                            "task_name": name,
                            "attempt": attempt,
                        },
                        exc_info=(type(error), error, error.__traceback__),
                    )
                    await self._sleep(
                        _retry_delay(
                            attempt,
                            initial=retry_initial,
                            maximum=retry_max,
                            jitter_ratio=retry_jitter_ratio,
                            random_value=self._random_value(),
                        )
                    )
                    self._set_current_state("running")
                    continue
                attempt = 0
                await health.clear_degradation(code)
                self._set_current_state("running")
                await self._sleep(interval)

        return self.create_task(run(), name=name, critical=critical, failure_kind=kind)

    def _task_done(self, task: asyncio.Task[None]) -> None:
        record = self._tasks.pop(task, None)
        if record is None or task.cancelled():
            return
        error = task.exception()
        if error is None:
            return
        self._failed[record.name] = record
        if record.critical and self._critical_failure is None:
            self._critical_failure = error

    def _set_current_state(self, state: WorkerState) -> None:
        task = asyncio.current_task()
        if task is not None and (record := self._tasks.get(task)) is not None:
            record.state = state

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
    def peak_pending_count(self) -> int:
        return self._peak_pending_count

    def health_snapshot(self) -> WorkerHealthSnapshot:
        for task in tuple(self._tasks):
            if task.done():
                self._task_done(task)
        active = tuple(record for task, record in self._tasks.items() if not task.done())
        failed = tuple(self._failed.values())
        return WorkerHealthSnapshot(
            running=sum(record.state == "running" for record in active),
            retrying=sum(record.state == "retrying" for record in active),
            failed=len(failed),
            critical_failed=sum(record.critical for record in failed),
            noncritical_failed=sum(
                not record.critical and record.failure_kind == "noncritical" for record in failed
            ),
            archive_failed=sum(
                not record.critical and record.failure_kind == "archive" for record in failed
            ),
            export_failed=sum(
                not record.critical and record.failure_kind == "export" for record in failed
            ),
        )

    @property
    def critical_failure(self) -> BaseException | None:
        if self._critical_failure is None:
            for task, record in tuple(self._tasks.items()):
                if record.critical and task.done() and not task.cancelled():
                    if (error := task.exception()) is not None:
                        self._critical_failure = error
                        break
        return self._critical_failure


def _default_retryable(error: BaseException) -> bool:
    return getattr(error, "retryable", False) is True


def _worker_kind(name: str) -> WorkerKind:
    if name.startswith("archive"):
        return "archive"
    if name.startswith("export"):
        return "export"
    return "noncritical"


def _retry_delay(
    attempt: int,
    *,
    initial: float,
    maximum: float,
    jitter_ratio: float,
    random_value: float,
) -> float:
    bounded_random = min(1.0, max(0.0, random_value))
    max_exponent = math.ceil(math.log2(maximum / initial)) if maximum > initial else 0
    exponent = min(max(0, attempt - 1), max_exponent)
    base = min(maximum, initial * (2.0**exponent))
    factor = 1 - jitter_ratio + (2 * jitter_ratio * bounded_random)
    return float(min(maximum, base * factor))
