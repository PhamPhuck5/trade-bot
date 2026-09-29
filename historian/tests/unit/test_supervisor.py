import asyncio
from collections.abc import Callable
from datetime import UTC, datetime

import pytest

from historian.runtime.data_health import project_data_health
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.supervisor import Supervisor


@pytest.mark.asyncio
async def test_supervisor_cancels_and_joins_owned_tasks() -> None:
    stopped = asyncio.Event()

    async def worker() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    supervisor = Supervisor()
    await supervisor.start()
    supervisor.create_task(worker(), name="worker", critical=True)
    assert supervisor.peak_pending_count == 1
    await supervisor.stop(timeout=1)

    assert stopped.is_set()
    assert supervisor.pending_count == 0
    assert supervisor.peak_pending_count == 1


@pytest.mark.asyncio
async def test_critical_task_failure_is_reported() -> None:
    async def broken() -> None:
        raise RuntimeError("boom")

    supervisor = Supervisor()
    await supervisor.start()
    supervisor.create_task(broken(), name="broken", critical=True)
    await asyncio.sleep(0)

    assert supervisor.critical_failure is not None
    await supervisor.stop(timeout=1)


class ControlledSleep:
    def __init__(self, stop_after: int) -> None:
        self.delays: list[float] = []
        self._stop_after = stop_after
        self.reached = asyncio.Event()
        self._block = asyncio.Event()

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
        if len(self.delays) >= self._stop_after:
            self.reached.set()
            await self._block.wait()


def retryable(error: BaseException) -> bool:
    return isinstance(error, TimeoutError)


async def wait_until_done(task: asyncio.Task[None]) -> None:
    for _ in range(10):
        if task.done():
            return
        await asyncio.sleep(0)
    raise AssertionError("supervised task did not finish")


@pytest.mark.asyncio
async def test_retryable_failure_uses_bounded_exponential_backoff_and_jitter() -> None:
    sleep = ControlledSleep(stop_after=3)
    random_values = iter((0.0, 1.0, 1.0))

    async def work() -> None:
        raise TimeoutError("retry")

    supervisor = Supervisor(sleep=sleep, random_value=lambda: next(random_values))
    await supervisor.start()
    supervisor.create_periodic_task(
        work,
        name="archive",
        interval=60,
        health=ReadinessRegistry(recovery_stable_seconds=0),
        retry_initial=2,
        retry_max=5,
        retry_jitter_ratio=0.25,
        classify_retryable=retryable,
    )
    await asyncio.wait_for(sleep.reached.wait(), timeout=1)

    assert sleep.delays == [1.5, 5.0, 5.0]
    snapshot = supervisor.health_snapshot()
    assert snapshot.retrying == 1
    assert snapshot.failed == 0
    await supervisor.stop(timeout=1)


@pytest.mark.asyncio
async def test_success_resets_retry_attempt_and_clears_operational_issue() -> None:
    delays: list[float] = []
    reached = asyncio.Event()
    block = asyncio.Event()
    outcomes: list[BaseException | None] = [TimeoutError(), None, TimeoutError()]
    health = ReadinessRegistry(recovery_stable_seconds=0)

    async def sleep(delay: float) -> None:
        delays.append(delay)
        if len(delays) == 2:
            assert health.data_details()["issues"] == []
        if len(delays) == 3:
            reached.set()
            await block.wait()

    async def work() -> None:
        outcome = outcomes.pop(0)
        if outcome is not None:
            raise outcome

    supervisor = Supervisor(sleep=sleep, random_value=lambda: 0.5)
    await supervisor.start()
    supervisor.create_periodic_task(
        work,
        name="metadata",
        interval=30,
        health=health,
        retry_initial=2,
        retry_max=8,
        retry_jitter_ratio=0,
        classify_retryable=retryable,
    )
    await asyncio.wait_for(reached.wait(), timeout=1)

    assert delays == [2, 30, 2]
    await supervisor.stop(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "classifier",
    [lambda _error: False, None],
    ids=("classified-fatal", "unexpected-default-fatal"),
)
async def test_fatal_and_unexpected_failures_are_not_retried(
    classifier: Callable[[BaseException], bool] | None,
) -> None:
    calls = 0

    async def work() -> None:
        nonlocal calls
        calls += 1
        raise ValueError("fatal")

    supervisor = Supervisor()
    await supervisor.start()
    task = supervisor.create_periodic_task(
        work,
        name="metadata",
        interval=1,
        health=ReadinessRegistry(recovery_stable_seconds=0),
        classify_retryable=classifier,
    )
    await wait_until_done(task)

    assert calls == 1
    assert isinstance(task.exception(), ValueError)
    assert supervisor.health_snapshot().noncritical_failed == 1
    await supervisor.stop(timeout=1)


@pytest.mark.asyncio
async def test_cancelled_periodic_worker_propagates_without_retry_or_failure() -> None:
    started = asyncio.Event()

    async def work() -> None:
        started.set()
        await asyncio.Event().wait()

    supervisor = Supervisor()
    await supervisor.start()
    task = supervisor.create_periodic_task(
        work,
        name="metadata",
        interval=1,
        health=ReadinessRegistry(recovery_stable_seconds=0),
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert supervisor.health_snapshot().failed == 0
    await supervisor.stop(timeout=1)


@pytest.mark.asyncio
async def test_critical_fatal_revokes_readiness_and_is_aggregated() -> None:
    health = ReadinessRegistry(recovery_stable_seconds=0)
    await health.register_component("supervisor", required=True)
    await health.set_component("supervisor", healthy=True)
    assert (await health.evaluate(datetime.now(UTC))).ready

    async def broken() -> None:
        raise RuntimeError("fatal")

    supervisor = Supervisor(health=health)
    await supervisor.start()
    task = supervisor.create_task(broken(), name="critical", critical=True)
    await wait_until_done(task)

    assert health.snapshot().ready is False
    assert supervisor.health_snapshot().critical_failed == 1
    await supervisor.stop(timeout=1)


@pytest.mark.asyncio
async def test_worker_snapshot_counts_running_retrying_and_noncritical_fatal() -> None:
    retry_sleep = ControlledSleep(stop_after=1)
    running = asyncio.Event()

    async def running_work() -> None:
        running.set()
        await asyncio.Event().wait()

    async def retrying_work() -> None:
        raise TimeoutError()

    async def failed_work() -> None:
        raise ValueError()

    supervisor = Supervisor(sleep=retry_sleep, random_value=lambda: 0.5)
    await supervisor.start()
    supervisor.create_task(running_work(), name="running", critical=False)
    supervisor.create_periodic_task(
        retrying_work,
        name="archive",
        interval=1,
        health=ReadinessRegistry(recovery_stable_seconds=0),
        classify_retryable=retryable,
    )
    failed = supervisor.create_periodic_task(
        failed_work,
        name="metadata",
        interval=1,
        health=ReadinessRegistry(recovery_stable_seconds=0),
    )
    await running.wait()
    await retry_sleep.reached.wait()
    await wait_until_done(failed)

    snapshot = supervisor.health_snapshot()
    assert (snapshot.running, snapshot.retrying, snapshot.failed) == (1, 1, 1)
    assert snapshot.noncritical_failed == 1
    await supervisor.stop(timeout=1)


@pytest.mark.asyncio
async def test_noncritical_fatal_degrades_projected_data_health() -> None:
    readiness = ReadinessRegistry(recovery_stable_seconds=0)
    await readiness.evaluate(datetime.now(UTC))

    async def failed_work() -> None:
        raise ValueError()

    supervisor = Supervisor()
    await supervisor.start()
    failed = supervisor.create_periodic_task(
        failed_work,
        name="metadata",
        interval=1,
        health=readiness,
    )
    await wait_until_done(failed)

    projected = project_data_health(
        await readiness.operational_snapshot(), supervisor.health_snapshot()
    )
    assert projected.status == "degraded"
    assert [(issue.code, issue.count) for issue in projected.issues] == [
        ("noncritical_worker_failed", 1)
    ]
    await supervisor.stop(timeout=1)
