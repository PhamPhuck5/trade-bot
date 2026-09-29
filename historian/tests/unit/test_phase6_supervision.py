import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.startup import StartupCoordinator
from historian.runtime.supervisor import Supervisor


async def test_periodic_worker_restarts_after_failure_and_cancels_cleanly() -> None:
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    supervisor = Supervisor()
    await supervisor.start()
    attempted = asyncio.Event()
    recovered = asyncio.Event()
    attempts = 0

    async def work() -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            attempted.set()
            raise RuntimeError("https://upstream?token=secret")
        recovered.set()

    supervisor.create_periodic_task(
        work,
        name="archive",
        interval=0.01,
        health=registry,
        classify_retryable=lambda _error: True,
        retry_initial=0.01,
        retry_max=0.01,
    )
    async with asyncio.timeout(1):
        await attempted.wait()
        assert registry.data_health().status == "degraded"
        assert "secret" not in str(registry.data_details())
        await recovered.wait()
        await asyncio.sleep(0)
    assert registry.data_health().status == "healthy"
    assert supervisor.critical_failure is None
    await supervisor.stop(timeout=1)
    assert supervisor.pending_count == 0


async def test_duplicate_supervised_worker_is_rejected_without_running_twice() -> None:
    supervisor = Supervisor()
    await supervisor.start()
    event = asyncio.Event()
    first = supervisor.create_task(event.wait(), name="archive", critical=False)
    with pytest.raises(ValueError, match="duplicate"):
        supervisor.create_task(event.wait(), name="archive", critical=False)
    assert supervisor.pending_count == 1
    await supervisor.stop(timeout=1)
    assert first.cancelled()


async def test_empty_provider_startup_rechecks_recovery_window_before_finishing() -> None:
    registry = ReadinessRegistry(recovery_stable_seconds=1)
    instants = iter(
        (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=1))
    )
    coordinator = StartupCoordinator(
        (), registry, retry_initial_seconds=1, retry_max_seconds=1, clock=lambda: next(instants)
    )
    await coordinator.run()
    assert registry.snapshot().ready
