import asyncio

import pytest

from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.startup import StartupCoordinator
from historian.runtime.supervisor import Supervisor

from ..helpers.runtime import NOW, FakeProvider


@pytest.mark.asyncio
async def test_realtime_context_stays_active_during_and_after_catchup() -> None:
    provider = FakeProvider()
    readiness = ReadinessRegistry(recovery_stable_seconds=0)
    for component in ("database", "schema", "supervisor"):
        await readiness.register_component(component, required=True)
        await readiness.set_component(component, healthy=True)
    supervisor = Supervisor()
    await supervisor.start()
    coordinator = StartupCoordinator(
        (provider,),
        readiness,
        retry_initial_seconds=0.001,
        retry_max_seconds=0.01,
        clock=lambda: NOW,
    )
    task = supervisor.create_task(coordinator.run(), name="startup", critical=True)

    for _ in range(20):
        if readiness.snapshot().ready:
            break
        await asyncio.sleep(0)

    assert provider.calls[:2] == ["live_enter", "catch_up"]
    assert provider.live_active is True
    assert readiness.snapshot().ready is True
    task.cancel()
    await supervisor.stop(timeout=1)
    assert provider.live_active is False


@pytest.mark.asyncio
async def test_transient_provider_failure_retries_without_crashing_supervisor() -> None:
    provider = FakeProvider(transient_failures=1)
    readiness = ReadinessRegistry(recovery_stable_seconds=0)
    supervisor = Supervisor()
    await supervisor.start()
    coordinator = StartupCoordinator(
        (provider,),
        readiness,
        retry_initial_seconds=0.001,
        retry_max_seconds=0.01,
        clock=lambda: NOW,
        jitter=lambda: 0,
    )
    supervisor.create_task(coordinator.run(), name="startup", critical=True)
    for _ in range(100):
        if readiness.snapshot().ready:
            break
        await asyncio.sleep(0.001)

    assert provider.calls.count("live_enter") == 2
    assert readiness.snapshot().ready is True
    assert supervisor.critical_failure is None
    await supervisor.stop(timeout=1)
