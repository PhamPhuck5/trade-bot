import asyncio

import pytest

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
    await supervisor.stop(timeout=1)

    assert stopped.is_set()
    assert supervisor.pending_count == 0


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
