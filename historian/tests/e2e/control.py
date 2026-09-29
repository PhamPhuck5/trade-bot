"""Token-protected, bounded controls available only in the E2E image."""

from __future__ import annotations

import secrets
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from tests.e2e.fake_runtime import E2EHarness


class StrictControlModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ClockAdvance(StrictControlModel):
    seconds: Annotated[int, Field(ge=0, le=86_400)]


def create_control_router(harness: E2EHarness, token: str) -> APIRouter:
    if not token:
        raise ValueError("e2e_control_token_required")
    router = APIRouter(prefix="/_e2e", tags=["e2e"])

    def authorize(x_e2e_token: Annotated[str | None, Header()] = None) -> None:
        if x_e2e_token is None or not secrets.compare_digest(x_e2e_token, token):
            raise HTTPException(status_code=401, detail="unauthorized")

    secured = [Depends(authorize)]

    @router.post("/reset", dependencies=secured)
    async def reset() -> dict[str, bool]:
        await harness.reset()
        return {"reset": True}

    @router.post("/clock/advance", dependencies=secured)
    async def advance_clock(command: ClockAdvance) -> dict[str, str]:
        return {"now": harness.state.clock.advance(command.seconds).isoformat()}

    @router.post("/workload/{preset}", dependencies=secured)
    async def emit_workload(preset: Literal["smoke", "locked"]) -> dict[str, int]:
        return await harness.emit(preset)

    @router.post("/pause", dependencies=secured)
    async def pause() -> dict[str, bool]:
        await harness.state.pause()
        return {"paused": True}

    @router.post("/resume", dependencies=secured)
    async def resume() -> dict[str, bool]:
        await harness.state.resume()
        return {"paused": False}

    @router.post("/disconnect", dependencies=secured)
    async def disconnect() -> dict[str, bool]:
        await harness.disconnect()
        return {"connected": False}

    @router.post("/reconnect", dependencies=secured)
    async def reconnect() -> dict[str, bool]:
        await harness.reconnect()
        return {"connected": True}

    @router.post("/archive", dependencies=secured)
    async def archive() -> dict[str, int]:
        return await harness.trigger_archive()

    @router.get("/counters", dependencies=secured)
    async def counters() -> dict[str, int]:
        snapshot = await harness.refresh_resource_counters()
        return {
            "live_buffer_items": snapshot.live_buffer_items,
            "archive_reducer_bucket_count": snapshot.archive_reducer_bucket_count,
            "arrow_batch_rows": snapshot.arrow_batch_rows,
            "parquet_part_rows": snapshot.parquet_part_rows,
            "db_pool_checked_out": snapshot.db_pool_checked_out,
            "supervisor_pending_tasks": snapshot.supervisor_pending_tasks,
            "peak_rss_bytes": _peak_rss_bytes(),
        }

    return router


def _peak_rss_bytes() -> int:
    try:
        import resource
    except ImportError:
        return 0
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024
