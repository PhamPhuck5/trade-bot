"""One-shot durable gap repair scheduling."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timedelta
from typing import Protocol
from uuid import UUID

from historian.exchanges.errors import ExchangeError
from historian.repositories.gaps import GapClaim, require_error_code

RepairHandler = Callable[[GapClaim], Awaitable[bool]]


class GapStore(Protocol):
    async def claim_due(self, now: datetime, limit: int) -> tuple[GapClaim, ...]: ...

    async def mark_resolved(
        self, gap_id: UUID, attempt_count: int, resolved_at: datetime
    ) -> None: ...

    async def mark_retry(
        self,
        gap_id: UUID,
        attempt_count: int,
        next_attempt_at: datetime,
        error_code: str,
    ) -> None: ...


class RepairScheduler:
    def __init__(self, gaps: GapStore, handlers: Mapping[str, RepairHandler]) -> None:
        self._gaps = gaps
        self._handlers = dict(handlers)

    async def run_once(self, now: datetime, limit: int) -> int:
        claims = await self._gaps.claim_due(now, limit)
        for claim in claims:
            handler = self._handlers.get(claim.feed_type)
            if handler is None:
                await self._retry(claim, now, "repair_handler_not_registered")
                continue
            try:
                repaired = await handler(claim)
            except ExchangeError as error:
                code = require_error_code(error.code, fallback="repair_failed")
                await self._retry(claim, now, code)
            except Exception:
                await self._retry(claim, now, "repair_failed")
            else:
                if repaired:
                    await self._gaps.mark_resolved(claim.id, claim.attempt_count, now)
                else:
                    await self._retry(claim, now, "repair_incomplete")
        return len(claims)

    async def _retry(self, claim: GapClaim, now: datetime, error_code: str) -> None:
        await self._gaps.mark_retry(
            claim.id,
            claim.attempt_count,
            now + _retry_delay(claim.attempt_count),
            error_code,
        )


def _retry_delay(attempt_count: int) -> timedelta:
    if attempt_count >= 10:
        return timedelta(minutes=5)
    seconds = min(300, 2 ** max(0, attempt_count - 1))
    return timedelta(seconds=seconds)
