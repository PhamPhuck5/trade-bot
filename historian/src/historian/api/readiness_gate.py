"""Reject protected traffic until required hot streams are current."""

from __future__ import annotations

from starlette.responses import JSONResponse
from starlette.types import Receive, Scope, Send

from historian.api.auth import AsgiApp, _protected
from historian.runtime.readiness import ReadinessRegistry


class ReadinessGateMiddleware:
    def __init__(self, app: AsgiApp, *, readiness: ReadinessRegistry) -> None:
        self._app = app
        self._readiness = readiness

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or not _protected(scope.get("path", "")):
            await self._app(scope, receive, send)
            return
        snapshot = self._readiness.snapshot()
        if not snapshot.ready:
            response = JSONResponse(
                {
                    "error": {
                        "code": "historian_not_ready",
                        "message": "Historian data is not ready",
                        "retryable": True,
                        "details": {"blockers": list(snapshot.blockers)},
                    }
                },
                status_code=503,
                headers={"Retry-After": "5"},
            )
            await response(scope, receive, send)
            return
        await self._app(scope, receive, send)
