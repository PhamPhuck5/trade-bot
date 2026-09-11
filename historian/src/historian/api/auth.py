"""Static bearer authentication for public data transports."""

from __future__ import annotations

import secrets
from collections.abc import Awaitable, Callable

from starlette.responses import JSONResponse
from starlette.types import Receive, Scope, Send

AsgiApp = Callable[[Scope, Receive, Send], Awaitable[None]]


def _protected(path: str) -> bool:
    return path == "/mcp" or path.startswith(("/mcp/", "/v1/"))


class ApiKeyAuthMiddleware:
    def __init__(self, app: AsgiApp, *, api_key: str) -> None:
        self._app = app
        self._api_key = api_key

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or not _protected(scope.get("path", "")):
            await self._app(scope, receive, send)
            return
        headers = {key.lower(): value for key, value in scope.get("headers", [])}
        authorization = headers.get(b"authorization", b"").decode("latin-1")
        parts = authorization.split(" ")
        valid = (
            len(parts) == 2
            and parts[0] == "Bearer"
            and bool(parts[1])
            and secrets.compare_digest(parts[1], self._api_key)
        )
        if not valid:
            response = JSONResponse(
                {
                    "error": {
                        "code": "unauthorized",
                        "message": "Unauthorized",
                        "retryable": False,
                        "details": {},
                    }
                },
                status_code=401,
                headers={"WWW-Authenticate": "Bearer"},
            )
            await response(scope, receive, send)
            return
        await self._app(scope, receive, send)
