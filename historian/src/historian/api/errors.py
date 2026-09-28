"""Normalized public REST error responses."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable

from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.types import Message, Receive, Scope, Send

from historian.domain.errors import HistorianError, ValidationError
from historian.services.serialization import (
    PublicError,
    PublicErrorEnvelope,
    serialize_error,
    serialize_unexpected_error,
)

logger = logging.getLogger(__name__)

ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]


def public_error_response(
    envelope: PublicErrorEnvelope, status_code: int, *, headers: dict[str, str] | None = None
) -> JSONResponse:
    return JSONResponse(envelope.model_dump(mode="json"), status_code=status_code, headers=headers)


def fixed_error(
    *,
    code: str,
    message: str,
    retryable: bool,
    status_code: int,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    return public_error_response(
        PublicErrorEnvelope(
            error=PublicError(code=code, message=message, retryable=retryable, details={})
        ),
        status_code,
        headers=headers,
    )


async def handle_historian_error(_request: Request, error: HistorianError) -> JSONResponse:
    return public_error_response(serialize_error(error), error.http_status)


async def handle_request_validation(
    _request: Request, _error: RequestValidationError
) -> JSONResponse:
    error = ValidationError()
    return public_error_response(serialize_error(error), error.http_status)


async def handle_unexpected_error(_request: Request, error: Exception) -> JSONResponse:
    return public_error_response(serialize_unexpected_error(error, logger), 500)


class SanitizedExceptionMiddleware:
    """Terminate unexpected HTTP failures before an ASGI server can log native details."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        response_started = False

        async def tracked_send(message: Message) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self._app(scope, receive, tracked_send)
        except Exception as error:
            if response_started:
                raise
            response = public_error_response(serialize_unexpected_error(error, logger), 500)
            await response(scope, receive, send)
