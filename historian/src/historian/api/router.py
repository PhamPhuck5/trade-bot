"""Composition root for the public v1 REST router."""

from collections import Counter
from typing import cast

from fastapi import APIRouter, Depends, Request

from historian.domain.errors import ValidationError
from historian.services.exports import TrainingExportService
from historian.services.queries import MarketDataService


def get_market_data_service(request: Request) -> MarketDataService:
    return cast(MarketDataService, request.app.state.market_data_service)


def get_export_service(request: Request) -> TrainingExportService:
    return cast(TrainingExportService, request.app.state.export_service)


_REPEATED_QUERY_KEYS = {
    "/v1/instruments": frozenset({"symbol"}),
    "/v1/prices/latest": frozenset({"symbol"}),
    "/v1/data/gaps": frozenset({"feed_type", "status"}),
}


async def validate_get_request(request: Request) -> None:
    if request.method != "GET":
        return
    async for chunk in request.stream():
        if chunk:
            raise ValidationError()
    allowed = _REPEATED_QUERY_KEYS.get(request.url.path, frozenset())
    counts = Counter(key for key, _value in request.query_params.multi_items())
    if any(count > 1 and key not in allowed for key, count in counts.items()):
        raise ValidationError()


def create_v1_router() -> APIRouter:
    from historian.api.routes.data import router as data_router
    from historian.api.routes.exports import router as exports_router
    from historian.api.routes.market import router as market_router

    router = APIRouter(prefix="/v1", dependencies=[Depends(validate_get_request)])
    router.include_router(market_router)
    router.include_router(data_router)
    router.include_router(exports_router)
    return router
