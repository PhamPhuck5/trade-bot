"""Thin public data-state REST routes."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from historian.api.router import get_market_data_service
from historian.api.schemas.market import FreshnessParams, GapsParams
from historian.services.queries import MarketDataService
from historian.services.serialization import PublicFreshnessRecord, PublicGapRecord, PublicPage

router = APIRouter(prefix="/data")


@router.get("/freshness", response_model=PublicPage[PublicFreshnessRecord])
async def check_data_freshness(
    params: Annotated[FreshnessParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicFreshnessRecord]:
    return await service.check_data_freshness(params.to_command())


@router.get("/gaps", response_model=PublicPage[PublicGapRecord])
async def find_data_gaps(
    request: Request,
    params: Annotated[GapsParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicGapRecord]:
    return await service.find_data_gaps(
        params.to_command(request.app.state.settings.query_default_limit)
    )
