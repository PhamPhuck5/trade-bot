"""Thin public market-data REST routes."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from historian.api.router import get_market_data_service
from historian.api.schemas.market import (
    CandleParams,
    InstrumentParams,
    LatestPriceParams,
    OpenInterestParams,
    SeriesParams,
    StatisticsParams,
)
from historian.services.queries import MarketDataService
from historian.services.serialization import (
    PublicCandleRecord,
    PublicFundingRecord,
    PublicInstrumentRecord,
    PublicLatestPriceRecord,
    PublicOpenInterestRecord,
    PublicPage,
    PublicStatisticsRecord,
    PublicTradeRecord,
)

router = APIRouter()


@router.get("/instruments", response_model=PublicPage[PublicInstrumentRecord])
async def get_instruments(
    request: Request,
    params: Annotated[InstrumentParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicInstrumentRecord]:
    return await service.get_instruments(
        params.to_command(request.app.state.settings.query_default_limit)
    )


@router.get("/prices/latest", response_model=PublicPage[PublicLatestPriceRecord])
async def get_latest_prices(
    params: Annotated[LatestPriceParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicLatestPriceRecord]:
    return await service.get_latest_prices(params.to_command())


@router.get("/trades", response_model=PublicPage[PublicTradeRecord])
async def get_trades(
    request: Request,
    params: Annotated[SeriesParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicTradeRecord]:
    return await service.get_trades(
        params.to_command(request.app.state.settings.query_default_limit)
    )


@router.get("/candles", response_model=PublicPage[PublicCandleRecord])
async def get_candles(
    request: Request,
    params: Annotated[CandleParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicCandleRecord]:
    return await service.get_candles(
        params.to_command(request.app.state.settings.query_default_limit)
    )


@router.get("/funding", response_model=PublicPage[PublicFundingRecord])
async def get_funding_history(
    request: Request,
    params: Annotated[SeriesParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicFundingRecord]:
    return await service.get_funding_history(
        params.to_command(request.app.state.settings.query_default_limit)
    )


@router.get("/open-interest", response_model=PublicPage[PublicOpenInterestRecord])
async def get_open_interest(
    request: Request,
    params: Annotated[OpenInterestParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicOpenInterestRecord]:
    return await service.get_open_interest(
        params.to_command(request.app.state.settings.query_default_limit)
    )


@router.get("/market-statistics", response_model=PublicPage[PublicStatisticsRecord])
async def get_market_statistics(
    request: Request,
    params: Annotated[StatisticsParams, Query()],
    service: Annotated[MarketDataService, Depends(get_market_data_service)],
) -> PublicPage[PublicStatisticsRecord]:
    return await service.get_market_statistics(
        params.to_command(request.app.state.settings.query_default_limit)
    )
