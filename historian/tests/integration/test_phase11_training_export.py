from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import httpx
import httpx2
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from historian.app import create_app
from historian.config import Settings
from historian.domain.export_profiles import TrainingProfileExportRequest
from historian.domain.exports import (
    CandleExportSelection,
    ExportManifest,
    ExportProgress,
    ExportSourceSemantics,
    ExportStage,
    ExportStatus,
    FundingExportSelection,
    OpenInterestExportSelection,
    SoftwareVersions,
    StatisticsExportSelection,
    TrainingExportRequest,
)
from historian.domain.market import MarketType
from historian.domain.query import CandleQuery, QueryCoverageState
from historian.exports.manifest import decode_manifest, encode_manifest
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp
from historian.runtime.providers import ProviderRegistry
from historian.runtime.readiness import ReadinessRegistry
from historian.services.exports import ExportStatusView, TrainingExportService
from historian.services.queries import MarketDataService
from historian.services.serialization import (
    PublicCandleRecord,
    PublicCoverageSummary,
    PublicMarketKey,
    PublicPage,
    PublicQueryMeta,
)
from historian.services.static_cutoffs import StaticCutoffService, selection_key

NOW = datetime(2026, 9, 30, 12, 35, tzinfo=UTC)
STATIC_END = datetime(2026, 9, 27, tzinfo=UTC)
AUTH = {"Authorization": "Bearer phase11-secret"}


class StaticCutoffReaderFake:
    async def latest_closed_candle_end(
        self, _selection: CandleExportSelection, _cutoff: datetime
    ) -> datetime:
        return STATIC_END

    async def latest_final_statistics_end(
        self, _selection: StatisticsExportSelection, _cutoff: datetime
    ) -> datetime:
        return STATIC_END


class AcceptanceExportRuntime(TrainingExportService):
    def __init__(self, settings: Settings) -> None:
        unused = cast(Any, object())
        super().__init__(
            jobs=unused,
            queries=unused,
            data=unused,
            pool=unused,
            publication=unused,
            capabilities=unused,
            profile_settings=settings,
            static_cutoffs=StaticCutoffService(
                StaticCutoffReaderFake(), settings.static_policy, clock=lambda: NOW
            ),
        )
        self.requests: list[TrainingExportRequest] = []
        self.manifest: ExportManifest | None = None

    async def request_export(self, request: TrainingExportRequest) -> ExportStatusView:
        self.requests.append(request)
        export_id = uuid4()
        semantics = tuple(_source_semantics(selection) for selection in request.selections)
        self.manifest = ExportManifest(
            2,
            export_id,
            request,
            NOW,
            request.end,
            SoftwareVersions("0.1.0", "17", "2", "23"),
            (),
            (),
            semantics,
            request.splits,
            (),
            (),
            request.lifecycle,
        )
        return ExportStatusView(
            export_id,
            ExportStatus.COMPLETED,
            1,
            ExportProgress(1, ExportStage.COMPLETE, 15, 15, 0, 0),
            NOW,
            NOW,
            NOW,
            None,
            None,
            (),
        )


class DerivedCandleRuntime:
    async def get_candles(self, query: object) -> PublicPage[PublicCandleRecord]:
        assert isinstance(query, CandleQuery)
        assert query.interval_seconds in (300, 900)
        open_time = datetime(2026, 9, 27, tzinfo=UTC)
        record = PublicCandleRecord(
            interval_seconds=query.interval_seconds,
            open_time=open_time,
            close_time=open_time + timedelta(seconds=query.interval_seconds),
            open="100",
            high="104",
            low="99",
            close="103",
            base_volume="15",
            quote_volume="1520",
            trade_count=20,
            taker_buy_base_volume="8",
            taker_buy_quote_volume="810",
            is_closed=True,
            source="derived_1m",
            received_time=open_time + timedelta(seconds=query.interval_seconds),
        )
        return PublicPage(
            data=(record,),
            meta=PublicQueryMeta(
                as_of=NOW,
                snapshot_cutoff=NOW,
                snapshot_consistency="bounded_event_time",
                instrument=PublicMarketKey(
                    exchange="binance",
                    market_type=MarketType.USD_M_PERPETUAL,
                    symbol="BTCUSDT",
                ),
                next_cursor=None,
                partial=False,
                coverage=PublicCoverageSummary(
                    state=QueryCoverageState.COMPLETE,
                    reason_codes=(),
                ),
                gaps=(),
                gaps_truncated=False,
                source_semantics={
                    "membership_timestamp": "open_time",
                    "interval_seconds": query.interval_seconds,
                    "source": "derived_1m",
                },
                raw_retained_from=None,
                statistics_retained_from=None,
            ),
        )


def settings() -> Settings:
    return Settings(
        database_url="postgresql://unused",
        api_key="phase11-secret",
        provider_config_path=Path("unused"),
        mcp_allowed_hosts=("testserver",),
        readiness_recovery_stable_seconds=0,
    )


def _source_semantics(selection: object) -> ExportSourceSemantics:
    if isinstance(selection, CandleExportSelection):
        return ExportSourceSemantics(
            selection, "open_time", "market_candles", "is_closed=true", False, False
        )
    if isinstance(selection, StatisticsExportSelection):
        return ExportSourceSemantics(
            selection,
            "start_time",
            "market_statistics",
            "is_final=true",
            False,
            False,
        )
    if isinstance(selection, FundingExportSelection):
        return ExportSourceSemantics(
            selection, "funding_time", "funding_rates", "settled", False, False
        )
    assert isinstance(selection, OpenInterestExportSelection)
    return ExportSourceSemantics(
        selection, "sample_time", "open_interest", "native_observation", False, False
    )


@pytest.mark.asyncio
async def test_training_profile_handoff_and_derived_candle_transport_parity() -> None:
    configured = settings()
    exports = AcceptanceExportRuntime(configured)

    await exports.request_profile_export(TrainingProfileExportRequest())

    assert len(exports.requests) == 1
    request = exports.requests[0]
    assert request.version == 2
    assert len(request.selections) == 15
    assert len({selection_key(item) for item in request.selections}) == 15
    assert all(not selection_key(item).startswith("trades:") for item in request.selections)
    assert {
        item.interval_seconds
        for item in request.selections
        if isinstance(item, CandleExportSelection)
    } == {60}
    assert request.lifecycle is not None
    assert request.lifecycle.evaluation_time == NOW
    assert request.lifecycle.common_static_end == STATIC_END
    assert len(request.lifecycle.selection_static_cutoffs) == 15

    assert exports.manifest is not None
    manifest = decode_manifest(encode_manifest(exports.manifest))
    assert manifest.lifecycle == request.lifecycle
    finality = {item.finality for item in manifest.source_semantics}
    assert "is_closed=true" in finality
    assert "is_final=true" in finality
    assert all(not item.fallback and not item.interpolation for item in manifest.source_semantics)

    candles = DerivedCandleRuntime()
    app = create_app(
        settings=configured,
        provider_registry=ProviderRegistry(),
        market_data_service=cast(MarketDataService, candles),
        export_service=exports,
    )
    await app.state.readiness.evaluate(NOW)
    mcp_readiness = ReadinessRegistry(recovery_stable_seconds=0)
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            mcp_readiness,
            cast(MarketDataService, candles),
            exports=exports,
        ),
        configured,
    )

    async with mounted.server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as rest:
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=mounted.app),
                base_url="http://testserver",
            ) as mcp_http:
                async with streamable_http_client(
                    "http://testserver/", http_client=mcp_http
                ) as streams:
                    async with ClientSession(*streams) as mcp:
                        await mcp.initialize()
                        for interval in (300, 900):
                            arguments = {
                                "exchange": "binance",
                                "market_type": "usd_m_perpetual",
                                "symbol": "BTCUSDT",
                                "interval_seconds": interval,
                                "start": "2026-09-27T00:00:00Z",
                                "end": "2026-09-28T00:00:00Z",
                            }
                            response = await rest.get(
                                "/v1/candles",
                                params=arguments,
                                headers=AUTH,
                            )
                            tool = await mcp.call_tool("get_candles", arguments)

                            assert response.status_code == 200
                            assert tool.is_error is False
                            assert response.json() == tool.structured_content
                            assert response.json()["data"][0]["source"] == "derived_1m"
