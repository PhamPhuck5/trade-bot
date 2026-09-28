import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import cast
from uuid import UUID, uuid4

import httpx
import httpx2
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from historian.api.schemas.exports import PublicTrainingExportRequest
from historian.app import create_app
from historian.config import Settings
from historian.domain.errors import ExportNotCompletedError, ExportNotFoundError
from historian.domain.exports import (
    ExportProgress,
    ExportStage,
    ExportStatus,
    TrainingExportRequest,
)
from historian.mcp.context import BuildInfo, MCPApplicationContext
from historian.mcp.server import create_mcp
from historian.runtime.providers import ProviderRegistry
from historian.runtime.readiness import ReadinessRegistry
from historian.services.exports import ArtifactDownload, ExportStatusView, TrainingExportService
from historian.services.queries import MarketDataService

NOW = datetime(2026, 9, 1, tzinfo=UTC)
AUTH = {"Authorization": "Bearer export-secret"}


class ExportServiceSpy:
    def __init__(self, artifact: ArtifactDownload | None = None) -> None:
        self.requests: list[TrainingExportRequest] = []
        self.export_id = uuid4()
        self.artifact_id = uuid4()
        self.artifact = artifact

    def status(self) -> ExportStatusView:
        return ExportStatusView(
            self.export_id,
            ExportStatus.PENDING,
            0,
            ExportProgress(1, ExportStage.QUEUED, 1, 0, 0, 0),
            NOW,
            NOW,
            None,
            None,
            None,
            (),
        )

    async def request_export(self, request: TrainingExportRequest) -> ExportStatusView:
        self.requests.append(request)
        return self.status()

    async def get_export(self, export_id: UUID) -> ExportStatusView:
        assert export_id == self.export_id
        return self.status()

    async def get_artifact(self, export_id: UUID, artifact_id: UUID) -> ArtifactDownload:
        assert (export_id, artifact_id) == (self.export_id, self.artifact_id)
        assert self.artifact is not None
        return self.artifact

    async def get_manifest(self, export_id: UUID):  # type: ignore[no-untyped-def]
        if export_id != self.export_id:
            raise ExportNotFoundError({"export_id": str(export_id)})
        raise ExportNotCompletedError({"export_id": str(export_id)})


async def route_app(service: ExportServiceSpy, *, ready: bool = True):  # type: ignore[no-untyped-def]
    settings = Settings.model_validate(
        {
            "database_url": "postgresql://u:p@localhost/db",
            "api_key": "export-secret",
            "provider_config_path": __file__,
            "mcp_allowed_hosts": ["testserver"],
            "readiness_recovery_stable_seconds": 0,
        }
    )
    app = create_app(
        settings=settings,
        provider_registry=ProviderRegistry(),
        market_data_service=cast(MarketDataService, object()),
    )
    app.state.export_service = cast(TrainingExportService, service)
    if ready:
        await app.state.readiness.evaluate(NOW)
    return app


def request_body() -> dict[str, object]:
    return {
        "version": 1,
        "start": "2024-01-01T00:00:00Z",
        "end": "2024-01-02T00:00:00Z",
        "selections": [
            {
                "data_type": "candles",
                "instrument": {
                    "exchange": "binance",
                    "market_type": "spot",
                    "symbol": "BTCUSDT",
                },
                "interval_seconds": 60,
            }
        ],
    }


@pytest.mark.asyncio
async def test_rest_export_discovery_and_strict_request() -> None:
    service = ExportServiceSpy()
    app = await route_app(service)
    paths = app.openapi()["paths"]
    assert paths["/v1/datasets/exports"]["post"]["responses"]["202"]
    assert "/v1/datasets/exports/{export_id}" in paths
    assert "/v1/datasets/exports/{export_id}/manifest" in paths
    assert "/v1/datasets/exports/{export_id}/artifacts/{artifact_id}" in paths
    selection_schema = json.dumps(
        app.openapi()["components"]["schemas"][PublicTrainingExportRequest.__name__]
    )
    assert all(
        name in selection_schema
        for name in ("candles", "funding", "open_interest", "market_statistics")
    )
    assert '"trades"' not in selection_schema

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.post("/v1/datasets/exports", headers=AUTH, json=request_body())
        invalid = await client.post(
            "/v1/datasets/exports",
            headers=AUTH,
            json=request_body() | {"unexpected": True},
        )
        raw_trades = request_body()
        raw_trades["selections"] = [
            {
                "data_type": "trades",
                "instrument": {
                    "exchange": "binance",
                    "market_type": "spot",
                    "symbol": "BTCUSDT",
                },
            }
        ]
        rejected_trades = await client.post("/v1/datasets/exports", headers=AUTH, json=raw_trades)

    assert response.status_code == 202
    assert response.json()["status"] == "pending"
    assert response.json()["export_id"] == str(service.export_id)
    assert len(service.requests) == 1
    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "invalid_request"
    assert rejected_trades.status_code == 422
    assert len(service.requests) == 1


@pytest.mark.asyncio
async def test_rest_artifact_streams_verified_bytes_and_headers(tmp_path: Path) -> None:
    content = b"parquet-test-bytes"
    path = tmp_path / "artifact.parquet"
    path.write_bytes(content)
    digest = hashlib.sha256(content).hexdigest()
    artifact = ArtifactDownload(path, "candles-test.parquet", len(content), digest)
    service = ExportServiceSpy(artifact)
    app = await route_app(service)
    url = f"/v1/datasets/exports/{service.export_id}/artifacts/{service.artifact_id}"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        unauthorized = await client.get(url)
        response = await client.get(url, headers=AUTH)

    assert unauthorized.status_code == 401
    assert response.status_code == 200
    assert response.content == content
    assert response.headers["content-length"] == str(len(content))
    assert response.headers["etag"] == f'"sha256:{digest}"'
    assert response.headers["x-checksum-sha256"] == digest
    assert response.headers["content-type"] == "application/vnd.apache.parquet"


@pytest.mark.asyncio
async def test_rest_status_manifest_errors_uuid_validation_and_readiness() -> None:
    service = ExportServiceSpy()
    app = await route_app(service)
    unready = await route_app(service, ready=False)
    status_url = f"/v1/datasets/exports/{service.export_id}"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        status_response = await client.get(status_url, headers=AUTH)
        manifest_response = await client.get(f"{status_url}/manifest", headers=AUTH)
        invalid_uuid = await client.get("/v1/datasets/exports/not-a-uuid", headers=AUTH)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=unready), base_url="http://testserver"
    ) as client:
        not_ready = await client.post("/v1/datasets/exports", headers=AUTH, json=request_body())

    assert status_response.status_code == 200
    assert status_response.json()["progress"]["stage"] == "queued"
    assert manifest_response.status_code == 409
    assert manifest_response.json()["error"]["code"] == "export_not_completed"
    assert invalid_uuid.status_code == 422
    assert invalid_uuid.json()["error"]["code"] == "invalid_request"
    assert not_ready.status_code == 503
    assert not_ready.json()["error"]["code"] == "historian_not_ready"


@pytest.mark.asyncio
async def test_mcp_export_discovery_request_and_status_parity() -> None:
    service = ExportServiceSpy()
    rest_app = await route_app(service)
    settings = Settings.model_validate(
        {
            "database_url": "postgresql://u:p@localhost/db",
            "api_key": "export-secret",
            "provider_config_path": __file__,
            "mcp_allowed_hosts": ["testserver"],
        }
    )
    mounted = create_mcp(
        MCPApplicationContext(
            BuildInfo("historian", "0.1.0", 10),
            ReadinessRegistry(recovery_stable_seconds=0),
            cast(MarketDataService, object()),
            exports=cast(TrainingExportService, service),
        ),
        settings,
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=rest_app), base_url="http://testserver"
    ) as rest_client:
        rest_created = await rest_client.post(
            "/v1/datasets/exports", headers=AUTH, json=request_body()
        )

    async with mounted.server.session_manager.run():
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=mounted.app),
            base_url="http://testserver",
        ) as client:
            async with streamable_http_client("http://testserver/", http_client=client) as streams:
                async with ClientSession(*streams) as session:
                    await session.initialize()
                    tools = await session.list_tools()
                    names = [tool.name for tool in tools.tools]
                    assert len(names) == 13
                    assert names[-2:] == ["request_training_export", "get_training_export"]
                    request_tool = tools.tools[-2]
                    schema_text = json.dumps(request_tool.input_schema)
                    assert '"trades"' not in schema_text
                    assert "path" not in schema_text.lower()

                    created = await session.call_tool(
                        "request_training_export", {"request": request_body()}
                    )
                    status = await session.call_tool(
                        "get_training_export", {"export_id": str(service.export_id)}
                    )

    assert created.is_error is False
    assert status.is_error is False
    assert rest_created.status_code == 202
    assert rest_created.json() == created.structured_content
    assert created.structured_content == status.structured_content
    assert created.structured_content["export_id"] == str(service.export_id)
    expected = PublicTrainingExportRequest.model_validate(request_body()).to_domain()
    assert service.requests == [expected, expected]
