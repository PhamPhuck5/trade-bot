from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from historian.app import create_app
from historian.config import Settings
from historian.runtime.providers import ProviderRegistry


def unstarted_app() -> FastAPI:
    settings = Settings.model_validate(
        {
            "database_url": "postgresql://u:p@localhost/db",
            "api_key": "mcp-secret",
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "mcp_allowed_hosts": ["testserver"],
        }
    )
    return create_app(settings=settings, provider_registry=ProviderRegistry())


@pytest.mark.asyncio
async def test_mcp_authentication_precedes_readiness_and_protocol() -> None:
    app = unstarted_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        payload = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}
        missing = await client.post("/mcp", json=payload)
        wrong = await client.post("/mcp", json=payload, headers={"Authorization": "Bearer wrong"})
        unready = await client.post(
            "/mcp", json=payload, headers={"Authorization": "Bearer mcp-secret"}
        )

    assert missing.status_code == 401
    assert wrong.status_code == 401
    assert unready.status_code == 503
    assert unready.headers.get("location") is None
    assert unready.json()["error"]["code"] == "historian_not_ready"


@pytest.mark.asyncio
async def test_health_bypasses_mcp_authentication() -> None:
    app = unstarted_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        assert (await client.get("/health/live")).status_code == 200
        assert (await client.get("/health/ready")).status_code == 503
