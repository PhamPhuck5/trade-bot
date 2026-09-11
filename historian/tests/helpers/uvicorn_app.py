"""Local Uvicorn smoke-test factory with an in-process fake provider."""

import os
from datetime import UTC, datetime
from pathlib import Path

from fastapi import FastAPI

from historian.app import create_app
from historian.config import Settings
from historian.runtime.providers import ProviderRegistry

from .runtime import FakeProvider


def create_test_app() -> FastAPI:
    dsn = os.environ["TEST_DATABASE_URL"]
    settings = Settings.model_validate(
        {
            "database_url": dsn,
            "api_key": os.environ["TEST_API_KEY"],
            "provider_config_path": Path(__file__).parents[1] / "fixtures" / "providers.json",
            "readiness_recovery_stable_seconds": 0,
            "mcp_allowed_hosts": ["127.0.0.1:*", "localhost:*"],
        }
    )
    registry = ProviderRegistry()
    registry.register("fake", lambda _spec, _credentials: FakeProvider(frontier=datetime.now(UTC)))
    return create_app(settings=settings, provider_registry=registry)
