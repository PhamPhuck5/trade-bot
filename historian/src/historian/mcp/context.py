"""Explicit dependencies shared by Historian MCP tools."""

from __future__ import annotations

from dataclasses import dataclass

from historian.runtime.readiness import ReadinessRegistry
from historian.services.exports import TrainingExportService
from historian.services.queries import MarketDataService


@dataclass(frozen=True, slots=True)
class BuildInfo:
    service_name: str
    service_version: str
    schema_version: int


@dataclass(frozen=True, slots=True)
class MCPApplicationContext:
    build: BuildInfo
    readiness: ReadinessRegistry
    queries: MarketDataService
    query_default_limit: int = 500
    exports: TrainingExportService | None = None
    max_response_bytes: int = 8_388_608
