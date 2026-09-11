"""Explicit dependencies shared by Historian MCP tools."""

from dataclasses import dataclass

from historian.runtime.readiness import ReadinessRegistry


@dataclass(frozen=True, slots=True)
class BuildInfo:
    service_name: str
    service_version: str
    schema_version: int


@dataclass(frozen=True, slots=True)
class MCPApplicationContext:
    build: BuildInfo
    readiness: ReadinessRegistry
