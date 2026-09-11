"""Validated runtime configuration loaded from environment variables."""

from __future__ import annotations

from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal

from pydantic import AliasChoices, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

Duration = Literal["PT1M", "PT1H", "P1D", "P1W", "P1M", "P1Y"]
PositiveInt = Annotated[int, Field(gt=0)]

_DURATIONS: tuple[Duration, ...] = ("PT1M", "PT1H", "P1D", "P1W", "P1M", "P1Y")
_RETENTION_EDGES: tuple[tuple[Duration, Duration], ...] = (
    ("PT1M", "PT1H"),
    ("PT1H", "P1D"),
    ("P1D", "P1W"),
    ("P1D", "P1M"),
    ("P1D", "P1Y"),
)


def _default_statistics_retention() -> dict[Duration, int | None]:
    return {duration: None for duration in _DURATIONS}


class Settings(BaseSettings):
    """Historian settings with startup-time validation and redacted secrets."""

    model_config = SettingsConfigDict(
        env_prefix="HISTORIAN_",
        case_sensitive=False,
        extra="ignore",
        validate_default=True,
    )

    database_url: SecretStr = Field(
        validation_alias=AliasChoices("database_url", "DATABASE_URL", "HISTORIAN_DATABASE_URL")
    )
    api_key: SecretStr
    provider_config_path: Path = Field(
        validation_alias=AliasChoices(
            "provider_config_path", "HISTORIAN_PROVIDER_CONFIG_PATH", "HISTORIAN_PROVIDERS_FILE"
        )
    )

    api_host: str = "0.0.0.0"
    api_port: PositiveInt = 8000
    db_pool_min_size: PositiveInt = 2
    db_pool_max_size: PositiveInt = 10
    db_command_timeout_seconds: PositiveInt = 30
    shutdown_timeout_seconds: PositiveInt = 30
    startup_progress_log_interval_seconds: PositiveInt = 5
    provider_retry_initial_seconds: PositiveInt = 1
    provider_retry_max_seconds: PositiveInt = 60
    readiness_recovery_stable_seconds: Annotated[int, Field(ge=0)] = 10
    bootstrap_start: datetime = datetime(2020, 1, 1, tzinfo=UTC)
    raw_trade_retention_days: Annotated[int, Field(ge=1, le=7)] = 3
    archive_monthly_max_bytes: PositiveInt = 536_870_912
    archive_hard_max_bytes: PositiveInt = 2_147_483_648
    archive_min_free_bytes: PositiveInt = 536_870_912
    archive_min_free_ratio: Annotated[float, Field(gt=0, lt=1)] = 0.05
    archive_max_parallel_downloads: Literal[1] = 1
    statistics_pt1m_recompute_days: PositiveInt = 1
    statistics_pt1h_recompute_days: PositiveInt = 7
    statistics_retention_days: dict[Duration, int | None] = Field(
        default_factory=_default_statistics_retention
    )
    statistics_retention_batch_rows: PositiveInt = 5000
    statistics_retention_interval_seconds: PositiveInt = 3600
    open_interest_poll_seconds: PositiveInt = 60
    archive_temp_dir: Path = Path("/data/archive-tmp")
    export_dir: Path = Path("/data/exports")
    log_level: Literal["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"] = "INFO"
    mcp_allowed_hosts: Annotated[tuple[str, ...], Field(min_length=1)]
    mcp_allowed_origins: tuple[str, ...] = ()
    mcp_max_request_bytes: PositiveInt = 1_048_576

    @field_validator("api_key")
    @classmethod
    def validate_api_key(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value().strip():
            raise ValueError("api_key must not be empty")
        return value

    @field_validator("provider_config_path", mode="before")
    @classmethod
    def validate_provider_config_path(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            raise ValueError("provider_config_path must not be empty")
        return value

    @field_validator("mcp_allowed_hosts", "mcp_allowed_origins")
    @classmethod
    def validate_mcp_security_values(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if any(not item.strip() for item in value):
            raise ValueError("MCP host and origin values must not be empty")
        return value

    @field_validator("bootstrap_start")
    @classmethod
    def validate_bootstrap_start(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("bootstrap_start must include a timezone")
        return value.astimezone(UTC)

    @field_validator("statistics_retention_days")
    @classmethod
    def validate_statistics_retention(
        cls, value: dict[Duration, int | None]
    ) -> dict[Duration, int | None]:
        if set(value) != set(_DURATIONS):
            raise ValueError(
                "statistics_retention_days must contain exactly the supported durations"
            )
        if any(days is not None and days <= 0 for days in value.values()):
            raise ValueError("statistics retention values must be positive days or null")
        for child, parent in _RETENTION_EDGES:
            child_days = value[child]
            parent_days = value[parent]
            if parent_days is not None and (child_days is None or parent_days < child_days):
                raise ValueError(f"{parent} retention cannot be shorter than {child}")
        return value

    @model_validator(mode="after")
    def validate_related_limits(self) -> Settings:
        if self.db_pool_min_size > self.db_pool_max_size:
            raise ValueError("db_pool_min_size cannot exceed db_pool_max_size")
        if self.archive_monthly_max_bytes > self.archive_hard_max_bytes:
            raise ValueError("archive_monthly_max_bytes cannot exceed archive_hard_max_bytes")
        if self.provider_retry_initial_seconds > self.provider_retry_max_seconds:
            raise ValueError("provider retry initial delay cannot exceed maximum delay")
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide validated settings instance."""

    return Settings()  # type: ignore[call-arg]
