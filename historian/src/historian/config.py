"""Validated runtime configuration loaded from environment variables."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal

from pydantic import AliasChoices, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from historian.domain.lifecycle import RuntimeProfile, StaticPolicy
from historian.domain.statistics import DurationCode
from historian.statistics.retention import (
    DEFAULT_STATISTICS_RETENTION,
    StatisticsRetentionPolicy,
)

PositiveInt = Annotated[int, Field(gt=0)]

MATERIALIZED_CANDLE_INTERVALS_SECONDS = frozenset({60})
QUERY_CANDLE_INTERVALS_SECONDS = frozenset({60, 300, 900})
NATIVE_OI_RESOLUTIONS_SECONDS = frozenset({60, 300})
MATERIALIZED_STATISTICS_DURATIONS = frozenset(DurationCode)
MATERIALIZED_STATISTICS_SCHEMA_VERSIONS = frozenset({1})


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
    runtime_profile: RuntimeProfile = RuntimeProfile.NORMAL
    bootstrap_start: datetime = datetime(2020, 1, 1, tzinfo=UTC)
    training_export_start: datetime = datetime(2020, 1, 1, tzinfo=UTC)
    training_export_instruments: tuple[str, ...] = (
        "binance:usd_m_perpetual:BTCUSDT",
        "binance:usd_m_perpetual:ETHUSDT",
        "binance:usd_m_perpetual:SOLUSDT",
    )
    candle_static_delay_seconds: Annotated[int, Field(ge=0)] = 0
    funding_static_delay_seconds: Annotated[int, Field(ge=0)] = 0
    open_interest_static_delay_seconds: Annotated[int, Field(ge=0)] = 0
    statistics_static_delay_seconds: Annotated[int, Field(ge=0)] = 0
    raw_trade_retention_days: Annotated[int, Field(ge=1, le=7)] = 3
    monthly_archive_max_bytes: PositiveInt = Field(
        default=536_870_912,
        validation_alias=AliasChoices(
            "monthly_archive_max_bytes",
            "archive_monthly_max_bytes",
            "HISTORIAN_MONTHLY_ARCHIVE_MAX_BYTES",
            "HISTORIAN_ARCHIVE_MONTHLY_MAX_BYTES",
        ),
    )
    archive_hard_max_bytes: PositiveInt = 2_147_483_648
    archive_scratch_max_bytes: PositiveInt | None = None
    archive_min_free_bytes: Annotated[int, Field(ge=0)] = 536_870_912
    archive_min_free_ratio: Annotated[float, Field(ge=0.0, le=0.5)] = 0.05
    archive_max_parallel_downloads: Literal[1] = 1
    archive_daily_publication_grace_hours: PositiveInt = 72
    archive_monthly_publication_grace_days: PositiveInt = 10
    archive_verified_retry_ttl_hours: Annotated[int, Field(ge=0, le=168)] = 24
    archive_statistics_batch_rows: Annotated[int, Field(ge=1, le=5_000)] = 500
    statistics_pt1m_recompute_days: PositiveInt = 1
    statistics_pt1h_recompute_days: PositiveInt = 7
    statistics_retention_days: dict[DurationCode, int | None] = Field(
        default_factory=lambda: dict(DEFAULT_STATISTICS_RETENTION)
    )
    statistics_retention_batch_rows: Annotated[int, Field(ge=1, le=5_000)] = 5000
    statistics_retention_interval_seconds: PositiveInt = 3600
    open_interest_poll_seconds: PositiveInt = 60
    archive_temp_dir: Path = Path("/data/archive-tmp")
    export_dir: Path = Path("/data/exports")
    export_fetch_rows: Annotated[int, Field(ge=100, le=100_000)] = 10_000
    export_arrow_batch_rows: Annotated[int, Field(ge=100, le=100_000)] = 10_000
    export_row_group_rows: Annotated[int, Field(ge=1_000, le=1_000_000)] = 50_000
    export_part_max_rows: Annotated[int, Field(ge=10_000, le=5_000_000)] = 250_000
    export_heartbeat_seconds: Annotated[int, Field(ge=5, le=300)] = 15
    export_claim_stale_seconds: Annotated[int, Field(ge=60, le=3_600)] = 300
    export_max_attempts: Annotated[int, Field(ge=1, le=10)] = 3
    export_retry_base_seconds: Annotated[int, Field(ge=1, le=300)] = 5
    export_cleanup_after_hours: Annotated[int, Field(ge=1, le=168)] = 24
    export_min_free_bytes: Annotated[int, Field(ge=0)] = 536_870_912
    export_min_free_ratio: Annotated[float, Field(ge=0.0, le=0.5)] = 0.05
    export_max_selections: Annotated[int, Field(ge=1, le=1_000)] = 100
    log_level: Literal["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"] = "INFO"
    mcp_allowed_hosts: Annotated[tuple[str, ...], Field(min_length=1)]
    mcp_allowed_origins: tuple[str, ...] = ()
    mcp_max_request_bytes: PositiveInt = 1_048_576
    query_default_limit: PositiveInt = 500
    query_max_limit: Annotated[int, Field(gt=0, le=5000)] = 5000
    query_max_symbols: Annotated[int, Field(gt=0, le=100)] = 100
    query_max_gap_metadata: Annotated[int, Field(gt=0, le=100)] = 100
    query_max_response_bytes: Annotated[int, Field(gt=0, le=8_388_608)] = 8_388_608
    cursor_max_bytes: Annotated[int, Field(gt=0, le=2048)] = 2048
    query_candle_intervals_seconds: frozenset[int] = Field(
        default_factory=lambda: frozenset(QUERY_CANDLE_INTERVALS_SECONDS)
    )
    export_candle_intervals_seconds: frozenset[int] = Field(
        default_factory=lambda: frozenset(MATERIALIZED_CANDLE_INTERVALS_SECONDS)
    )
    query_open_interest_resolutions_seconds: frozenset[int] = Field(
        default_factory=lambda: frozenset({60, 300})
    )
    query_statistics_durations: frozenset[DurationCode] = Field(
        default_factory=lambda: frozenset(DurationCode)
    )
    query_statistics_schema_versions: frozenset[int] = Field(default_factory=lambda: frozenset({1}))

    @property
    def archive_monthly_max_bytes(self) -> int:
        """Return the monthly archive cap under its legacy Phase 5 name."""

        return self.monthly_archive_max_bytes

    @property
    def static_policy(self) -> StaticPolicy:
        """Return the immutable lifecycle policy configured for this process."""

        return StaticPolicy(
            candle_delay=timedelta(seconds=self.candle_static_delay_seconds),
            funding_delay=timedelta(seconds=self.funding_static_delay_seconds),
            open_interest_delay=timedelta(seconds=self.open_interest_static_delay_seconds),
            statistics_delay=timedelta(seconds=self.statistics_static_delay_seconds),
            daily_archive_grace=timedelta(hours=self.archive_daily_publication_grace_hours),
            monthly_archive_grace=timedelta(days=self.archive_monthly_publication_grace_days),
        )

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

    @field_validator("bootstrap_start", "training_export_start")
    @classmethod
    def validate_aware_datetime(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("datetime must include a timezone")
        return value.astimezone(UTC)

    @field_validator("training_export_instruments")
    @classmethod
    def validate_training_export_instruments(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        pattern = re.compile(r"^[a-z0-9_]+:[a-z0-9_]+:[A-Z0-9]+$")
        if not value or len(value) != len(set(value)) or any(
            pattern.fullmatch(item) is None for item in value
        ):
            raise ValueError("invalid training export instruments")
        return value

    @field_validator("statistics_retention_days")
    @classmethod
    def validate_statistics_retention(
        cls, value: dict[DurationCode, int | None]
    ) -> dict[DurationCode, int | None]:
        StatisticsRetentionPolicy(days=value).validate()
        return value

    @field_validator(
        "query_candle_intervals_seconds",
        "export_candle_intervals_seconds",
        "query_open_interest_resolutions_seconds",
        "query_statistics_schema_versions",
        mode="before",
    )
    @classmethod
    def validate_numeric_query_capabilities_raw(cls, value: object) -> object:
        if not isinstance(value, (list, tuple, set, frozenset)) or any(
            type(item) is not int for item in value
        ):
            raise ValueError("query capability values must be integers")
        return value

    @field_validator("query_candle_intervals_seconds")
    @classmethod
    def validate_query_candle_intervals(cls, value: frozenset[int]) -> frozenset[int]:
        if (
            not value
            or any(type(item) is not int or item <= 0 for item in value)
            or not value <= QUERY_CANDLE_INTERVALS_SECONDS
        ):
            raise ValueError("invalid query candle intervals")
        return value

    @field_validator("export_candle_intervals_seconds")
    @classmethod
    def validate_export_candle_intervals(cls, value: frozenset[int]) -> frozenset[int]:
        if not value or value != MATERIALIZED_CANDLE_INTERVALS_SECONDS:
            raise ValueError("invalid export candle intervals")
        return value

    @field_validator("query_open_interest_resolutions_seconds")
    @classmethod
    def validate_query_oi_resolutions(cls, value: frozenset[int]) -> frozenset[int]:
        if (
            not value
            or any(type(item) is not int or item <= 0 for item in value)
            or not value <= NATIVE_OI_RESOLUTIONS_SECONDS
        ):
            raise ValueError("invalid query open-interest resolutions")
        return value

    @field_validator("query_statistics_durations")
    @classmethod
    def validate_query_statistics_durations(
        cls, value: frozenset[DurationCode]
    ) -> frozenset[DurationCode]:
        if not value or not value <= MATERIALIZED_STATISTICS_DURATIONS:
            raise ValueError("invalid query statistics durations")
        return value

    @field_validator("query_statistics_schema_versions")
    @classmethod
    def validate_query_statistics_schema_versions(cls, value: frozenset[int]) -> frozenset[int]:
        if (
            not value
            or any(type(item) is not int or item <= 0 for item in value)
            or not value <= MATERIALIZED_STATISTICS_SCHEMA_VERSIONS
        ):
            raise ValueError("invalid query statistics schema versions")
        return value

    @model_validator(mode="after")
    def validate_related_limits(self) -> Settings:
        if self.db_pool_min_size > self.db_pool_max_size:
            raise ValueError("db_pool_min_size cannot exceed db_pool_max_size")
        if self.monthly_archive_max_bytes > self.archive_hard_max_bytes:
            raise ValueError("monthly_archive_max_bytes cannot exceed archive_hard_max_bytes")
        if self.provider_retry_initial_seconds > self.provider_retry_max_seconds:
            raise ValueError("provider retry initial delay cannot exceed maximum delay")
        if self.query_default_limit > self.query_max_limit:
            raise ValueError("query_default_limit cannot exceed query_max_limit")
        if not (
            self.export_arrow_batch_rows <= self.export_row_group_rows <= self.export_part_max_rows
        ):
            raise ValueError(
                "export_arrow_batch_rows must not exceed "
                "export_row_group_rows or export_part_max_rows"
            )
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide validated settings instance."""

    return Settings()  # type: ignore[call-arg]
