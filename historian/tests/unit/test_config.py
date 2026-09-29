from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from historian.config import Settings
from historian.domain.lifecycle import RuntimeProfile


def valid_settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "database_url": "postgresql://historian:password@localhost:5432/historian",
        "api_key": "test-secret",
        "provider_config_path": Path("providers.json"),
        "mcp_allowed_hosts": ["localhost"],
    }
    values.update(overrides)
    return Settings.model_validate(values)


def test_settings_defaults_are_locked() -> None:
    settings = valid_settings()

    assert settings.runtime_profile is RuntimeProfile.NORMAL
    assert settings.bootstrap_start == datetime(2020, 1, 1, tzinfo=UTC)
    assert settings.raw_trade_retention_days == 3
    assert settings.monthly_archive_max_bytes == 536_870_912
    assert settings.archive_hard_max_bytes == 2_147_483_648
    assert settings.archive_min_free_bytes == 536_870_912
    assert settings.archive_min_free_ratio == 0.05
    assert settings.archive_max_parallel_downloads == 1
    assert settings.statistics_retention_days == {
        "PT1M": None,
        "PT1H": None,
        "P1D": None,
        "P1W": None,
        "P1M": None,
        "P1Y": None,
    }
    assert settings.statistics_retention_batch_rows == 5000
    assert settings.statistics_retention_interval_seconds == 3600
    assert settings.archive_daily_publication_grace_hours == 72
    assert settings.archive_monthly_publication_grace_days == 10
    assert settings.archive_verified_retry_ttl_hours == 24
    assert settings.archive_statistics_batch_rows == 500
    assert settings.export_fetch_rows == 10_000
    assert settings.export_arrow_batch_rows == 10_000
    assert settings.export_row_group_rows == 50_000
    assert settings.export_part_max_rows == 250_000
    assert settings.export_heartbeat_seconds == 15
    assert settings.export_claim_stale_seconds == 300
    assert settings.export_max_attempts == 3
    assert settings.export_retry_base_seconds == 5
    assert settings.export_cleanup_after_hours == 24
    assert settings.export_min_free_bytes == 536_870_912
    assert settings.export_min_free_ratio == 0.05
    assert settings.export_max_selections == 100


@pytest.mark.parametrize("days", [0, 8])
def test_raw_trade_retention_must_be_between_one_and_seven(days: int) -> None:
    with pytest.raises(ValidationError):
        valid_settings(raw_trade_retention_days=days)


@pytest.mark.parametrize("ratio", [-0.1, 0.51, 1.1])
def test_archive_free_ratio_must_be_between_zero_and_half(ratio: float) -> None:
    with pytest.raises(ValidationError):
        valid_settings(archive_min_free_ratio=ratio)


@pytest.mark.parametrize("ratio", [0, 0.5])
def test_archive_free_ratio_accepts_boundaries(ratio: float) -> None:
    assert valid_settings(archive_min_free_ratio=ratio).archive_min_free_ratio == ratio


def test_archive_min_free_bytes_accepts_zero() -> None:
    assert valid_settings(archive_min_free_bytes=0).archive_min_free_bytes == 0


def test_statistics_retention_requires_exact_duration_keys() -> None:
    with pytest.raises(ValidationError):
        valid_settings(statistics_retention_days={"PT1M": 90})


def test_statistics_retention_rejects_non_positive_ttl() -> None:
    retention = valid_settings().statistics_retention_days.copy()
    retention["PT1M"] = 0
    with pytest.raises(ValidationError):
        valid_settings(statistics_retention_days=retention)


def test_statistics_retention_parent_cannot_expire_before_child() -> None:
    retention = {
        "PT1M": 90,
        "PT1H": 30,
        "P1D": None,
        "P1W": None,
        "P1M": None,
        "P1Y": None,
    }
    with pytest.raises(ValidationError):
        valid_settings(statistics_retention_days=retention)


def test_production_statistics_retention_profile_is_valid() -> None:
    retention = {
        "PT1M": 90,
        "PT1H": 730,
        "P1D": None,
        "P1W": None,
        "P1M": None,
        "P1Y": None,
    }
    settings = valid_settings(statistics_retention_days=retention)
    assert settings.statistics_retention_days == retention


def test_pool_bounds_and_archive_caps_are_validated() -> None:
    with pytest.raises(ValidationError):
        valid_settings(db_pool_min_size=11, db_pool_max_size=10)
    with pytest.raises(ValidationError):
        valid_settings(monthly_archive_max_bytes=3_000_000_000)
    with pytest.raises(ValidationError):
        valid_settings(archive_max_parallel_downloads=2)


def test_legacy_monthly_archive_cap_name_remains_compatible() -> None:
    settings = valid_settings(archive_monthly_max_bytes=123_456)

    assert settings.monthly_archive_max_bytes == 123_456
    assert settings.archive_monthly_max_bytes == 123_456


def test_required_strings_cannot_be_empty() -> None:
    with pytest.raises(ValidationError):
        valid_settings(api_key="")
    with pytest.raises(ValidationError):
        valid_settings(provider_config_path="")


def test_database_url_accepts_unprefixed_environment_alias(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql://historian:password@db/historian")
    monkeypatch.setenv("HISTORIAN_API_KEY", "test-secret")
    monkeypatch.setenv("HISTORIAN_PROVIDER_CONFIG_PATH", "providers.json")
    monkeypatch.setenv("HISTORIAN_MCP_ALLOWED_HOSTS", '["localhost"]')

    settings = Settings()  # type: ignore[call-arg]

    assert settings.database_url.get_secret_value().endswith("@db/historian")


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("api_port", 0),
        ("db_pool_min_size", 0),
        ("db_command_timeout_seconds", 0),
        ("shutdown_timeout_seconds", 0),
        ("monthly_archive_max_bytes", 0),
        ("archive_hard_max_bytes", 0),
        ("statistics_pt1m_recompute_days", 0),
        ("statistics_pt1h_recompute_days", 0),
        ("statistics_retention_batch_rows", 0),
        ("statistics_retention_interval_seconds", 0),
        ("archive_daily_publication_grace_hours", 0),
        ("archive_monthly_publication_grace_days", 0),
        ("archive_statistics_batch_rows", 0),
        ("open_interest_poll_seconds", 0),
    ],
)
def test_positive_settings_reject_zero(field: str, value: int) -> None:
    with pytest.raises(ValidationError):
        valid_settings(**{field: value})


def test_bootstrap_start_must_be_timezone_aware() -> None:
    with pytest.raises(ValidationError):
        valid_settings(bootstrap_start=datetime(2020, 1, 1))


@pytest.mark.parametrize("hours", [-1, 169])
def test_archive_verified_retry_ttl_is_bounded(hours: int) -> None:
    with pytest.raises(ValidationError):
        valid_settings(archive_verified_retry_ttl_hours=hours)


def test_archive_verified_retry_ttl_accepts_zero() -> None:
    assert valid_settings(archive_verified_retry_ttl_hours=0).archive_verified_retry_ttl_hours == 0


@pytest.mark.parametrize("rows", [0, 5001])
def test_statistics_batch_limits_are_bounded(rows: int) -> None:
    with pytest.raises(ValidationError):
        valid_settings(statistics_retention_batch_rows=rows)
    with pytest.raises(ValidationError):
        valid_settings(archive_statistics_batch_rows=rows)


def test_settings_repr_hides_secrets() -> None:
    settings = valid_settings()
    representation = repr(settings)

    assert "test-secret" not in representation
    assert "password" not in representation


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("export_fetch_rows", 99),
        ("export_fetch_rows", 100_001),
        ("export_arrow_batch_rows", 99),
        ("export_row_group_rows", 999),
        ("export_part_max_rows", 9_999),
        ("export_heartbeat_seconds", 4),
        ("export_claim_stale_seconds", 59),
        ("export_max_attempts", 11),
        ("export_retry_base_seconds", 301),
        ("export_cleanup_after_hours", 169),
        ("export_min_free_bytes", -1),
        ("export_min_free_ratio", 0.51),
        ("export_max_selections", 1001),
    ],
)
def test_export_settings_are_bounded(field: str, value: int | float) -> None:
    with pytest.raises(ValidationError):
        valid_settings(**{field: value})


@pytest.mark.parametrize(
    "values",
    [
        {"export_arrow_batch_rows": 20_000, "export_row_group_rows": 10_000},
        {"export_row_group_rows": 300_000, "export_part_max_rows": 250_000},
    ],
)
def test_export_writer_limits_must_be_monotonic(values: dict[str, int]) -> None:
    with pytest.raises(ValidationError):
        valid_settings(**values)
