"""Query and export capability configuration."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from historian.config import Settings
from historian.domain.lifecycle import RuntimeProfile
from historian.domain.statistics import DurationCode


def settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "database_url": "postgresql://historian:password@localhost/historian",
        "api_key": "test-secret",
        "provider_config_path": Path("providers.json"),
        "mcp_allowed_hosts": ["localhost"],
    }
    values.update(overrides)
    return Settings.model_validate(values)


def test_query_capabilities_defaults_are_locked() -> None:
    actual = settings()
    assert (actual.query_default_limit, actual.query_max_limit, actual.query_max_symbols) == (
        500,
        5000,
        100,
    )
    assert (
        actual.query_max_gap_metadata,
        actual.query_max_response_bytes,
        actual.cursor_max_bytes,
    ) == (100, 8_388_608, 2048)
    assert actual.runtime_profile is RuntimeProfile.NORMAL
    assert actual.query_candle_intervals_seconds == frozenset({60, 300, 900})
    assert actual.export_candle_intervals_seconds == frozenset({60})
    assert actual.query_open_interest_resolutions_seconds == frozenset({60, 300})
    assert actual.query_statistics_durations == frozenset(DurationCode)
    assert actual.query_statistics_schema_versions == frozenset({1})
    assert actual.static_policy.candle_delay == timedelta(0)
    assert actual.static_policy.funding_delay == timedelta(0)
    assert actual.static_policy.open_interest_delay == timedelta(0)
    assert actual.static_policy.statistics_delay == timedelta(0)
    assert actual.static_policy.daily_archive_grace == timedelta(hours=72)
    assert actual.static_policy.monthly_archive_grace == timedelta(days=10)
    assert actual.training_export_start == datetime(2020, 1, 1, tzinfo=UTC)
    assert actual.training_export_instruments == (
        "binance:usd_m_perpetual:BTCUSDT",
        "binance:usd_m_perpetual:ETHUSDT",
        "binance:usd_m_perpetual:SOLUSDT",
    )


@pytest.mark.parametrize(
    ("field", "invalid"),
    [
        ("query_candle_intervals_seconds", []),
        ("query_candle_intervals_seconds", [0]),
        ("query_candle_intervals_seconds", [120]),
        ("export_candle_intervals_seconds", []),
        ("export_candle_intervals_seconds", [300]),
        ("query_open_interest_resolutions_seconds", []),
        ("query_open_interest_resolutions_seconds", [-1]),
        ("query_open_interest_resolutions_seconds", [900]),
        ("query_statistics_durations", []),
        ("query_statistics_durations", ["PT5M"]),
        ("query_statistics_schema_versions", []),
        ("query_statistics_schema_versions", [0]),
        ("query_statistics_schema_versions", [2]),
    ],
)
def test_query_capabilities_reject_invalid_allowlist(field: str, invalid: object) -> None:
    with pytest.raises(ValidationError):
        settings(**{field: invalid})


def test_query_capabilities_accept_subsets_from_json_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "HISTORIAN_DATABASE_URL", "postgresql://historian:password@localhost/historian"
    )
    monkeypatch.setenv("HISTORIAN_API_KEY", "test-secret")
    monkeypatch.setenv("HISTORIAN_PROVIDER_CONFIG_PATH", "providers.json")
    monkeypatch.setenv("HISTORIAN_MCP_ALLOWED_HOSTS", '["localhost"]')
    monkeypatch.setenv("HISTORIAN_QUERY_CANDLE_INTERVALS_SECONDS", "[60]")
    monkeypatch.setenv("HISTORIAN_QUERY_OPEN_INTEREST_RESOLUTIONS_SECONDS", "[300]")
    monkeypatch.setenv("HISTORIAN_QUERY_STATISTICS_DURATIONS", '["PT1M","P1D"]')
    monkeypatch.setenv("HISTORIAN_QUERY_STATISTICS_SCHEMA_VERSIONS", "[1]")
    actual = Settings()  # type: ignore[call-arg]
    assert actual.query_open_interest_resolutions_seconds == frozenset({300})
    assert actual.query_statistics_durations == frozenset({DurationCode.PT1M, DurationCode.P1D})


@pytest.mark.parametrize(
    "field",
    [
        "candle_static_delay_seconds",
        "funding_static_delay_seconds",
        "open_interest_static_delay_seconds",
        "statistics_static_delay_seconds",
    ],
)
def test_static_delays_reject_negative_values(field: str) -> None:
    with pytest.raises(ValidationError):
        settings(**{field: -1})


@pytest.mark.parametrize(
    "instruments",
    [
        (),
        ("BTCUSDT",),
        ("binance:usd_m_perpetual:",),
        ("binance:usd_m_perpetual:btcusdt",),
        (
            "binance:usd_m_perpetual:BTCUSDT",
            "binance:usd_m_perpetual:BTCUSDT",
        ),
    ],
)
def test_training_profile_rejects_malformed_or_duplicate_instruments(
    instruments: tuple[str, ...],
) -> None:
    with pytest.raises(ValidationError):
        settings(training_export_instruments=instruments)


def test_training_export_start_must_be_timezone_aware() -> None:
    with pytest.raises(ValidationError):
        settings(training_export_start=datetime(2020, 1, 1))


@pytest.mark.parametrize(
    "field",
    [
        "query_default_limit",
        "query_max_limit",
        "query_max_symbols",
        "query_max_gap_metadata",
        "query_max_response_bytes",
        "cursor_max_bytes",
    ],
)
def test_query_capabilities_reject_nonpositive_limits(field: str) -> None:
    with pytest.raises(ValidationError):
        settings(**{field: 0})


def test_query_capabilities_default_limit_cannot_exceed_maximum() -> None:
    with pytest.raises(ValidationError):
        settings(query_default_limit=501, query_max_limit=500)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("query_max_limit", 5001),
        ("query_max_symbols", 101),
        ("query_max_gap_metadata", 101),
        ("query_max_response_bytes", 8_388_609),
        ("cursor_max_bytes", 2049),
    ],
)
def test_query_capabilities_hard_ceiling_cannot_be_raised(field: str, value: int) -> None:
    with pytest.raises(ValidationError):
        settings(**{field: value})


@pytest.mark.parametrize(
    "field",
    [
        "query_candle_intervals_seconds",
        "query_open_interest_resolutions_seconds",
        "query_statistics_schema_versions",
    ],
)
@pytest.mark.parametrize("invalid", [True, 1.0, "1"])
def test_query_capabilities_reject_coercible_numeric_values(field: str, invalid: object) -> None:
    with pytest.raises(ValidationError):
        settings(**{field: [invalid]})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("HISTORIAN_QUERY_CANDLE_INTERVALS_SECONDS", "[60.0]"),
        ("HISTORIAN_QUERY_OPEN_INTEREST_RESOLUTIONS_SECONDS", '["300"]'),
        ("HISTORIAN_QUERY_STATISTICS_SCHEMA_VERSIONS", "[true]"),
    ],
)
def test_query_capabilities_reject_coercible_json_array_members(
    monkeypatch: pytest.MonkeyPatch, field: str, value: str
) -> None:
    monkeypatch.setenv(field, value)
    with pytest.raises(ValidationError):
        settings()
