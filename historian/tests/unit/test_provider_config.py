import json
from pathlib import Path
from typing import Any

import pytest

from historian.runtime.providers import (
    ProviderConfigError,
    ProviderRegistry,
    load_provider_configuration,
)


def valid_document() -> dict[str, Any]:
    return {
        "config_version": 1,
        "providers": [
            {
                "id": "binance_primary",
                "adapter": "binance",
                "enabled": True,
                "required_for_ready": True,
                "environment": "production",
                "disconnect_grace_seconds": 30,
                "credential_env": {},
                "markets": [
                    {
                        "type": "spot",
                        "symbols": ["BTCUSDT", "ETHUSDT"],
                        "feeds": {
                            "agg_trade": {
                                "enabled": True,
                                "required_for_ready": True,
                                "max_lag_seconds": 30,
                                "poll_seconds": None,
                            }
                        },
                    }
                ],
            }
        ],
    }


def write_config(path: Path, document: dict[str, Any]) -> Path:
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_loads_strict_single_provider_configuration(tmp_path: Path) -> None:
    config = load_provider_configuration(
        write_config(tmp_path / "providers.json", valid_document())
    )

    assert [provider.id for provider in config.providers] == ["binance_primary"]
    assert config.providers[0].markets[0].symbols == ("BTCUSDT", "ETHUSDT")
    assert config.credentials["binance_primary"].values == {}


@pytest.mark.parametrize("version", [0, 2])
def test_rejects_unsupported_version(tmp_path: Path, version: int) -> None:
    document = valid_document()
    document["config_version"] = version
    with pytest.raises(ProviderConfigError, match="unsupported_config_version"):
        load_provider_configuration(write_config(tmp_path / "providers.json", document))


def test_rejects_unknown_fields_and_duplicates(tmp_path: Path) -> None:
    document = valid_document()
    provider = document["providers"][0]
    provider["unexpected"] = True
    with pytest.raises(ProviderConfigError, match="invalid_provider_config"):
        load_provider_configuration(write_config(tmp_path / "providers.json", document))

    document = valid_document()
    document["providers"] = [document["providers"][0], document["providers"][0]]
    with pytest.raises(ProviderConfigError, match="duplicate_provider_id"):
        load_provider_configuration(write_config(tmp_path / "providers.json", document))


def test_rejects_duplicate_symbols_and_missing_poll_interval(tmp_path: Path) -> None:
    document = valid_document()
    market = document["providers"][0]["markets"][0]
    market["symbols"] = ["BTCUSDT", "BTCUSDT"]
    with pytest.raises(ProviderConfigError, match="duplicate_symbol"):
        load_provider_configuration(write_config(tmp_path / "providers.json", document))

    document = valid_document()
    feeds = document["providers"][0]["markets"][0]["feeds"]
    feeds["open_interest"] = {
        "enabled": True,
        "required_for_ready": True,
        "max_lag_seconds": 30,
        "poll_seconds": None,
    }
    with pytest.raises(ProviderConfigError, match="poll_seconds_required"):
        load_provider_configuration(write_config(tmp_path / "providers.json", document))


def test_resolves_credentials_as_secrets_without_leaking(tmp_path: Path) -> None:
    document = valid_document()
    provider = document["providers"][0]
    provider["credential_env"] = {"api_secret": "EXCHANGE_SECRET"}
    path = write_config(tmp_path / "providers.json", document)

    config = load_provider_configuration(path, environ={"EXCHANGE_SECRET": "super-secret"})
    assert config.credentials["binance_primary"].values["api_secret"].get_secret_value() == (
        "super-secret"
    )
    assert "super-secret" not in repr(config)

    with pytest.raises(ProviderConfigError, match="missing_provider_credential") as error:
        load_provider_configuration(path, environ={})
    assert "super-secret" not in str(error.value)


def test_registry_rejects_unknown_adapter() -> None:
    config_path = Path(__file__).parents[1] / "fixtures" / "providers.json"
    config = load_provider_configuration(config_path)
    registry = ProviderRegistry()
    with pytest.raises(ProviderConfigError, match="unknown_provider_adapter"):
        registry.build_all(config.providers, config.credentials)


def test_shipped_provider_config_enables_only_phase5_executable_feeds() -> None:
    configuration = load_provider_configuration(
        Path(__file__).parents[2] / "providers.example.json"
    )

    enabled = {
        feed_name
        for provider in configuration.providers
        for market in provider.markets
        for feed_name, feed in market.feeds.items()
        if feed.enabled
    }
    assert enabled == {"agg_trade", "candle"}


def test_phase6_compose_config_enables_only_agg_trade() -> None:
    configuration = load_provider_configuration(
        Path(__file__).parents[2] / "providers.phase6.json"
    )

    assert configuration.api_only is False
    assert [provider.id for provider in configuration.providers if provider.enabled] == [
        "binance_primary"
    ]
    enabled = {
        feed_name
        for provider in configuration.providers
        for market in provider.markets
        for feed_name, feed in market.feeds.items()
        if feed.enabled
    }
    assert enabled == {"agg_trade"}


def test_api_only_must_be_explicit_when_all_providers_are_disabled(tmp_path: Path) -> None:
    document = valid_document()
    document["providers"][0]["enabled"] = False
    with pytest.raises(ProviderConfigError, match="^no_enabled_provider$"):
        load_provider_configuration(write_config(tmp_path / "disabled.json", document))

    document["api_only"] = True
    configuration = load_provider_configuration(write_config(tmp_path / "api-only.json", document))
    assert configuration.api_only is True
    assert ProviderRegistry().build_all(configuration.providers, configuration.credentials) == ()


def test_phase5_compose_config_is_explicit_api_only() -> None:
    configuration = load_provider_configuration(Path(__file__).parents[2] / "providers.phase5.json")

    assert configuration.api_only is True
    assert not any(provider.enabled for provider in configuration.providers)
