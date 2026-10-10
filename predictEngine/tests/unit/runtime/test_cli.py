import json

import pytest

from predict_engine.runtime.cli import main
from tests.support.runtime import metadata_activation
from tests.unit.runtime.test_service import request
from tests.validation.native_fixture import tiny_native_package


@pytest.fixture(scope="module")
def native_case(tmp_path_factory):
    return tiny_native_package(tmp_path_factory.mktemp("phase7-cli-native"))


def config(tmp_path, case):
    path = metadata_activation(tmp_path / "admission", case)
    target = tmp_path / "runtime-config.json"
    target.write_text(
        json.dumps(
            {
                "bundle_paths": {"5": str(path), "60": "missing-activation.json"},
                "policy": {"audit_enabled": False},
            }
        ),
        encoding="utf-8",
    )
    return target


def test_public_api_is_importable():
    from predict_engine.runtime import (
        InferenceRuntime,
        ModelInputContract,
        PredictionEnvelope,
        PredictionRequest,
        RequirementRequest,
        RuntimePolicy,
    )

    assert InferenceRuntime and ModelInputContract and PredictionEnvelope and PredictionRequest
    assert RequirementRequest and RuntimePolicy


def test_cli_describe_preserves_contracts_and_reports_inactive_horizon(
    native_case, tmp_path, capsys
):
    code = main(
        [
            "describe",
            "--runtime-config",
            str(config(tmp_path, native_case)),
            "--instrument",
            "binance:usd_m_perpetual:BTCUSDT",
            "--horizons",
            "5,60",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert set(payload["contracts"]["5"]) == {"direction", "forward_return", "realized_risk"}
    assert payload["materialization_union"]
    assert payload["unavailable_horizons"] == [60]


def test_cli_predict_returns_typed_partial_results(native_case, tmp_path, capsys):
    cfg = config(tmp_path, native_case)
    req = tmp_path / "request.json"
    req.write_text(request(horizons=(5, 60)).model_dump_json(), encoding="utf-8")
    code = main(["predict", "--runtime-config", str(cfg), "--request", str(req)])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert [r["horizon_minutes"] for r in payload["results"]] == [5, 60]
    assert payload["results"][1]["status"] == "failed"
    assert payload["audit_status"] == "disabled"


def test_cli_rejects_nonlocal_configuration(tmp_path, capsys):
    cfg = tmp_path / "config.json"
    cfg.write_text(
        json.dumps({"bundle_paths": {}, "historian_url": "http://localhost"}), encoding="utf-8"
    )
    assert (
        main(
            [
                "describe",
                "--runtime-config",
                str(cfg),
                "--instrument",
                "binance:usd_m_perpetual:BTCUSDT",
                "--horizons",
                "5",
            ]
        )
        == 2
    )
    assert "RUNTIME_CONFIG_INVALID" in capsys.readouterr().err
