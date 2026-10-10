import json

import pytest

from predict_engine.models import adapters
from predict_engine.models.bundles import load_horizon_bundle
from predict_engine.runtime.contracts import ModelRole
from tests.support.runtime import metadata_activation
from tests.validation.native_fixture import tiny_native_package


@pytest.fixture(scope="module")
def native_case(tmp_path_factory):
    return tiny_native_package(tmp_path_factory.mktemp("phase7-native"))


def test_describe_admission_never_loads_native_estimators(native_case, tmp_path, monkeypatch):
    path = metadata_activation(tmp_path, native_case)
    monkeypatch.setattr(
        adapters, "load_native", lambda *a: pytest.fail("native load during describe")
    )
    bundle = load_horizon_bundle(path)
    assert set(bundle.capabilities.bindings) == {"direction", "forward_return", "realized_risk"}
    assert bundle.capabilities.supported_fallback_conditions == {
        "partial_core_window",
        "bounded_delay",
    }


def test_primary_only_diagnostic_exposes_no_fallback(native_case, tmp_path):
    path = metadata_activation(tmp_path, native_case, status="PRIMARY_ONLY_VALIDATED")
    with pytest.raises(ValueError, match="PRIMARY_ONLY_DIAGNOSTICS_REQUIRED"):
        load_horizon_bundle(path)
    bundle = load_horizon_bundle(path, allow_primary_only_diagnostics=True)
    assert all(set(roles) == {ModelRole.PRIMARY} for roles in bundle.capabilities.bindings.values())
    assert bundle.capabilities.restricted_diagnostics


def test_corrupt_validation_receipt_rejected_before_native_load(native_case, tmp_path, monkeypatch):
    path = metadata_activation(tmp_path, native_case)
    root = json.loads(path.read_bytes())["evaluation_root"]
    from pathlib import Path

    (Path(root) / "locked_oos_receipt.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(adapters, "load_native", lambda *a: pytest.fail("premature model load"))
    with pytest.raises(ValueError):
        load_horizon_bundle(path)


@pytest.mark.parametrize("status", ["HORIZON_BUNDLE_REJECTED", "OOS_INCONCLUSIVE", "BLOCKED"])
def test_nonvalidated_candidate_cannot_activate(native_case, tmp_path, monkeypatch, status):
    path = metadata_activation(tmp_path, native_case, status=status)
    monkeypatch.setattr(adapters, "load_native", lambda *a: pytest.fail("premature model load"))
    with pytest.raises(ValueError, match="RUNTIME_BUNDLE_NOT_VALIDATED"):
        load_horizon_bundle(path)
