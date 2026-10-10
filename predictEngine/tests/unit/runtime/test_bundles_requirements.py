import pytest
from pydantic import ValidationError

from predict_engine.runtime.bundles import BundleCatalog, HorizonBundleCapabilities
from predict_engine.runtime.contracts import ModelRole, TaskName
from predict_engine.runtime.requirements import RequirementPlanner, RequirementRequest
from tests.support.phase3 import BTC
from tests.support.runtime import FixtureBundle


def test_union_preserves_canonical_contracts_and_deduplicates_bound_series():
    bundle = FixtureBundle()
    catalog = BundleCatalog.from_loaded((bundle,))
    manifest = RequirementPlanner(catalog).describe(
        RequirementRequest(instrument=BTC, horizons_minutes=(5,))
    )
    assert set(manifest.contracts[5]) == set(TaskName)
    assert manifest.contracts[5][TaskName.DIRECTION][ModelRole.PRIMARY] == (
        bundle.capabilities.bindings[TaskName.DIRECTION][ModelRole.PRIMARY].contract
    )
    assert len(manifest.materialization_union) == 1
    assert manifest.materialization_union[0].instrument == BTC
    assert manifest.materialization_union[0].parameters["lookback_minutes"] == 61


def test_primary_only_requires_explicit_restricted_admission():
    bundle = FixtureBundle(primary_only=True)
    with pytest.raises(ValueError, match="PRIMARY_ONLY_DIAGNOSTICS_REQUIRED"):
        BundleCatalog.from_loaded((bundle,))
    catalog = BundleCatalog.from_loaded((bundle,), allow_primary_only_diagnostics=True)
    assert catalog.get_optional(5).capabilities.restricted_diagnostics


def test_role_swap_cannot_activate():
    payload = FixtureBundle().capabilities.model_dump(mode="json")
    payload["bindings"]["direction"]["PRIMARY"] = payload["bindings"]["direction"]["FALLBACK"]
    with pytest.raises(ValidationError, match="MODEL_INPUT_CONTRACT_MISMATCH"):
        HorizonBundleCapabilities.model_validate(payload)


def test_processing_swap_cannot_activate():
    payload = FixtureBundle().capabilities.model_dump(mode="json")
    payload["bindings"]["direction"]["PRIMARY"]["processing"] = payload["bindings"]["direction"][
        "FALLBACK"
    ]["processing"]
    with pytest.raises(ValidationError, match="MODEL_INPUT_CONTRACT_MISMATCH"):
        HorizonBundleCapabilities.model_validate(payload)


def test_unknown_pipeline_rejected_before_activation():
    payload = FixtureBundle().capabilities.model_dump(mode="json")
    payload["bindings"]["direction"]["PRIMARY"]["pipeline"]["implementation_id"] = "unknown"
    with pytest.raises(ValueError, match="MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE"):
        BundleCatalog.from_loaded(
            (
                type(
                    "Bundle",
                    (),
                    {"capabilities": HorizonBundleCapabilities.model_validate(payload)},
                )(),
            )
        )
