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
    # Three identical primary contracts and three identical fallback contracts each deduplicate.
    assert len(manifest.materialization_union) == 2
    assert len({r.resolved_requirement_id for r in manifest.materialization_union}) == 2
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


def test_sparse_funding_requirement_preserves_last_observation_and_age_budget():
    from predict_engine.runtime.implementations import FeaturePipelineRegistry
    from tests.support.runtime import binding, contract

    c = contract(names=("funding_rate",))
    c = c.model_copy(
        update={
            "rules": tuple(r.model_copy(update={"maximum_age_seconds": 21600}) for r in c.rules)
        }
    )
    requirements = FeaturePipelineRegistry.default().requirements(binding(c).pipeline, c)
    funding = next(r for r in requirements if r.requirement_id == "funding")
    assert funding.parameters["lookback_minutes"] >= 361
    assert funding.parameters["include_last_observation_before_start"] is True


def test_trade_activity_requirement_cannot_offer_candle_as_sufficient_source():
    from predict_engine.runtime.implementations import FeaturePipelineRegistry
    from tests.support.runtime import binding, contract

    c = contract(names=("log_agg_event_count_1m",))
    requirements = FeaturePipelineRegistry.default().requirements(binding(c).pipeline, c)
    requirement = next(r for r in requirements if r.requirement_id == "price-anchor-and-bars")
    assert "candle" not in requirement.parameters["data_types_any_of"]
    assert requirement.parameters["required_feature_names"] == ("log_agg_event_count_1m",)


def test_explicit_context_binding_and_unknown_requirement_kind():
    from predict_engine.runtime.contracts import InputRequirementSpec
    from predict_engine.runtime.requirements import resolve_requirement

    item = InputRequirementSpec(
        requirement_id="context",
        kind="market_series_v1",
        schema_version="market_data_batch_v1",
        parameters={
            "instrument_binding": "explicit",
            "instrument": {**BTC.model_dump(mode="json"), "symbol": "ETHUSDT"},
        },
    )
    resolved = resolve_requirement(item, BTC)
    assert resolved.instrument.symbol == "ETHUSDT"
    with pytest.raises(ValueError, match="MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE"):
        resolve_requirement(item.model_copy(update={"kind": "unknown"}), BTC)
