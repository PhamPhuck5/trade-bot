from datetime import timedelta
from importlib.util import find_spec

import pytest

from predict_engine.simulation import contracts
from predict_engine.simulation.contracts import SimulationError
from predict_engine.simulation.inputs import validate_inputs
from tests.unit.simulation.test_simulator import case
from tests.validation.test_preflight_lifecycle import claim, frozen
from tests.validation.test_preflight_lifecycle import eligible as eligible


def test_locked_replay_has_explicit_window_lineage_and_capability():
    assert hasattr(contracts, "LockedReplayWindow")
    assert hasattr(contracts, "EvaluationLineage")
    assert hasattr(contracts, "ReplayAuthorization")


def test_development_inputs_remain_accepted():
    inputs, _ = case()
    validate_inputs(inputs)


def test_unavailable_reference_roles_form_one_no_exposure_capital_event():
    from predict_engine.validation.source import capital_directions
    from tests.validation.support import fixture_prediction

    first = fixture_prediction(
        comparator_id="baseline",
        role="PRIMARY",
        prediction_status="NO_PREDICTION",
        signal_status="NO_PREDICTION",
        raw_probabilities=None,
        calibrated_probabilities=None,
        fused_score=None,
    )
    second = first.model_copy(update={"role": "FALLBACK"})
    actual = capital_directions((first, second))
    assert len(actual) == 1
    assert actual[0].role == "UNAVAILABLE"
    assert actual[0].signal_status == "NO_PREDICTION"
    with pytest.raises(ValueError, match="REPLAY_PATH_MIXED"):
        capital_directions((fixture_prediction(), fixture_prediction(role="FALLBACK")))


def test_source_api_is_separate_from_development_reader():
    assert find_spec("predict_engine.validation.source") is not None


def locked_inputs(manifest):
    from predict_engine.simulation.contracts import (
        EvaluationLineage,
        LockedReplayWindow,
        PolicyConfig,
        SimulationConfig,
    )
    from tests.unit.simulation.test_simulator import T

    inputs, _ = case(coverage=False)
    start, end = manifest.locked_oos.start, manifest.locked_oos.end
    delta = start - T
    window = LockedReplayWindow(
        fold_id="f", evaluation_id=manifest.evaluation_id, start=start, end=end
    )
    lineage = EvaluationLineage(
        evaluation_id=manifest.evaluation_id,
        dataset_id=manifest.request.dataset.artifact_id,
        dataset_sha256=manifest.request.dataset.sha256,
        receipt_id="a" * 64,
        policy_sha256=manifest.horizon_evidence[0].policy.sha256,
    )
    inputs = inputs.model_copy(
        update=dict(
            fold=window,
            lineage=lineage,
            universe=manifest.universe,
            horizon_minutes=manifest.horizons[0],
            predictions=tuple(
                p.model_copy(
                    update=dict(
                        decision_time=p.decision_time + delta,
                        available_time=p.available_time + delta,
                        instrument=manifest.universe[0],
                        horizon_minutes=manifest.horizons[0],
                    )
                )
                for p in inputs.predictions
            ),
            bars=tuple(
                b.model_copy(
                    update=dict(
                        bar_start=b.bar_start + delta,
                        available_time=b.available_time + delta,
                        instrument=manifest.universe[0],
                    )
                )
                for b in inputs.bars
            ),
        )
    )
    policy = PolicyConfig(
        config=SimulationConfig.model_validate(
            manifest.model_dump(mode="json")["execution_assumptions"]["policies"][
                str(inputs.horizon_minutes)
            ]
        ),
        threshold=0.2,
    )
    return inputs, policy


def test_structural_locked_input_and_authorization_are_denied(eligible, tmp_path):
    from predict_engine.simulation.contracts import ReplayAuthorization

    manifest = frozen(eligible)
    inputs, policy = locked_inputs(manifest)
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        validate_inputs(inputs)
    authorization = ReplayAuthorization(evaluation_id=manifest.evaluation_id, receipt_id="a" * 64)
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        validate_inputs(inputs, authorization=authorization)


def test_authentication_rejects_input_and_policy_substitutions(eligible, tmp_path):
    from predict_engine.simulation.simulator import simulate
    from predict_engine.validation.source import (
        authorized_replay_inputs,
        frozen_policy,
        replay_authorization,
    )

    manifest = frozen(eligible)
    receipt = claim(manifest, tmp_path / "registry")
    from tests.validation.test_preflight_lifecycle import checked

    inputs = authorized_replay_inputs(
        checked(eligible),
        manifest,
        receipt,
        tmp_path / "registry",
        (),
        path_id="natural",
        horizon_minutes=5,
    )
    policy = frozen_policy(manifest, 5)
    authorization = replay_authorization(manifest, receipt, tmp_path / "registry", inputs, policy)
    validate_inputs(inputs, authorization=authorization)
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        validate_inputs(
            inputs.model_copy(update={"path_id": "swapped"}), authorization=authorization
        )
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        simulate(inputs, policy.model_copy(update={"threshold": 0.3}), authorization=authorization)


def test_source_factory_rejects_structural_inputs_even_with_real_receipt(eligible, tmp_path):
    from predict_engine.validation.source import frozen_policy, replay_authorization

    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    inputs, _ = locked_inputs(manifest)
    inputs = inputs.model_copy(
        update={"lineage": inputs.lineage.model_copy(update={"receipt_id": receipt.receipt_id})}
    )
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        replay_authorization(
            manifest, receipt, registry, inputs, frozen_policy(manifest, inputs.horizon_minutes)
        )


def test_shared_accounting_identical_for_verified_locked_and_development_window(eligible, tmp_path):
    from predict_engine.simulation.contracts import DevelopmentFold
    from predict_engine.simulation.simulator import simulate
    from predict_engine.validation.source import (
        authorized_replay_inputs,
        frozen_policy,
        replay_authorization,
    )
    from tests.validation.test_preflight_lifecycle import checked

    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    inputs = authorized_replay_inputs(
        checked(eligible), manifest, receipt, registry, (), path_id="natural", horizon_minutes=5
    )
    policy = frozen_policy(manifest, 5)
    auth = replay_authorization(manifest, receipt, registry, inputs, policy)
    development = inputs.model_copy(
        update=dict(
            fold=DevelopmentFold(
                fold_id=inputs.fold.fold_id,
                train_end=inputs.fold.start - timedelta(days=1),
                validation_start=inputs.fold.start,
                validation_end=inputs.fold.end,
                sealed_start=inputs.fold.end + timedelta(days=1),
            ),
            lineage=case()[0].lineage,
        )
    )
    expected = simulate(development, policy)
    actual = simulate(inputs, policy, authorization=auth)
    assert actual.ledger == expected.ledger
    assert actual.net_pnl == expected.net_pnl


def test_only_declared_policy_scenario_is_authorized(eligible, tmp_path):
    from predict_engine.validation.source import (
        authorized_replay_inputs,
        replay_authorization,
        replay_policy,
    )
    from tests.validation.test_preflight_lifecycle import checked

    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    scenario = next(
        s for s in manifest.request.stress.scenarios if s.kind == "cost" and s.cost_multiplier == 2
    )
    inputs = authorized_replay_inputs(
        checked(eligible),
        manifest,
        receipt,
        registry,
        (),
        path_id=scenario.scenario_id,
        horizon_minutes=5,
        scenario_id=scenario.scenario_id,
    )
    policy = replay_policy(manifest, 5, scenario_id=scenario.scenario_id)
    auth = replay_authorization(
        manifest, receipt, registry, inputs, policy, scenario_id=scenario.scenario_id
    )
    validate_inputs(inputs, authorization=auth)
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        replay_authorization(manifest, receipt, registry, inputs, policy, scenario_id="arbitrary")
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        replay_authorization(
            manifest,
            receipt,
            registry,
            inputs,
            policy.model_copy(update={"threshold": 0.3}),
            scenario_id=scenario.scenario_id,
        )


def test_computed_endpoint_uses_actual_locked_window(eligible, tmp_path):
    from predict_engine.simulation.inputs import guard_computed_times
    from predict_engine.validation.source import (
        authorized_replay_inputs,
        frozen_policy,
        replay_authorization,
    )
    from tests.validation.test_preflight_lifecycle import checked

    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    inputs = authorized_replay_inputs(
        checked(eligible), manifest, receipt, registry, (), path_id="natural", horizon_minutes=5
    )
    auth = replay_authorization(manifest, receipt, registry, inputs, frozen_policy(manifest, 5))
    assert guard_computed_times(inputs, (manifest.locked_oos.end,), authorization=auth)
    assert not guard_computed_times(
        inputs, (manifest.locked_oos.end + timedelta(minutes=1),), authorization=auth
    )


def test_source_factory_rejects_prediction_outcome_substitution(tmp_path, monkeypatch):
    from tests.experiments.support import START, row_at
    from tests.validation.test_preflight_lifecycle import make_eligible

    eligible = make_eligible(
        tmp_path,
        monkeypatch,
        dataset_rows=[
            row_at(START, feature_variant_id="dev"),
            row_at(START + timedelta(days=247), feature_variant_id="oos"),
        ],
    )
    from predict_engine.validation.source import authorized_replay_inputs, read_oos
    from tests.validation.support import fixture_prediction
    from tests.validation.test_preflight_lifecycle import checked

    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    checked_case = checked(eligible)
    row = read_oos(checked_case, manifest, receipt, registry).to_pylist()[0]
    prediction = fixture_prediction(
        base_example_id=row["base_example_id"],
        feature_variant_id=row["feature_variant_id"],
        variant_kind=row["variant_kind"],
        instrument=row["symbol"],
        symbol=row["symbol"],
        exchange=row["exchange"],
        market_type=row["market_type"],
        decision_time=row["decision_time"],
        available_time=row["decision_time"],
        label_end_time=row["label_end_time"],
        horizon_minutes=5,
        target_direction="down",
        prediction_status="AVAILABLE",
        signal_status="PASS",
    )
    with pytest.raises(ValueError, match="PAIRED_OUTCOME_MISMATCH"):
        authorized_replay_inputs(
            checked_case,
            manifest,
            receipt,
            registry,
            (prediction,),
            path_id="natural",
            horizon_minutes=5,
        )


@pytest.mark.parametrize("field", ["expiry", "affected_start", "affected_end"])
def test_metric_boundary_rejects_computed_sealed_ledger_times(field):
    from predict_engine.simulation.metrics import fold_metrics
    from predict_engine.simulation.simulator import simulate

    inputs, policy = case()
    replay = simulate(inputs, policy)
    row = replay.ledger[0].model_copy(update={field: inputs.fold.sealed_start})
    replay = replay.model_copy(update={"ledger": (row, *replay.ledger[1:])})
    with pytest.raises(SimulationError, match="LOCKED_OOS_ACCESS_DENIED"):
        fold_metrics(inputs, replay, policy)


def test_missing_required_funding_status_is_explicit(eligible, tmp_path):
    from predict_engine.validation.source import authorized_replay_inputs
    from tests.validation.test_preflight_lifecycle import checked

    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    inputs = authorized_replay_inputs(
        checked(eligible), manifest, receipt, registry, (), path_id="natural", horizon_minutes=5
    )
    assert inputs.funding == () and inputs.funding_coverage == ()
    assert inputs.lineage.model_dump()["funding_status"] == "MISSING_REQUIRED"


def test_verified_real_funding_payment_artifact_is_half_open_and_suppression_recorded(
    eligible, tmp_path
):
    import json
    from hashlib import sha256

    import pyarrow as pa
    import pyarrow.parquet as pq

    from predict_engine.simulation.artifacts import canonical, file_digest
    from predict_engine.simulation.replay_source import funding_schema
    from predict_engine.validation.contracts import ArtifactRef
    from predict_engine.validation.source import authorized_replay_inputs
    from tests.validation.test_preflight_lifecycle import checked

    source = json.loads(eligible.roots["dataset"].read_bytes())
    manifest = frozen(eligible)
    start, end = manifest.locked_oos.start, manifest.locked_oos.end
    root = tmp_path / "funding"
    root.mkdir()
    events = [
        dict(
            instrument="BTCUSDT",
            event_time=t,
            available_time=t,
            rate=0.001,
            source_ref="real-payment",
        )
        for t in (start + timedelta(hours=1), end)
    ]
    coverage = [
        dict(
            instrument="BTCUSDT",
            start=start,
            end=end,
            complete=True,
            source_ref="real-payment",
            event_count=1,
        )
    ]
    for name, values in (("events", events), ("coverage", coverage)):
        pq.write_table(
            pa.Table.from_pylist(values, schema=funding_schema(name)), root / f"{name}.parquet"
        )
    payload = dict(
        schema_version=1,
        dataset_id=source["dataset_id"],
        dataset_sha256=source["parquet_sha256"],
        fold_manifest_sha256=eligible.request.fold_manifest.sha256,
        universe=["BTCUSDT"],
        locked_oos_state="SEALED/NOT_EVALUATED",
        start=start.isoformat().replace("+00:00", "Z"),
        end=end.isoformat().replace("+00:00", "Z"),
        files={n: file_digest(root / n) for n in ("events.parquet", "coverage.parquet")},
    )
    payload["artifact_id"] = sha256(canonical(payload)).hexdigest()
    (root / "manifest.json").write_bytes(canonical(payload))
    sums = {
        n: file_digest(root / n) for n in ("manifest.json", "events.parquet", "coverage.parquet")
    }
    (root / "checksums.json").write_bytes(canonical(sums))
    ref = ArtifactRef(
        artifact_id="funding",
        sha256=sums["manifest.json"],
        kind="funding-payment",
        schema_version=1,
    )
    eligible.roots["funding"] = root / "manifest.json"
    eligible.request = eligible.request.model_copy(update={"funding_artifact": ref})
    checked_case = checked(eligible)
    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    inputs = authorized_replay_inputs(
        checked_case, manifest, receipt, registry, (), path_id="natural", horizon_minutes=5
    )
    assert len(inputs.funding) == 1 and inputs.funding[0].event_time < end
    assert inputs.funding_coverage[0].complete
    assert inputs.lineage.funding_artifact_sha256 == ref.sha256
    scenario = next(
        s
        for s in manifest.request.stress.scenarios
        if s.kind == "funding" and s.funding_mode == "required_missing"
    )
    suppressed = authorized_replay_inputs(
        checked_case,
        manifest,
        receipt,
        registry,
        (),
        path_id=scenario.scenario_id,
        horizon_minutes=5,
        scenario_id=scenario.scenario_id,
    )
    assert suppressed.funding == () and suppressed.funding_coverage == ()
    assert suppressed.lineage.model_dump()["funding_status"] == "INTENTIONALLY_SUPPRESSED_REQUIRED"
    assert suppressed.lineage.model_dump()["scenario_id"] == scenario.scenario_id


def test_shared_entry_authenticates_once_independent_of_event_count(tmp_path, monkeypatch):
    from predict_engine.simulation.event_study import event_study
    from predict_engine.validation.source import (
        _ReplayProof,
        authorized_replay_inputs,
        frozen_policy,
        read_oos,
        replay_authorization,
    )
    from tests.experiments.support import START, row_at
    from tests.validation.support import fixture_prediction
    from tests.validation.test_preflight_lifecycle import checked, make_eligible

    eligible = make_eligible(
        tmp_path,
        monkeypatch,
        dataset_rows=[
            row_at(START, feature_variant_id="dev"),
            *[
                row_at(START + timedelta(days=247, minutes=i), feature_variant_id=f"oos-{i}")
                for i in range(3)
            ],
        ],
    )
    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    checked_case = checked(eligible)
    rows = read_oos(checked_case, manifest, receipt, registry).to_pylist()
    # Source has a bounded controlled observation. Repeated API calls must each authenticate once.
    predictions = tuple(
        fixture_prediction(
            base_example_id=r["base_example_id"],
            feature_variant_id=r["feature_variant_id"],
            variant_kind=r["variant_kind"],
            instrument=r["symbol"],
            symbol=r["symbol"],
            exchange=r["exchange"],
            market_type=r["market_type"],
            decision_time=r["decision_time"],
            available_time=r["decision_time"],
            label_end_time=r["label_end_time"],
            horizon_minutes=5,
            target_direction=r["target_direction"],
            prediction_status="AVAILABLE",
            signal_status="PASS",
        )
        for r in rows
    )
    inputs = authorized_replay_inputs(
        checked_case, manifest, receipt, registry, predictions, path_id="natural", horizon_minutes=5
    )
    policy = frozen_policy(manifest, 5)
    auth = replay_authorization(manifest, receipt, registry, inputs, policy)
    calls = []
    original = _ReplayProof.verify

    def spy(self, *args):
        calls.append(1)
        return original(self, *args)

    monkeypatch.setattr(_ReplayProof, "verify", spy)
    from predict_engine.simulation.inputs import guard_computed_times
    from predict_engine.simulation.metrics import fold_metrics
    from predict_engine.simulation.simulator import check_policy, simulate

    validate_inputs(inputs, authorization=auth)
    assert len(calls) == 1
    check_policy(inputs, policy, authorization=auth)
    assert len(calls) == 2
    event_study(inputs, policy, authorization=auth)
    assert len(calls) == 3
    replay = simulate(inputs, policy, authorization=auth)
    assert len(calls) == 4
    fold_metrics(inputs, replay, policy, authorization=auth)
    assert len(calls) == 5
    guard_computed_times(inputs, (inputs.fold.validation_end,), authorization=auth)
    assert len(calls) == 6
