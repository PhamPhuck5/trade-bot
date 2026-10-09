import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from hashlib import sha256
from importlib.util import find_spec
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.contracts import ExperimentConfig, canonical_id
from predict_engine.experiments.dataset import verify_dataset
from predict_engine.experiments.folds import FoldManifest, plan_folds
from predict_engine.experiments.oos import LockedOosSeal
from predict_engine.experiments.populations import FrozenReview, InputReview
from predict_engine.simulation.artifacts import canonical, file_digest, schema_for
from predict_engine.simulation.contracts import DevelopmentFold, SimulationConfig
from predict_engine.simulation.metrics import AGGREGATION, DAILY_ALLOCATION
from predict_engine.validation.contracts import (
    ArtifactRef,
    ComparatorSelection,
    EvaluationError,
    EvaluationManifest,
    FrozenComparator,
    FrozenComparatorSet,
    SliceConfig,
    StressConfig,
    evaluation_id,
)
from predict_engine.validation.lifecycle import authorize_replay, unlock, verify_receipt
from predict_engine.validation.preflight import checked_evaluation, freeze_manifest, preflight
from tests.experiments.support import START, row_at, write_dataset
from tests.unit.simulation.test_handoff_replay_source import checked_handoff_fixture

from .support import ENV_SHA, REVISION, fixture_manifest, fixture_request


def test_metadata_preflight_and_receipt_lifecycle_exist():
    assert find_spec("predict_engine.validation.preflight") is not None
    assert find_spec("predict_engine.validation.lifecycle") is not None


def test_mandatory_classes_match_inherited_assessor():
    from predict_engine.experiments.assessment import assess_inputs

    from .support import fixture_request

    config = ExperimentConfig.model_validate_json(
        Path("config/phase04_2026_short_history_v1.json").read_bytes()
    )
    primary = next(
        c
        for c in config.contracts
        if (c.task, c.role, c.horizon_minutes) == ("direction", "PRIMARY", 5)
    )
    fallback = next(
        c
        for c in config.contracts
        if (c.task, c.role, c.horizon_minutes) == ("direction", "FALLBACK", 5)
    )
    row = row_at(START, c__range_1m=0.8, anchor_time=START - timedelta(seconds=180))
    assessment = assess_inputs(pa.Table.from_pylist([row]), primary, fallback)
    assert set(assessment["material_classes"][0].as_py()) == set(
        fixture_request().slices.mandatory_classes
    )
    assert assessment["role"][0].as_py() == "FALLBACK"


def test_blocked_preflight_aggregates_and_never_scans(tmp_path, monkeypatch):
    from predict_engine.validation.preflight import checked_evaluation, preflight

    monkeypatch.setattr("pyarrow.dataset.dataset", lambda *a, **k: pytest.fail("scanner"))
    result = preflight(
        fixture_request(),
        {},
        current_revision="dirty",
        environment_checksum="f" * 64,
        revision_clean=False,
    )
    assert result.status == "BLOCKED"
    assert result.locked_oos_state == "SEALED/NOT_EVALUATED"
    codes = {i.code for i in result.issues}
    assert {
        "DIRTY_REVISION_NOT_CANONICAL",
        "ENVIRONMENT_CHECKSUM_MISMATCH",
        "BUNDLE_MANIFEST_MISMATCH",
        "STRATEGY_POLICY_MISMATCH",
        "RAW_STRESS_INPUT_UNAVAILABLE",
    } <= codes
    with pytest.raises(EvaluationError):
        checked_evaluation(result, fixture_request(), {})


def test_structural_manifest_has_no_unlock_authority(tmp_path):
    from predict_engine.validation.lifecycle import unlock

    with pytest.raises(EvaluationError, match="EVALUATION_MANIFEST_INVALID"):
        unlock(
            fixture_manifest(),
            tmp_path,
            current_revision=REVISION,
            environment_checksum=ENV_SHA,
            revision_clean=True,
        )


def put(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(_json_bytes(value))
    return file_digest(path)


def publication(root, completed=False):
    sums = {
        p.relative_to(root).as_posix(): file_digest(p)
        for p in root.rglob("*")
        if p.is_file() and p.name not in ("checksums.json", "completion.json")
    }
    put(root / "checksums.json", sums)
    if completed:
        put(
            root / "completion.json",
            {"state": "COMPLETED", "checksums_sha256": file_digest(root / "checksums.json")},
        )


def make_eligible(
    tmp_path,
    monkeypatch,
    *,
    dataset_rows=None,
    fixture_minimum_rows=None,
    native_root=None,
    locked_window_minutes=None,
):
    # Reuse the native Phase 5 metadata fixture, then replace its mocked Phase 4
    # boundary with a real package. No production validator is mocked during checks.
    candidate_root, _, _ = checked_handoff_fixture.__wrapped__(tmp_path, monkeypatch)
    monkeypatch.undo()
    dataset_root = write_dataset(
        tmp_path / "dataset",
        dataset_rows
        if dataset_rows is not None
        else [row_at(START), row_at(START + timedelta(days=247))],
    )
    dataset = verify_dataset(dataset_root)
    data = json.loads(Path("config/phase04_2026_short_history_v1.json").read_bytes())
    data["dataset_id"] = dataset.manifest.dataset_id
    data["contracts"] = [c for c in data["contracts"] if c["horizon_minutes"] == 5]
    end = dataset.manifest.decision_end + timedelta(minutes=1)
    data["folds"].update(
        locked_oos_start=(
            end
            - (
                timedelta(minutes=locked_window_minutes)
                if locked_window_minutes is not None
                else timedelta(days=30)
            )
        ).isoformat(),
        locked_oos_end=end.isoformat(),
    )
    if fixture_minimum_rows is not None:
        data["folds"].update(
            minimum_train_rows=fixture_minimum_rows, minimum_eval_rows=fixture_minimum_rows
        )
    config = ExperimentConfig.model_validate(data)
    folds = FoldManifest(
        dataset_id=config.dataset_id,
        config_id=canonical_id(config),
        folds=plan_folds(dataset, config.folds),
    )
    baseline_root = tmp_path / "phase04"
    put(baseline_root / "config.json", config.model_dump(mode="json"))
    put(baseline_root / "fold-manifest.json", folds.model_dump(mode="json"))
    review = InputReview(
        dataset_id=config.dataset_id,
        config_id=canonical_id(config),
        contracts=config.contracts,
        counts=(),
        fold_support=(),
        review_delta="metadata-fixture",
    )
    frozen = FrozenReview(review_id=canonical_id(review), review=review, processing=())
    put(baseline_root / "frozen-review.json", frozen.model_dump(mode="json"))
    seal = LockedOosSeal(
        dataset_id=config.dataset_id,
        dataset_checksum=dataset.manifest.parquet_sha256,
        start=config.folds.locked_oos_start,
        end=config.folds.locked_oos_end,
        row_count=1,
        logical_sha256="a" * 64,
    )
    put(baseline_root / "oos-seal.json", seal.model_dump(mode="json"))
    put(
        baseline_root / "experiment-manifest.json",
        dict(
            status="PHASE04_ACCEPTANCE_PASS",
            experiment_id="fixture",
            dataset_id=config.dataset_id,
            parquet_sha256=dataset.manifest.parquet_sha256,
            lineage={"canonical_code": True, "revision": "fixture"},
        ),
    )
    references = [
        dict(
            unit=dict(task=c.task, role=c.role, horizon_minutes=5, contract_id=canonical_id(c)),
            baseline="LogisticRegression" if c.task == "direction" else "Ridge",
            status="REFERENCE_ONLY",
            evaluable_folds=len(folds.folds),
            median=0.5,
            dispersion=0.1,
            worst=0.6,
        )
        for c in config.contracts
    ]
    put(baseline_root / "metrics.json", {"references": references, "reports": []})
    put(baseline_root / "anomaly.json", [])
    publication(baseline_root)
    identity = json.loads((candidate_root / "identity.json").read_bytes())
    identity.update(
        dataset_id=config.dataset_id,
        parquet_sha256=dataset.manifest.parquet_sha256,
        baseline_manifest_sha256=file_digest(baseline_root / "experiment-manifest.json"),
        fold_manifest_sha256=file_digest(baseline_root / "fold-manifest.json"),
    )
    generation = sha256(_json_bytes(identity)).hexdigest()[:24]
    put(candidate_root / "identity.json", identity)
    put(candidate_root / "fold-manifest.json", folds.model_dump(mode="json"))
    put(candidate_root / "oos-seal.json", seal.model_dump(mode="json"))
    summary = json.loads((candidate_root / "summary.json").read_bytes())
    summary.update(dataset_id=config.dataset_id, generation_id=generation, status="COMPLETED")
    put(candidate_root / "summary.json", summary)
    bundle = candidate_root / "bundles/horizon-fixture"
    horizon = json.loads((bundle / "horizon.json").read_bytes())
    horizon.update(
        schema_version=1,
        dataset_id=config.dataset_id,
        parquet_sha256=dataset.manifest.parquet_sha256,
        fold_manifest_sha256=identity["fold_manifest_sha256"],
        status="PRODUCTION_CANDIDATE",
        fusion={
            r: dict(
                version="fixed_half_weights_v1",
                role=r,
                return_scale=0.01,
                risk_reference=0.01,
                risk_floor=1e-8,
                minimum_risk_multiplier=0.1,
                direction_weight=0.5,
                return_weight=0.5,
            )
            for r in ("PRIMARY", "FALLBACK")
        },
    )
    for c in config.contracts:
        folder = bundle / c.task / c.role
        selection_path = candidate_root / f"analysis/{c.task}-h5-{c.role}/selection.json"
        selection = json.loads(selection_path.read_bytes())
        calibration = dict(
            status="UNCALIBRATED",
            temperature=1.0,
            folds=[
                dict(fold_id=f.fold_id, status="CALIBRATION_WARMUP", prior_weight=0.0)
                for f in folds.folds
            ],
        )
        if c.task == "direction":
            selection["calibration"] = calibration
        native_metadata = (
            json.loads((native_root / c.task / c.role / "native.json").read_bytes())
            if native_root is not None
            else None
        )
        fit_request = dict(
            seed=42,
            family="lightgbm",
            contract_id=canonical_id(c),
            contract=c.model_dump(mode="json"),
            generation_id=generation,
            retain=True,
            params=native_metadata["params"]
            if native_metadata is not None
            else {"learning_rate": 0.1},
        )
        checkpoint = "fit-" + sha256(_json_bytes(fit_request)).hexdigest()
        selection["selected_evidence"] = {"fits": [{"checkpoint": checkpoint}]}
        put(selection_path, selection)
        put(candidate_root / f"checkpoints/{checkpoint}/request.json", fit_request)
        put(
            candidate_root / f"checkpoints/{checkpoint}/receipt.json",
            dict(
                status="PASS",
                request_id=checkpoint[4:],
                folds=[{"fold_id": f.fold_id} for f in folds.folds],
            ),
        )
        for f in folds.folds:
            put(candidate_root / f"checkpoints/{checkpoint}/{f.fold_id}/oof.parquet", {})
        task = json.loads((folder / "task.json").read_bytes())
        task.update(
            status="PRODUCTION_CANDIDATE",
            task=c.task,
            role=c.role,
            horizon_minutes=5,
            supported_conditions=["bounded_delay", "partial_core_window"],
        )
        if c.task == "direction":
            task["calibration"] = calibration
        put(folder / "task.json", task)
        (folder / "model.txt").write_bytes(b"opaque controlled native fixture\n")
        put(
            folder / "native.json",
            dict(
                family="lightgbm",
                contract=c.model_dump(mode="json"),
                model_file="model.txt",
                sha256=file_digest(folder / "model.txt"),
                best_iteration=1,
                params={"learning_rate": 0.1},
                seed=42,
                training_seconds=0.0,
                class_order=["down", "flat", "up"],
                library_version="fixture",
                processing="dense_native_nan_identity_v1",
            ),
        )
        if native_root is not None:
            for filename in ("model.txt", "native.json"):
                (folder / filename).write_bytes(
                    (native_root / c.task / c.role / filename).read_bytes()
                )
        horizon["tasks"][c.task][c.role]["checksums"] = {
            p.name: file_digest(p) for p in folder.iterdir()
        }
    if native_root is not None:
        for role in ("PRIMARY", "FALLBACK"):
            original = json.loads((native_root / "horizon.json").read_bytes())["anomaly"][role]
            target = bundle / horizon["anomaly"][role]["path"]
            target.write_bytes((native_root / original["path"]).read_bytes())
            horizon["anomaly"][role]["sha256"] = file_digest(target)
    put(bundle / "horizon.json", horizon)
    if native_root is not None:
        publication(bundle)
    publication(candidate_root, completed=True)
    roots = {}

    def ref(name, path, kind="fixture", schema=1):
        roots[name] = path
        return ArtifactRef(
            artifact_id=name, sha256=file_digest(path), kind=kind, schema_version=schema
        )

    dataset_ref = ref("dataset", dataset_root / "manifest.json", "dataset", 4)
    fold_ref = ref("fold", baseline_root / "fold-manifest.json")
    phase04 = ref("phase04", baseline_root / "experiment-manifest.json")
    phase05 = ref("phase05", candidate_root / "identity.json")
    bundle_ref = ref("bundle", bundle / "horizon.json")
    # Native Phase 5.5 publication schema, immutable content ID and actual Parquet footers.
    policy_root = tmp_path / "policy-stage"
    policy_root.mkdir()
    for name, kind in (
        ("policy_candidate_metrics.parquet", "candidates"),
        ("development_ledger.parquet", "ledger"),
        ("development_equity.parquet", "equity"),
        ("event_study_metrics.parquet", "events"),
    ):
        pq.write_table(pa.Table.from_pylist([], schema=schema_for(kind)), policy_root / name)
    put(policy_root / "accounting_reconciliation.json", {})
    (policy_root / "omissions.jsonl").write_bytes(b"")
    policy_config = SimulationConfig(horizon_minutes=5, universe=("BTCUSDT",))
    tasks, roles = ("direction", "forward_return", "realized_risk"), ("PRIMARY", "FALLBACK")

    def relative(t, r):
        return f"bundles/horizon-fixture/{t}/{r}"

    lineage = dict(
        dataset_id=config.dataset_id,
        dataset_sha256=dataset.manifest.parquet_sha256,
        fold_manifest_id=sha256(canonical(folds.model_dump(mode="json"))).hexdigest(),
        fold_manifest_sha256=fold_ref.sha256,
        bundle_id="horizon-fixture",
        bundle_sha256=bundle_ref.sha256,
        source_status="PASS",
        oos_status="SEALED/NOT_EVALUATED",
        schema_version=1,
        primary_bundle_ref=sha256(canonical([relative(t, "PRIMARY") for t in tasks])).hexdigest(),
        fallback_bundle_ref=sha256(canonical([relative(t, "FALLBACK") for t in tasks])).hexdigest(),
        processing_ref=sha256(
            canonical(
                [file_digest(bundle / t / r / "processing.json") for t in tasks for r in roles]
            )
        ).hexdigest(),
        calibration_ref=sha256(
            canonical(
                {
                    r: file_digest(
                        candidate_root / f"analysis/direction-h5-{r}/cross-calibrated-oof.parquet"
                    )
                    for r in roles
                }
            )
        ).hexdigest(),
        interface_ref=file_digest(bundle / "input-interface.json"),
    )
    policy = dict(
        schema_version=1,
        locked_oos_state="SEALED/NOT_EVALUATED",
        config=policy_config.model_dump(mode="json"),
        candidate_grid=list(policy_config.threshold_grid),
        aggregation=AGGREGATION,
        daily_allocation_version=DAILY_ALLOCATION,
        path_aggregation="worst_path_score_v1",
        drawdown_aggregation="worst_fold_path_v1",
        turnover_aggregation="sum_fold_path_v1",
        selected_policy={"threshold": 0.1},
        selection_reason="DETERMINISTIC_SUPPORTED_BEST",
        phase6_eligible=True,
        status="ELIGIBLE",
        eligibility_reasons=[],
        lineage={"code_revision": "fixture"},
        input_lineage=[lineage],
        folds=[
            {
                **DevelopmentFold(
                    fold_id=f.fold_id,
                    train_end=f.train_end,
                    validation_start=f.validation_start,
                    validation_end=f.validation_end,
                    sealed_start=seal.start,
                ).model_dump(mode="json"),
                "path_id": "natural",
            }
            for f in folds.folds
        ],
        weights={"BTCUSDT": 1.0},
        output_checksums={p.name: file_digest(p) for p in policy_root.iterdir()},
    )
    policy["content_id"] = sha256(canonical(policy)).hexdigest()
    put(policy_root / "strategy_policy_manifest.json", policy)
    publication(policy_root)
    target = tmp_path / policy["content_id"]
    policy_root.rename(target)
    policy_ref = ref("policy", target / "strategy_policy_manifest.json")
    # Explicit development-derived market bucket and full OOS period.
    bucket = dict(bucket_id="all", feature="f__vol_5m", lower=None, upper=None)
    boundary_path = tmp_path / "boundary.json"
    put(
        boundary_path,
        dict(
            dataset_sha256=dataset.manifest.parquet_sha256,
            development_start=START.isoformat(),
            development_end=(seal.start - timedelta(minutes=1)).isoformat(),
            buckets=[bucket],
        ),
    )
    boundary_ref = ref("boundary", boundary_path)
    slices = fixture_request().slices.model_dump(mode="json")
    slices.update(
        periods=[dict(period_id="oos", start=seal.start, end=seal.end)],
        market_buckets=[{**bucket, "boundary_source": boundary_ref}],
    )
    stress = fixture_request().stress.model_dump(mode="json")
    families = ("return", "volatility", "range", "liquidity", "flow")
    stress["family_raw_kinds"] = {family: ["candle"] for family in families}

    def scenario(name, kind, **changes):
        item = dict(
            scenario_id=name,
            kind=kind,
            families=[],
            raw_kinds=[],
            collateral_families=[],
            burst_minutes=None,
            cost_multiplier=None,
            delay_minutes=None,
            funding_mode=None,
            failure_code=None,
        )
        item.update(changes)
        return item

    scenarios = [
        scenario(k, k, families=["range"], raw_kinds=["candle"])
        for k in ("hide", "stale", "partial")
    ]
    scenarios += [
        scenario(f"burst-{n}", "burst", families=["range"], raw_kinds=["candle"], burst_minutes=n)
        for n in (1, 5, 10, 15, 60)
    ]
    for key, kind, values in (
        ("cost_multiplier", "cost", stress["cost_multipliers"]),
        ("delay_minutes", "delay", stress["delay_minutes"]),
        ("funding_mode", "funding", stress["funding_modes"]),
        ("failure_code", "failure", stress["failure_codes"]),
    ):
        scenarios += [scenario(f"{kind}-{v}", kind, **{key: v}) for v in values]
    raw_templates = [s for s in scenarios if s["families"]]
    scenarios = [s for s in scenarios if not s["families"]]
    for family in families:
        for template in raw_templates:
            scenarios.append(
                {
                    **template,
                    "scenario_id": f"{family}-{template['scenario_id']}",
                    "families": [family],
                    "collateral_families": [f for f in families if f != family],
                }
            )
    stress["scenarios"] = scenarios
    from predict_engine.features.contracts import FeatureSetConfig

    raw_start = seal.start - timedelta(minutes=61)
    payload_path = tmp_path / "batch.json"
    from predict_engine.data.contracts import MarketDataBatch

    batch = MarketDataBatch(
        input_source="archive_file",
        data_type="candle",
        instrument={"exchange": "binance", "market_type": "usd_m_perpetual", "symbol": "BTCUSDT"},
        records=(),
        coverage="complete",
        source_cutoff=seal.end,
    )
    put(payload_path, batch.model_dump(mode="json"))
    payload_ref = ref("batch", payload_path, "market-data-batch")
    raw_path = tmp_path / "raw.json"
    put(
        raw_path,
        dict(
            schema_version=1,
            snapshot_id="raw",
            dataset_id=config.dataset_id,
            dataset_sha256=dataset.manifest.parquet_sha256,
            feature_config=FeatureSetConfig().model_dump(mode="json"),
            feature_version="market_v1",
            lookback_minutes=61,
            start=raw_start.isoformat(),
            end=seal.end.isoformat(),
            batches=[
                dict(
                    artifact=payload_ref.model_dump(mode="json"),
                    instrument=dataset.manifest.instruments[0],
                    data_type="candle",
                    event_start=raw_start.isoformat(),
                    event_end=seal.end.isoformat(),
                    available_start=raw_start.isoformat(),
                    available_end=seal.end.isoformat(),
                    coverage="complete",
                )
            ],
        ),
    )
    raw_ref = ref("raw", raw_path)
    selections = []
    from predict_engine.experiments.baselines import BaselineConfig

    for c in config.contracts:
        selections.append(
            ComparatorSelection(
                horizon_minutes=5,
                task=c.task,
                role=c.role,
                config=BaselineConfig(
                    task=c.task,
                    name="LogisticRegression" if c.task == "direction" else "Ridge",
                    seed=config.seed,
                    minimum_train_rows=config.folds.minimum_train_rows,
                    minimum_eval_rows=config.folds.minimum_eval_rows,
                ),
                contract=ref(
                    f"contract-{c.task}-{c.role}", bundle / c.task / c.role / "contract.json"
                ),
                selection_ref=ref("metrics", baseline_root / "metrics.json"),
            )
        )
    request = fixture_request(
        dataset=dataset_ref,
        fold_manifest=fold_ref,
        phase04=phase04,
        phase05=phase05,
        policy_source=policy_ref,
        strategy_policies=(policy_ref,),
        candidate_bundles=(bundle_ref,),
        slices=SliceConfig.model_validate(slices),
        stress=StressConfig.model_validate(stress),
        raw_snapshot=raw_ref,
        comparator_selections=tuple(selections),
        enabled_comparators=("candidate", "baseline", "direction_only", "return_only"),
    )
    comparators = []
    for index, selection in enumerate(selections):
        binary = tmp_path / f"comparator-{index}.joblib"
        binary.write_bytes(b"opaque controlled fitted pipeline fixture\n")
        artifact = ref(f"comparator-{index}", binary, "baseline-pipeline")
        cutoff = seal.start - timedelta(minutes=6)
        processing = dict(
            schema_version=1,
            selection=selection.model_dump(mode="json"),
            artifact=artifact.model_dump(mode="json"),
            training_cutoff=cutoff.isoformat().replace("+00:00", "Z"),
            available_classes=["down", "flat", "up"] if selection.task == "direction" else [],
            dropped_columns=[],
            fit_population="purged_full_development",
            fitted=True,
        )
        path = tmp_path / f"comparator-{index}.json"
        put(path, processing)
        comparators.append(
            FrozenComparator(
                selection=selection,
                comparator_id=f"reference-{index}",
                artifact=artifact,
                processing=ref(f"processing-{index}", path),
                training_cutoff=cutoff,
                available_classes=tuple(processing["available_classes"]),
                dropped_columns=(),
            )
        )
    frozen_comparators = FrozenComparatorSet(
        comparators=tuple(comparators),
        enabled=request.enabled_comparators,
        deferred=request.deferred_comparators,
    )
    return SimpleNamespace(
        request=request,
        roots=roots,
        comparators=frozen_comparators,
        seal=baseline_root / "oos-seal.json",
        phase04=baseline_root,
        phase05=candidate_root,
        bundle=bundle,
        raw=raw_path,
        policy=target,
    )


@pytest.fixture
def eligible(tmp_path, monkeypatch):
    return make_eligible(tmp_path, monkeypatch)


def checked(case):
    result = preflight(
        case.request,
        case.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "SOURCES_READY", result.issues
    return checked_evaluation(result, case.request, case.roots)


def frozen(case):
    return freeze_manifest(checked(case), case.comparators)


def claim(manifest, registry):
    return unlock(
        manifest,
        registry,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )


def test_real_metadata_ready_freeze_and_exact_replay(eligible, tmp_path, monkeypatch):
    def forbidden(*a, **k):
        pytest.fail("preflight/freeze/replay attempted rows, native loading or fitting")

    monkeypatch.setattr("pyarrow.dataset.dataset", forbidden)
    monkeypatch.setattr("predict_engine.experiments.dataset.DevelopmentReader.scan", forbidden)
    monkeypatch.setattr("predict_engine.models.adapters.fit", forbidden)
    monkeypatch.setattr("predict_engine.models.adapters.load_native", forbidden)
    monkeypatch.setattr("predict_engine.models.adapters.predict", forbidden)
    monkeypatch.setattr("predict_engine.experiments.baselines.fit_predict_baseline", forbidden)
    before = eligible.seal.read_bytes()
    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    assert authorize_replay(manifest, registry) == receipt
    assert claim(manifest, registry) == receipt
    rehydrated = frozen(eligible)
    assert authorize_replay(rehydrated, registry) == receipt
    verify_receipt(manifest, receipt, registry)
    assert eligible.seal.read_bytes() == before
    assert len(list(registry.iterdir())) == 1
    assert "_provenance" not in manifest.model_dump(mode="json")


@pytest.mark.parametrize(
    "change",
    ["dirty", "environment", "raw", "stress", "classes", "policy", "candidate", "baseline"],
)
def test_independent_prerequisites_block_before_fit(eligible, change, monkeypatch):
    monkeypatch.setattr("pyarrow.dataset.dataset", lambda *a, **k: pytest.fail("scanner"))
    monkeypatch.setattr("predict_engine.models.adapters.fit", lambda *a, **k: pytest.fail("fit"))
    request, revision, env, clean = eligible.request, REVISION, ENV_SHA, True
    expected = {
        "dirty": "DIRTY_REVISION_NOT_CANONICAL",
        "environment": "ENVIRONMENT_CHECKSUM_MISMATCH",
        "raw": "RAW_STRESS_INPUT_UNAVAILABLE",
        "stress": "VALIDATION_GATE_CONFIG_INCOMPLETE",
        "classes": "MODEL_INPUT_CONTRACT_MISMATCH",
        "policy": "STRATEGY_POLICY_MISMATCH",
        "candidate": "BUNDLE_MANIFEST_MISMATCH",
        "baseline": "COMPARATOR_NOT_FROZEN",
    }[change]
    if change == "dirty":
        clean = False
    if change == "environment":
        env = "f" * 64
    if change == "raw":
        request = request.model_copy(update={"raw_snapshot": None})
    if change == "stress":
        request = request.model_copy(
            update={"stress": request.stress.model_copy(update={"scenarios": ()})}
        )
    if change == "classes":
        request = request.model_copy(
            update={
                "slices": request.slices.model_copy(
                    update={"mandatory_classes": (*request.slices.mandatory_classes, "missing")}
                )
            }
        )
    if change == "policy":
        request = request.model_copy(update={"strategy_policies": ()})
    if change == "candidate":
        request = request.model_copy(update={"candidate_bundles": ()})
    if change == "baseline":
        request = request.model_copy(update={"comparator_selections": ()})
    result = preflight(
        request,
        eligible.roots,
        current_revision=revision,
        environment_checksum=env,
        revision_clean=clean,
    )
    assert result.status == "BLOCKED"
    assert expected in {i.code for i in result.issues}
    assert result.checked is None


@pytest.mark.parametrize(
    "name",
    ["contract.json", "processing.json", "transform.json", "task.json", "native.json", "interface"],
)
def test_resealed_native_metadata_swaps_rejected(eligible, name):
    path = (
        eligible.bundle / "direction/PRIMARY" / name
        if name != "interface"
        else eligible.bundle / "input-interface.json"
    )
    value = json.loads(path.read_bytes())
    if name == "contract.json":
        value["role"] = "FALLBACK"
    elif name in ("processing.json", "transform.json"):
        value["input_order"] = ["f__foreign"]
    elif name == "task.json":
        value["calibration"]["temperature"] = 9
    elif name == "native.json":
        value["contract"]["task"] = "realized_risk"
    else:
        value["role_processing"] = "foreign"
    put(path, value)
    horizon = json.loads((eligible.bundle / "horizon.json").read_bytes())
    if name != "interface":
        horizon["tasks"]["direction"]["PRIMARY"]["checksums"][name] = file_digest(path)
    put(eligible.bundle / "horizon.json", horizon)
    publication(eligible.phase05, completed=True)
    request = eligible.request.model_copy(
        update={
            "candidate_bundles": (
                eligible.request.candidate_bundles[0].model_copy(
                    update={"sha256": file_digest(eligible.bundle / "horizon.json")}
                ),
            )
        }
    )
    result = preflight(
        request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"
    assert {i.code for i in result.issues} & {
        "BUNDLE_MANIFEST_MISMATCH",
        "MODEL_INPUT_CONTRACT_MISMATCH",
    }


@pytest.mark.parametrize("mutation", ["seed", "family", "params"])
def test_resealed_native_selected_fit_identity_substitution_rejected(eligible, mutation):
    directory = eligible.bundle / "direction/PRIMARY"
    path = directory / "native.json"
    native = json.loads(path.read_bytes())
    if mutation == "seed":
        native["seed"] = 999
    elif mutation == "family":
        native.update(family="xgboost", model_file="model.ubj")
        (directory / "model.txt").rename(directory / "model.ubj")
    else:
        native["params"] = {"learning_rate": 0.9}
    put(path, native)
    horizon_path = eligible.bundle / "horizon.json"
    horizon = json.loads(horizon_path.read_bytes())
    horizon["tasks"]["direction"]["PRIMARY"]["checksums"] = {
        p.name: file_digest(p) for p in directory.iterdir()
    }
    put(horizon_path, horizon)
    publication(eligible.phase05, completed=True)
    bundle_sha = file_digest(horizon_path)
    eligible.request = eligible.request.model_copy(
        update={
            "candidate_bundles": (
                eligible.request.candidate_bundles[0].model_copy(update={"sha256": bundle_sha}),
            )
        }
    )
    rewrite_policy(
        eligible, lambda value: value["input_lineage"][0].update(bundle_sha256=bundle_sha)
    )
    result = preflight(
        eligible.request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"
    assert "MODEL_INPUT_CONTRACT_MISMATCH" in {issue.code for issue in result.issues}
    assert result.checked is None
    assert result.locked_oos_state == "SEALED/NOT_EVALUATED"


def test_freeze_requires_complete_actual_comparator_refs(eligible):
    ready = checked(eligible)
    missing = eligible.comparators.model_copy(update={"comparators": ()})
    with pytest.raises(EvaluationError, match="COMPARATOR_NOT_FROZEN"):
        freeze_manifest(ready, missing)
    invalid = eligible.comparators.comparators[0].model_copy(
        update={"training_cutoff": ready.metadata["locked_oos"]["end"]}
    )
    with pytest.raises(EvaluationError, match="COMPARATOR_NOT_FROZEN"):
        freeze_manifest(
            ready,
            eligible.comparators.model_copy(
                update={"comparators": (invalid, *eligible.comparators.comparators[1:])}
            ),
        )


def test_duplicate_content_files_all_remain_bound_after_freeze(eligible, tmp_path):
    manifest = frozen(eligible)
    # Each role has the same controlled model bytes. A content-deduplicated resolver
    # must not accidentally forget the actual path the native loader will open.
    (eligible.bundle / "direction/PRIMARY/model.txt").write_bytes(b"changed model")
    with pytest.raises(EvaluationError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        claim(manifest, tmp_path / "registry")


@pytest.mark.parametrize("change", ["gate", "policy", "candidate", "dataset", "scope"])
def test_consumption_cannot_be_reused_by_new_generation(eligible, tmp_path, change):
    original = frozen(eligible)
    registry = tmp_path / "registry"
    claim(original, registry)
    request = eligible.request
    if change == "gate":
        request = request.model_copy(
            update={"gates": request.gates.model_copy(update={"min_net_delta": 0.25})}
        )
    if change == "policy":
        request = request.model_copy(update={"policy_experiment_count": 2})
    if change == "candidate":
        request = request.model_copy(update={"candidate_experiment_count": 2})
    if change == "dataset":
        changed_ref = request.dataset.model_copy(update={"artifact_id": "renamed-dataset"})
        eligible.roots["renamed-dataset"] = eligible.roots[request.dataset.artifact_id]
        request = request.model_copy(update={"dataset": changed_ref})
    if change == "scope":
        request = request.model_copy(update={"output_namespace": "changed-scope"})
    eligible.request = request
    changed = frozen(eligible)
    assert changed.evaluation_id != original.evaluation_id
    with pytest.raises(EvaluationError, match="LOCKED_OOS_ALREADY_CONSUMED"):
        claim(changed, registry)
    with pytest.raises(EvaluationError, match="LOCKED_OOS_ALREADY_CONSUMED"):
        authorize_replay(changed, registry)


def test_deserialized_and_copied_mutated_manifests_have_no_authority(eligible, tmp_path):
    manifest = frozen(eligible)
    parsed = EvaluationManifest.from_payload(manifest.model_dump(mode="json"))
    with pytest.raises(EvaluationError, match="EVALUATION_MANIFEST_INVALID"):
        claim(parsed, tmp_path / "registry")
    copy = manifest.model_copy(update={"universe": ("foreign",)})
    with pytest.raises(EvaluationError, match="EVALUATION_MANIFEST_INVALID"):
        claim(copy, tmp_path / "registry")
    payload = copy.model_dump(mode="json")
    copy = copy.model_copy(update={"evaluation_id": evaluation_id(payload)})
    with pytest.raises(EvaluationError, match="EVALUATION_MANIFEST_INVALID"):
        claim(copy, tmp_path / "registry")
    parsed._provenance = True
    with pytest.raises(EvaluationError, match="EVALUATION_MANIFEST_INVALID"):
        claim(parsed, tmp_path / "registry")


def test_global_owned_lock_and_concurrent_claim(eligible, tmp_path):
    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    registry.mkdir()
    lock = registry / ".registry.lock"
    lock.write_bytes(b"other-owner")
    with pytest.raises(EvaluationError, match="LOCKED_OOS_ALREADY_CONSUMED"):
        claim(manifest, registry)
    assert lock.read_bytes() == b"other-owner"
    lock.unlink()

    def attempt():
        try:
            return claim(manifest, registry).receipt_id
        except EvaluationError as exc:
            return exc.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        values = list(pool.map(lambda _: attempt(), range(2)))
    assert len(list(registry.glob("*.json"))) == 1
    assert any(len(v) == 64 for v in values)
    assert all(len(v) == 64 or v == "LOCKED_OOS_ALREADY_CONSUMED" for v in values)


def test_publication_interruption_stays_consumed(eligible, tmp_path, monkeypatch):
    import predict_engine.validation.lifecycle as lifecycle

    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    publish = lifecycle._publish

    def interrupted(path, payload):
        publish(path, payload)
        raise OSError("process failed after publication")

    monkeypatch.setattr(lifecycle, "_publish", interrupted)
    with pytest.raises(OSError):
        claim(manifest, registry)
    assert authorize_replay(manifest, registry).evaluation_id == manifest.evaluation_id
    eligible.request = eligible.request.model_copy(update={"candidate_experiment_count": 9})
    with pytest.raises(EvaluationError, match="LOCKED_OOS_ALREADY_CONSUMED"):
        claim(frozen(eligible), registry)


def test_staging_interruption_and_owner_uncertainty_fail_closed(eligible, tmp_path, monkeypatch):
    import predict_engine.validation.lifecycle as lifecycle

    manifest = frozen(eligible)
    registry = tmp_path / "registry"

    def broken_link(*a, **k):
        raise OSError("filesystem interrupted")

    monkeypatch.setattr(lifecycle.os, "link", broken_link)
    with pytest.raises(OSError):
        claim(manifest, registry)
    assert list(registry.glob(".claim-*"))
    with pytest.raises(EvaluationError, match="LOCKED_OOS_ALREADY_CONSUMED"):
        claim(manifest, registry)
    other = tmp_path / "other-registry"
    with pytest.raises(EvaluationError, match="LOCKED_OOS_ALREADY_CONSUMED"):
        with lifecycle._lock(other):
            (other / ".registry.lock").write_bytes(b"replacement-owner")
    assert (other / ".registry.lock").read_bytes() == b"replacement-owner"


def test_exfat_no_hardlink_fallback_is_no_overwrite(eligible, tmp_path, monkeypatch):
    import predict_engine.validation.lifecycle as lifecycle

    if lifecycle.os.name != "nt":
        pytest.skip("Windows-specific exFAT path")
    manifest = frozen(eligible)

    def no_link(*a, **k):
        error = OSError("hardlinks unsupported")
        error.winerror = 50
        raise error

    monkeypatch.setattr(lifecycle.os, "link", no_link)
    receipt = claim(manifest, tmp_path / "registry")
    assert authorize_replay(manifest, tmp_path / "registry") == receipt


def test_forged_receipt_and_malformed_scope_rejected(eligible, tmp_path):
    import predict_engine.validation.lifecycle as lifecycle

    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    path = registry / f"{manifest.evaluation_id}.json"
    value = receipt.model_dump(mode="json")
    value["consumed_scopes"][0]["end"] = value["consumed_scopes"][0]["start"]
    value["receipt_id"] = lifecycle._digest({k: v for k, v in value.items() if k != "receipt_id"})
    put(path, value)
    with pytest.raises(EvaluationError, match="EVALUATION_MANIFEST_INVALID"):
        authorize_replay(manifest, registry)
    value = receipt.model_dump(mode="json")
    value["manifest_sha256"] = "0" * 64
    value["receipt_id"] = lifecycle._digest({k: v for k, v in value.items() if k != "receipt_id"})
    put(path, value)
    with pytest.raises(EvaluationError):
        verify_receipt(manifest, receipt, registry)


def test_checksum_manifest_traversal_rejected(eligible, tmp_path):
    sums = json.loads((eligible.phase05 / "checksums.json").read_bytes())
    outside = tmp_path / "outside"
    outside.write_bytes(b"outside")
    sums["../outside"] = file_digest(outside)
    put(eligible.phase05 / "checksums.json", sums)
    put(
        eligible.phase05 / "completion.json",
        dict(state="COMPLETED", checksums_sha256=file_digest(eligible.phase05 / "checksums.json")),
    )
    result = preflight(
        eligible.request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"
    assert "ARTIFACT_CHECKSUM_MISMATCH" in {i.code for i in result.issues}


def rewrite_policy(case, mutate):
    path = case.policy / "strategy_policy_manifest.json"
    value = json.loads(path.read_bytes())
    mutate(value)
    value.pop("content_id")
    value["content_id"] = sha256(canonical(value)).hexdigest()
    put(path, value)
    publication(case.policy)
    destination = case.policy.parent / value["content_id"]
    assert destination.resolve().parent == case.policy.resolve().parent
    case.policy.rename(destination)
    case.policy = destination
    path = destination / path.name
    ref = case.request.policy_source.model_copy(update={"sha256": file_digest(path)})
    case.roots[ref.artifact_id] = path
    case.request = case.request.model_copy(
        update={"policy_source": ref, "strategy_policies": (ref,)}
    )


def test_policy_calibration_lineage_swap_rejected(eligible):
    rewrite_policy(eligible, lambda p: p["input_lineage"][0].update(calibration_ref="0" * 64))
    result = preflight(
        eligible.request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"
    assert "STRATEGY_POLICY_MISMATCH" in {i.code for i in result.issues}


def test_missing_contract_family_declarations_rejected(eligible):
    stress = eligible.request.stress
    stress = stress.model_copy(
        update={
            "family_raw_kinds": {"range": ["candle"]},
            "scenarios": tuple(
                s for s in stress.scenarios if not s.families or s.families == ("range",)
            ),
        }
    )
    eligible.request = eligible.request.model_copy(update={"stress": stress})
    result = preflight(
        eligible.request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"
    assert "VALIDATION_GATE_CONFIG_INCOMPLETE" in {i.code for i in result.issues}


def test_consumed_scope_guard_runs_before_comparator_fit(eligible, tmp_path):
    import predict_engine.validation.lifecycle as lifecycle

    assert hasattr(lifecycle, "check_unconsumed")
    ready = checked(eligible)
    registry = tmp_path / "registry"
    lifecycle.check_unconsumed(ready, registry)
    assert not list(registry.glob("*.json"))
    claim(freeze_manifest(ready, eligible.comparators), registry)
    with pytest.raises(EvaluationError, match="LOCKED_OOS_ALREADY_CONSUMED"):
        lifecycle.check_unconsumed(ready, registry)


@pytest.mark.parametrize(
    "mutation", ["diagnostic", "unselected", "processing", "interface", "accounting"]
)
def test_policy_publication_metadata_prerequisites(eligible, mutation):
    def mutate(value):
        if mutation == "diagnostic":
            value.update(status="DIAGNOSTIC_PARTIAL", phase6_eligible=False)
        elif mutation == "unselected":
            value["selected_policy"] = None
        elif mutation in ("processing", "interface"):
            value["input_lineage"][0][f"{mutation}_ref"] = "f" * 64
        else:
            value["config"]["execution_accounting_version"] = "foreign"

    rewrite_policy(eligible, mutate)
    result = preflight(
        eligible.request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"
    assert "STRATEGY_POLICY_MISMATCH" in {i.code for i in result.issues}


@pytest.mark.parametrize("change", ["coverage", "time", "kind", "lookback"])
def test_raw_metadata_coverage_is_required_without_rows(eligible, change, monkeypatch):
    value = json.loads(eligible.raw.read_bytes())
    if change == "coverage":
        value["batches"] = []
    if change == "time":
        value["start"] = value["end"]
    if change == "kind":
        value["batches"][0]["data_type"] = "invented"
    if change == "lookback":
        value["lookback_minutes"] = 1
    put(eligible.raw, value)
    ref = eligible.request.raw_snapshot.model_copy(update={"sha256": file_digest(eligible.raw)})
    eligible.request = eligible.request.model_copy(update={"raw_snapshot": ref})
    monkeypatch.setattr("pyarrow.dataset.dataset", lambda *a, **k: pytest.fail("scanner"))
    result = preflight(
        eligible.request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"


def test_dirty_unlock_and_environment_rejected_before_receipt(eligible, tmp_path):
    manifest = frozen(eligible)
    registry = tmp_path / "registry"
    with pytest.raises(EvaluationError, match="DIRTY_REVISION_NOT_CANONICAL"):
        unlock(
            manifest,
            registry,
            current_revision=REVISION,
            environment_checksum=ENV_SHA,
            revision_clean=False,
        )
    with pytest.raises(EvaluationError, match="ENVIRONMENT_CHECKSUM_MISMATCH"):
        unlock(
            manifest,
            registry,
            current_revision=REVISION,
            environment_checksum="0" * 64,
            revision_clean=True,
        )
    assert not registry.exists()


def test_registry_symlink_is_rejected(eligible, tmp_path):
    manifest = frozen(eligible)
    target = tmp_path / "target"
    target.mkdir()
    registry = tmp_path / "registry-link"
    try:
        registry.symlink_to(target, target_is_directory=True)
    except OSError:
        pytest.skip("Windows symlink privilege unavailable")
    with pytest.raises(EvaluationError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        claim(manifest, registry)
    assert not list(target.iterdir())


def test_artifact_schema_reference_cannot_be_swapped(eligible):
    request = eligible.request.model_copy(
        update={"dataset": eligible.request.dataset.model_copy(update={"schema_version": 99})}
    )
    result = preflight(
        request,
        eligible.roots,
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    assert result.status == "BLOCKED"


def test_raw_family_cannot_claim_unrelated_observation_kind(eligible):
    families = dict(eligible.request.stress.family_raw_kinds)
    families["funding"] = ["candle"]
    stress = eligible.request.stress.model_copy(update={"family_raw_kinds": families})
    request = eligible.request.model_copy(update={"stress": stress})
    from predict_engine.validation.preflight import _family_map

    with pytest.raises(EvaluationError, match="VALIDATION_GATE_CONFIG_INCOMPLETE"):
        _family_map(request)
