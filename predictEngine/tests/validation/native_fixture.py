"""Tiny real six-model package; construction fits only controlled development rows."""

import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import joblib
import pyarrow as pa

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.anomaly import fit_anomaly
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.contracts import ExperimentConfig, FoldSpec, canonical_id
from predict_engine.experiments.dataset import DevelopmentReader, verify_dataset
from predict_engine.experiments.folds import FoldManifest
from predict_engine.experiments.oos import LockedOosSeal
from predict_engine.experiments.populations import (
    FrozenReview,
    InputReview,
    contract_pairs,
    select_population,
)
from predict_engine.models import adapters, bundles, fusion
from predict_engine.models.artifacts import Checkpoints
from predict_engine.models.contracts import CandidateConfig
from predict_engine.models.handoff import Handoff
from predict_engine.models.packaging import package_horizon
from predict_engine.simulation.artifacts import file_digest
from predict_engine.validation.contracts import ArtifactRef, HorizonEvidence
from tests.experiments.support import START, row_at, write_dataset
from tests.validation.support import fixture_manifest, fixture_request


def tiny_native_package(tmp_path):
    data = json.loads(Path("config/phase04_2026_short_history_v1.json").read_bytes())
    data["dataset_id"] = "test-dataset"
    data["contracts"] = [c for c in data["contracts"] if c["horizon_minutes"] == 5]
    data["folds"].update(
        locked_oos_start=(START + timedelta(days=2)).isoformat(),
        locked_oos_end=(START + timedelta(days=3)).isoformat(),
        minimum_train_rows=3,
        minimum_eval_rows=3,
    )
    config = ExperimentConfig.model_validate(data)
    values = []
    for i in range(30):
        time = START + timedelta(minutes=i)
        for role in ("PRIMARY", "FALLBACK"):
            row = row_at(
                time,
                feature_variant_id=f"v-{i}-{role}",
                target_direction=("down", "flat", "up")[i % 3],
                target_forward_return=(i % 3 - 1) * 0.002,
                target_realized_risk=(i % 3 + 1) * 0.001,
            )
            for name in row:
                if name.startswith("f__"):
                    row[name] = 0.01 + (i % 3) * 0.02 + (i // 3) * 0.001
            if role == "FALLBACK":
                row.update(c__range_1m=0.8, anchor_time=time - timedelta(seconds=180))
            values.append(row)
    dataset = write_dataset(tmp_path / "tiny-dataset", values)
    ref = verify_dataset(dataset)
    fold = FoldSpec(
        fold_id="fixture-fold",
        train_start=START - timedelta(days=1),
        train_end=START - timedelta(hours=1),
        validation_start=START,
        validation_end=START + timedelta(hours=1),
        effective_lookahead_minutes=6,
        embargo_end=START + timedelta(hours=2),
    )
    folds = FoldManifest(
        dataset_id=config.dataset_id, config_id=canonical_id(config), folds=(fold,)
    )
    package = tmp_path / "tiny-phase04"
    package.mkdir()
    checksums = {}
    table = pa.Table.from_pylist(values)
    primary, fallback = contract_pairs(config)[0]
    samples = {}
    policies = {}
    records = []
    for role, c in (("PRIMARY", primary), ("FALLBACK", fallback)):
        selected = select_population(table, assess_inputs(table, primary, fallback), role)
        samples[role] = selected
        policies[role] = fusion.fit_policy(selected, role)
        artifact = fit_anomaly(selected, c, config.anomaly)
        path = package / f"anomaly-{role}.joblib"
        joblib.dump(artifact, path)
        checksums[path.name] = file_digest(path)
        records.append(
            dict(role=role, status="PASS", fold_id=fold.fold_id, artifact_path=path.name)
        )
    for name, payload in (
        ("anomaly.json", records),
        ("experiment-manifest.json", dict(experiment_id="tiny-fixture")),
        ("fold-manifest.json", folds.model_dump(mode="json")),
    ):
        path = package / name
        path.write_bytes(_json_bytes(payload))
        checksums[name] = file_digest(path)
    review = InputReview(
        dataset_id=config.dataset_id,
        config_id=canonical_id(config),
        contracts=config.contracts,
        counts=(),
        fold_support=(),
        review_delta="controlled",
    )
    seal = LockedOosSeal(
        dataset_id=config.dataset_id,
        dataset_checksum=ref.manifest.parquet_sha256,
        start=config.folds.locked_oos_start,
        end=config.folds.locked_oos_end,
        row_count=0,
        logical_sha256="a" * 64,
    )
    handoff = Handoff(
        root=package,
        ref=ref,
        config=config,
        folds=folds,
        review=FrozenReview(review_id=canonical_id(review), review=review, processing=()),
        seal=seal,
        manifest=dict(experiment_id="tiny-fixture"),
        references=(),
        checksums=checksums,
        reader=DevelopmentReader(ref, seal.start),
    )
    generation = tmp_path / "tiny-generation"
    store = Checkpoints(generation / "checkpoints")
    units = []
    for c in config.contracts:
        key = f"tiny-final-{c.task}-{c.role}"
        with store.stage(key) as staged:
            model = adapters.fit(
                samples[c.role],
                c,
                "lightgbm",
                dict(min_data_in_leaf=2, max_depth=2),
                rounds=3,
                seed=42,
            )
            adapters.save_native(model, staged / "development-final")
            store.publish(key, staged, dict(status="PASS"))
        units.append(
            dict(
                task=c.task,
                horizon_minutes=5,
                role=c.role,
                status="PASS",
                final_checkpoint=key,
                gate=dict(status="PASS"),
                seeds=[42],
                capabilities=dict(supported=list(c.supported_conditions)),
                calibration=dict(status="CALIBRATED", temperature=2.0),
            )
        )
    candidate_config = CandidateConfig(
        resources=dict(single_latency_p95_ms=5000, batch_latency_p95_ms=5000, batch_size=2)
    )
    key = package_horizon(
        handoff,
        5,
        units,
        policies,
        generation,
        candidate_config,
        dict(canonical_code=True),
        samples,
    )
    assert key is not None
    root = generation / "bundles" / key
    loaded = bundles.load_horizon(root)

    def artifact(name, path, kind):
        return ArtifactRef(artifact_id=name, sha256=file_digest(path), kind=kind, schema_version=1)

    refs = {}
    for task in ("direction", "forward_return", "realized_risk"):
        for role in ("PRIMARY", "FALLBACK"):
            refs[task, role] = {
                kind: artifact(f"{task}-{role}-{kind}", root / task / role / filename, kind)
                for kind, filename in (
                    ("contract", "contract.json"),
                    ("processing", "processing.json"),
                    ("transform", "transform.json"),
                    ("calibration", "task.json"),
                )
            }
    evidence = HorizonEvidence(
        horizon_minutes=5,
        candidate=artifact("tiny-candidate", root / "horizon.json", "candidate"),
        policy=artifact("tiny-policy", root / "horizon.json", "fixture"),
        contracts=tuple(
            refs[t, r]["contract"]
            for t in ("direction", "forward_return", "realized_risk")
            for r in ("PRIMARY", "FALLBACK")
        ),
        processing=tuple(
            refs[t, r]["processing"]
            for t in ("direction", "forward_return", "realized_risk")
            for r in ("PRIMARY", "FALLBACK")
        ),
        transforms=tuple(
            refs[t, r]["transform"]
            for t in ("direction", "forward_return", "realized_risk")
            for r in ("PRIMARY", "FALLBACK")
        ),
        calibrations=tuple(refs["direction", r]["calibration"] for r in ("PRIMARY", "FALLBACK")),
        generated_interface=artifact("tiny-interface", root / "input-interface.json", "interface"),
        anomaly=artifact("tiny-anomaly-lineage", root / "horizon.json", "anomaly-lineage"),
        fusion=(artifact("tiny-fusion", root / "horizon.json", "fusion"),),
        supported_conditions=tuple(loaded.manifest["supported_conditions"]),
        mandatory_classes=("bounded_delay", "partial_core_window"),
    )
    request = fixture_request(horizons=(5,), universe=("BTCUSDT",))
    manifest = fixture_manifest(
        horizon_evidence=[evidence.model_dump(mode="json")],
        request=request.model_dump(mode="json"),
        horizons=[5],
        universe=["BTCUSDT"],
        stress_burst_minutes=list(request.stress.burst_grid((5,))),
        locked_oos=dict(
            period_id="tiny-window",
            start=START.isoformat().replace("+00:00", "Z"),
            end=(START + timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
        ),
    )
    return SimpleNamespace(
        loaded=loaded, rows=table, samples=samples, manifest=manifest, root=root, handoff=handoff
    )
