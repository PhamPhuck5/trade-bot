from __future__ import annotations

import json
import platform
import shutil
import time
from hashlib import sha256
from pathlib import Path
from typing import Any

import joblib  # type: ignore[import-untyped]
import numpy as np
import psutil  # type: ignore[import-untyped]
import pyarrow as pa  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import _json_bytes, _sha256
from predict_engine.experiments.anomaly import score_anomaly
from predict_engine.experiments.contracts import ExperimentError, canonical_id
from predict_engine.experiments.reporting import artifact_checksums, write_json
from predict_engine.experiments.runner import tree_bytes
from predict_engine.models import adapters, anomaly, bundles
from predict_engine.models.artifacts import Checkpoints
from predict_engine.models.contracts import CandidateConfig
from predict_engine.models.handoff import Handoff
from predict_engine.models.resources import PeakMemory


def package_horizon(
    handoff: Handoff,
    horizon: int,
    units: list[dict[str, Any]],
    fusion: dict[str, Any],
    generation: Path,
    config: CandidateConfig,
    lineage: dict[str, Any],
    samples: dict[str, Any],
) -> str | None:
    if not lineage["canonical_code"]:
        return None
    required = {
        (task, role)
        for task in ("direction", "forward_return", "realized_risk")
        for role in ("PRIMARY", "FALLBACK")
    }
    selected = {
        (u["task"], u["role"]): u
        for u in units
        if u["horizon_minutes"] == horizon and u["status"] == "PASS"
    }
    if set(selected) != required or not all("final_checkpoint" in u for u in selected.values()):
        return None
    supported = bundles.common_conditions(list(selected.values()))
    if not supported:
        return None
    store = Checkpoints(generation / "bundles")
    bundle_key = (
        "horizon-"
        + sha256(
            _json_bytes(
                {
                    "horizon": horizon,
                    "units": logical_identity(units, horizon),
                    "dataset_id": handoff.ref.manifest.dataset_id,
                    "dataset_sha256": handoff.ref.manifest.parquet_sha256,
                    "fold_sha256": handoff.checksums["fold-manifest.json"],
                    "config_id": canonical_id(config),
                    "code_revision": lineage.get("revision"),
                    "lock_sha256": lineage.get("lock_sha256"),
                    "fusion": fusion,
                    "sources": bundle_sources(
                        handoff, horizon, list(selected.values()), generation
                    ),
                }
            )
        ).hexdigest()
    )
    existing = store.load(bundle_key)
    if existing is not None:
        return bundle_key if existing["status"] == "PRODUCTION_CANDIDATE" else None
    with store.stage(bundle_key) as root:
        tasks: dict[str, Any] = {}
        contracts = []
        for (task, role), unit in selected.items():
            final = generation / "checkpoints" / unit["final_checkpoint"] / "development-final"
            destination = root / task / role
            destination.mkdir(parents=True)
            for name in ("native.json", "model.txt", "model.ubj"):
                if (final / name).exists():
                    shutil.copyfile(final / name, destination / name)
            model = adapters.load_native(destination)
            contracts.append(model.contract)
            processing = bundles.processing_manifest(model.contract)
            write_json(destination / "processing.json", processing)
            write_json(destination / "transform.json", bundles.identity_transform(model.contract))
            write_json(destination / "contract.json", model.contract)
            write_json(
                destination / "task.json",
                {
                    "schema_version": 1,
                    "status": "PRODUCTION_CANDIDATE",
                    "task": task,
                    "horizon_minutes": horizon,
                    "role": role,
                    "model_family": model.family,
                    "contract_id": canonical_id(model.contract),
                    "processing_id": processing["processing_id"],
                    "processing": {
                        "path": "processing.json",
                        "sha256": _sha256(destination / "processing.json"),
                    },
                    "transform": {
                        "path": "transform.json",
                        "sha256": _sha256(destination / "transform.json"),
                    },
                    "calibration": unit.get(
                        "calibration", {"status": "NOT_APPLICABLE", "temperature": 1.0}
                    ),
                    "uncertainty": unit.get("uncertainty"),
                    "supported_conditions": unit["capabilities"]["supported"],
                    "target_transform": "log1p_expm1_nonnegative_v1"
                    if task == "realized_risk"
                    else "identity_v1",
                    "previous_bundle": None,
                    "selection": unit["gate"],
                    "seeds": unit["seeds"],
                },
            )
            tasks.setdefault(task, {})[role] = {
                "path": f"{task}/{role}",
                "checksums": artifact_checksums(destination),
            }
        anomaly_records = json.loads(handoff.checked_path("anomaly.json").read_bytes())
        fold_order = {f.fold_id: i for i, f in enumerate(handoff.folds.folds)}
        references = {}
        for role in ("PRIMARY", "FALLBACK"):
            record = max(
                (r for r in anomaly_records if r["role"] == role and r["status"] == "PASS"),
                key=lambda r: fold_order[r["fold_id"]],
            )
            original = joblib.load(handoff.checked_path(record["artifact_path"]))
            contracts.append(original.contract)
            exported = anomaly.export(original)
            expected = score_anomaly(original, samples[role])
            actual = anomaly.score_export(exported, samples[role])
            np.testing.assert_allclose(
                actual["anomaly_score"],
                expected["anomaly_score"].to_numpy(),
                atol=config.native_atol,
                rtol=config.native_rtol,
            )
            if actual["anomaly_state"] != expected["anomaly_state"].to_pylist():
                raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
            name = f"anomaly-{role}.json"
            write_json(root / name, exported)
            references[role] = {
                "path": name,
                "sha256": _sha256(root / name),
                "phase04_path": record["artifact_path"],
                "phase04_sha256": handoff.checksums[record["artifact_path"]],
                "fold_id": record["fold_id"],
                "retrained": False,
                "replay_rows": samples[role].num_rows,
            }
        interface = bundles.input_interface(tuple(contracts))
        write_json(root / "input-interface.json", interface)
        (root / "input-interface.md").write_text(
            "# Required model inputs\n\n"
            + "\n".join(
                f"- `{name}`: {item['dtype']}; {item['time_semantics']}; "
                f"nullable={item['nullable']}"
                for name, item in interface["requirements"].items()
            )
            + "\n",
            encoding="utf-8",
        )
        manifest = {
            "schema_version": 1,
            "bundle_id": bundle_key,
            "status": "PRODUCTION_CANDIDATE",
            "horizon_minutes": horizon,
            "tasks": tasks,
            "anomaly": references,
            "fusion": fusion,
            "supported_conditions": supported,
            "dataset_id": handoff.ref.manifest.dataset_id,
            "parquet_sha256": handoff.ref.manifest.parquet_sha256,
            "fold_manifest_sha256": handoff.checksums["fold-manifest.json"],
            "baseline_experiment_id": handoff.manifest["experiment_id"],
            "costs": handoff.config.costs.model_dump(mode="json"),
            "feature_version": handoff.ref.manifest.feature_set_version,
            "label_version": handoff.ref.manifest.label_set_version,
            "scenario_version": handoff.ref.manifest.missingness_scenario_set_version,
            "input_review_id": handoff.review.review_id,
            "lineage": lineage,
            "oos_state": handoff.seal.state,
            "previous_bundle": None,
            "config_id": canonical_id(config),
        }
        write_json(root / "horizon.json", manifest)
        write_json(root / "checksums.json", artifact_checksums(root))
        memory = PeakMemory()
        loaded = bundles.load_horizon(root)
        (root / "checksums.json").unlink()
        latency = {}
        for role, table in samples.items():
            for size in (1, config.resources.batch_size):
                sample = table.take(pa.array(np.arange(size) % table.num_rows))
                for _ in range(20):
                    loaded.predict(sample, role)
                durations = []
                for _ in range(100):
                    start = time.perf_counter()
                    loaded.predict(sample, role)
                    durations.append((time.perf_counter() - start) * 1000)
                latency[f"{role}-{size}"] = {
                    "p50_ms": float(np.quantile(durations, 0.5)),
                    "p95_ms": float(np.quantile(durations, 0.95)),
                }
        peak = memory.stop()
        size = tree_bytes(root)
        pass_latency = all(
            value["p95_ms"]
            <= (
                config.resources.single_latency_p95_ms
                if name.endswith("-1")
                else config.resources.batch_latency_p95_ms
            )
            for name, value in latency.items()
        )
        if (
            not pass_latency
            or size > config.resources.max_horizon_bundle_bytes
            or peak > config.resources.max_process_bytes
        ):
            # Failed package is durable evidence but never an eligible loadable bundle.
            (root / "horizon.json").write_bytes(
                _json_bytes({**manifest, "status": "RESOURCE_BUDGET_EXCEEDED"})
            )
            store.publish(
                bundle_key,
                root,
                {
                    "status": "RESOURCE_BUDGET_EXCEEDED",
                    "latency": latency,
                    "bytes": size,
                    "peak_rss_bytes": peak,
                },
            )
            return None
        write_json(
            root / "benchmarks.json",
            {
                "latency": latency,
                "bytes": size,
                "threads": 1,
                "peak_rss_bytes": peak,
                "memory_observation": "coordinator_rss_20ms_including_native_load_and_inference",
                "hardware": {
                    "platform": platform.platform(),
                    "processor": platform.processor(),
                    "logical_cpus": psutil.cpu_count(),
                    "physical_cpus": psutil.cpu_count(logical=False),
                    "total_ram_bytes": psutil.virtual_memory().total,
                },
                "libraries": lineage.get("dependencies", {}),
            },
        )
        store.publish(
            bundle_key, root, {"status": "PRODUCTION_CANDIDATE", "latency": latency, "bytes": size}
        )
    return bundle_key


def selected_values(units: list[dict[str, Any]], horizon: int) -> list[dict[str, Any]]:
    return [u for u in units if u["horizon_minutes"] == horizon]


def logical_identity(units: list[dict[str, Any]], horizon: int) -> list[dict[str, Any]]:
    return sorted(
        [
            {
                "task": u["task"],
                "role": u["role"],
                "horizon_minutes": horizon,
                "contract_id": u.get("contract_id"),
                "family": u.get("family"),
                "params": u.get("params"),
                "seeds": [s["seed"] if isinstance(s, dict) else s for s in u.get("seeds", [])],
                "calibration": {
                    name: u.get("calibration", {}).get(name)
                    for name in ("method", "status", "temperature")
                },
                "supported_conditions": u.get("capabilities", {}).get("supported", []),
                "uncertainty": u.get("uncertainty"),
            }
            for u in units
            if u["horizon_minutes"] == horizon
        ],
        key=lambda u: (u["task"], u["role"]),
    )


def bundle_sources(
    handoff: Handoff, horizon: int, units: list[dict[str, Any]], generation: Path
) -> dict[str, Any]:
    records = json.loads(handoff.checked_path("anomaly.json").read_bytes())
    order = {f.fold_id: i for i, f in enumerate(handoff.folds.folds)}
    anomaly_sources = {}
    for role in ("PRIMARY", "FALLBACK"):
        selected = max(
            (r for r in records if r["role"] == role and r["status"] == "PASS"),
            key=lambda r: order[r["fold_id"]],
        )
        anomaly_sources[role] = handoff.checksums[selected["artifact_path"]]
    native_sources = {}
    store = Checkpoints(generation / "checkpoints")
    for unit in units:
        if unit["horizon_minutes"] != horizon:
            continue
        if store.load(unit["final_checkpoint"]) is None:
            raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        final = store.path(unit["final_checkpoint"]) / "development-final"
        metadata = json.loads((final / "native.json").read_bytes())
        native_sources[f"{unit['task']}/{unit['role']}"] = {
            "sha256": _sha256(final / metadata["model_file"]),
            "best_iteration": metadata["best_iteration"],
        }
    return {
        "baseline_manifest_sha256": handoff.checksums["experiment-manifest.json"],
        "anomaly": anomaly_sources,
        "native": native_sources,
    }
