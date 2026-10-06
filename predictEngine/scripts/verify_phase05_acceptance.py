"""Independent read-only native development replay; OOS remains sealed."""

import argparse
import json
from collections import Counter
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import xgboost as xgb

from predict_engine.datasets.artifacts import _sha256
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.contracts import canonical_id
from predict_engine.experiments.dataset import verify_dataset
from predict_engine.experiments.folds import read_fold
from predict_engine.experiments.populations import contract_pairs, select_population
from predict_engine.experiments.reporting import write_json
from predict_engine.models.adapters import load_native
from predict_engine.models.artifacts import completed
from predict_engine.models.handoff import load_handoff


def loss(table, task, weights):
    if task == "direction":
        labels = np.asarray(
            [("down", "flat", "up").index(v) for v in table["target_direction"].to_pylist()]
        )
        p = np.column_stack([table[c].to_numpy() for c in ("prob_down", "prob_flat", "prob_up")])
        values = -np.log(np.clip(p[np.arange(len(labels)), labels], 1e-15, 1))
    else:
        values = np.abs(
            table["evaluated_prediction"].to_numpy() - table[f"target_{task}"].to_numpy()
        )
    return float(np.dot(values, weights) / weights.sum())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--generation", type=Path, required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--phase04", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args()
    handoff = load_handoff(args.dataset, args.phase04)
    seal_sha = _sha256(args.phase04 / "oos-seal.json")
    summary = completed(args.generation)
    assert summary is not None and summary["oos_state"] == "SEALED/NOT_EVALUATED"
    assert len(summary["units"]) == len(handoff.config.contracts)
    assert summary["dataset_id"] == handoff.ref.manifest.dataset_id
    identity = json.loads((args.generation / "identity.json").read_bytes())
    assert identity["fold_manifest_sha256"] == handoff.checksums["fold-manifest.json"]
    assert identity["parquet_sha256"] == handoff.ref.manifest.parquet_sha256
    support = json.loads(handoff.checked_path("support.json").read_bytes())
    cache, checks = {}, []
    for unit in summary["units"]:
        evidence = [f["evidence"] for f in unit["families"] if "evidence" in f]
        evidence += [{"fits": s["fits"]} for s in unit.get("seeds", [])]
        fits = {f["checkpoint"]: f for e in evidence for f in e["fits"] if f["status"] == "PASS"}
        primary, fallback = next(
            (p, f)
            for p, f in contract_pairs(handoff.config)
            if p.task == unit["task"] and p.horizon_minutes == unit["horizon_minutes"]
        )
        contract = primary if unit["role"] == "PRIMARY" else fallback
        reference = next(
            r for r in handoff.references if r["unit"]["contract_id"] == canonical_id(contract)
        )
        for checkpoint, fit in fits.items():
            base = args.generation / "checkpoints" / checkpoint
            request = json.loads((base / "request.json").read_bytes())
            records = fit["folds"]
            for record in (records[0], records[len(records) // 2], records[-1]):
                fold_id = record["fold_id"]
                if fold_id not in cache:
                    fold = next(f for f in handoff.folds.folds if f.fold_id == fold_id)
                    cache[fold_id] = read_fold(
                        handoff.reader, fold, handoff.ref.manifest.columns
                    ).validation
                raw = cache[fold_id]
                raw = raw.filter(pc.equal(raw["horizon_minutes"], contract.horizon_minutes))
                population = select_population(
                    raw, assess_inputs(raw, primary, fallback), contract.role
                )
                if "supported_set" in request:
                    population = population.filter(
                        pa.array(
                            [
                                set(c.split("+")).issubset(request["supported_set"])
                                for c in population["condition"].to_pylist()
                            ]
                        )
                    )
                    counts = Counter(population["base_example_id"].to_pylist())
                    population = population.set_column(
                        population.schema.get_field_index("sample_weight"),
                        "sample_weight",
                        pa.array(
                            [1.0 / counts[k] for k in population["base_example_id"].to_pylist()]
                        ),
                    )
                stored = pq.ParquetFile(base / fold_id / "oof.parquet").read(use_threads=False)
                for name in (
                    "base_example_id",
                    "feature_variant_id",
                    "sample_weight",
                    "label_end_time",
                    "target_direction",
                    "target_forward_return",
                    "target_realized_risk",
                ):
                    assert stored[name].equals(population[name]), (checkpoint, fold_id, name)
                model = load_native(base / fold_id)
                matrix = np.column_stack(
                    [
                        np.asarray(population[c].to_numpy(zero_copy_only=False), dtype=float)
                        for c in contract.predictor_columns
                    ]
                )
                if model.family == "lightgbm":
                    native = model.booster.predict(
                        matrix,
                        raw_score=contract.task == "direction",
                        num_iteration=model.best_iteration,
                    )
                else:
                    native = model.booster.predict(
                        xgb.DMatrix(matrix, feature_names=list(contract.predictor_columns)),
                        output_margin=contract.task == "direction",
                        iteration_range=(0, model.best_iteration),
                    )
                native = np.asarray(native, dtype=float)
                if contract.task == "direction":
                    shifted = native - np.max(native, axis=1, keepdims=True)
                    replay = np.exp(shifted) / np.exp(shifted).sum(axis=1, keepdims=True)
                    expected = np.column_stack(
                        [stored[c].to_numpy() for c in ("prob_down", "prob_flat", "prob_up")]
                    )
                else:
                    replay = (
                        np.maximum(0, np.expm1(native))
                        if contract.task == "realized_risk"
                        else native
                    )
                    expected = stored["evaluated_prediction"].to_numpy()
                np.testing.assert_allclose(replay, expected, atol=1e-10, rtol=1e-8)
                weights = stored["sample_weight"].to_numpy()
                independent = loss(stored, contract.task, weights)
                assert abs(independent - record["loss"]) <= 1e-10
                baseline_record = next(
                    r
                    for r in support
                    if r["contract_id"] == canonical_id(contract)
                    and r["fold_id"] == fold_id
                    and r["baseline"] == reference["baseline"]
                    and r["status"] == "PASS"
                )
                baseline = pq.ParquetFile(handoff.checked_path(baseline_record["oof_path"])).read(
                    use_threads=False
                )
                indices = {
                    (a, b): i
                    for i, (a, b) in enumerate(
                        zip(
                            baseline["base_example_id"].to_pylist(),
                            baseline["feature_variant_id"].to_pylist(),
                            strict=True,
                        )
                    )
                }
                aligned = baseline.take(
                    pa.array(
                        [
                            indices[(a, b)]
                            for a, b in zip(
                                stored["base_example_id"].to_pylist(),
                                stored["feature_variant_id"].to_pylist(),
                                strict=True,
                            )
                        ]
                    )
                )
                checks.append(
                    {
                        "task": contract.task,
                        "horizon_minutes": contract.horizon_minutes,
                        "role": contract.role,
                        "family": model.family,
                        "seed": model.seed,
                        "fold_id": fold_id,
                        "checkpoint": checkpoint,
                        "rows": stored.num_rows,
                        "candidate_loss": independent,
                        "reference_loss": loss(aligned, contract.task, weights),
                        "maximum_native_error": float(np.max(np.abs(replay - expected))),
                    }
                )
    assert verify_dataset(args.dataset).manifest == handoff.ref.manifest
    assert _sha256(args.phase04 / "oos-seal.json") == seal_sha
    receipt = {
        "status": "PASS",
        "generation_id": summary["generation_id"],
        "research_status": summary["status"],
        "dataset_sha256": handoff.ref.manifest.parquet_sha256,
        "fold_manifest_sha256": identity["fold_manifest_sha256"],
        "oos_seal_sha256": seal_sha,
        "oos_state": handoff.seal.state,
        "native_model_replays": len(checks),
        "families": sorted({c["family"] for c in checks}),
        "checks": checks,
        "eligible_bundles": summary["bundles"],
    }
    write_json(args.receipt, receipt)
    print(json.dumps({k: v for k, v in receipt.items() if k != "checks"}))


if __name__ == "__main__":
    main()
