from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from predict_engine.datasets.artifacts import _json_bytes, _sha256
from predict_engine.experiments.contracts import ExperimentError


def write_json(path: Path, value: Any) -> None:
    data = _json_bytes(value.model_dump(mode="json") if hasattr(value, "model_dump") else value)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if path.read_bytes() != data:
            raise ExperimentError("ARTIFACT_ALREADY_EXISTS")
        return
    with path.open("xb") as stream:
        stream.write(data)


def artifact_checksums(root: Path) -> dict[str, str]:
    return {
        p.relative_to(root).as_posix(): _sha256(p)
        for p in sorted(root.rglob("*"))
        if p.is_file() and p.name != "checksums.json"
    }


def verify_publication(root: Path) -> None:
    import json

    expected = json.loads((root / "checksums.json").read_bytes())
    if expected != artifact_checksums(root):
        raise ExperimentError("EXPERIMENT_CHECKSUM_MISMATCH")


def publish_report(
    root: Path,
    manifest: dict[str, Any],
    support: list[dict[str, Any]],
    metrics: dict[str, Any],
    folds: tuple[Any, ...],
    coefficients: list[dict[str, Any]],
) -> None:
    refs = metrics["references"]
    lines = [
        "# Phase 4 baseline report",
        "",
        f"Experiment: `{manifest['experiment_id']}`",
        f"Code: `{manifest['lineage']['revision']}`; "
        f"canonical code: {manifest['lineage']['canonical_code']}",
        "OOS: **SEALED/NOT_EVALUATED**. No strategy PnL or production promotion.",
        f"Status: **{manifest['status']}**",
        "",
        "## Reference baselines",
        "",
        "| Task | Horizon | Role | Baseline | Folds | Status |",
        "|---|---:|---|---|---:|---|",
    ]
    for ref in refs:
        unit = ref["unit"]
        lines.append(
            f"| {unit['task']} | {unit['horizon_minutes']} | {unit['role']} | "
            f"{ref['baseline']} | {ref['evaluable_folds']} | {ref['status']} |"
        )
    lines += [
        "",
        "## Support and handoff",
        "",
        f"Recorded fold units: {len(support)}; "
        f"successful fits: {sum(u['status'] == 'PASS' for u in support)}.",
        "See support.json for every failed/deferred model and every mandatory class, "
        "separately counted.",
        "baseline-support.json aggregates evaluable folds for every required canonical baseline; "
        "a supported naive reference cannot hide an unsupported linear comparator.",
        "Corruption benchmark version corruption_v2 uses distinct mutations, valid coverage loss "
        "and actual affected-row denominators; unsupported injections are explicit.",
        "RiskPersistence deferred: no implemented unit-validated mapping. "
        "CORE21, augmentation and market regime buckets are disabled.",
        "References are comparisons, not champions. Paired support remains pending "
        "if either role or any mandatory operating class fails.",
        "Phase 5 consumes checksummed fold/contract/processing manifests, "
        "per-fold OOF and native pipelines; never the sealed OOS.",
        "Calibration tables are diagnostics only. "
        "Costs are research assumptions, not execution evidence.",
        "",
        f"Local MLflow parent: `{manifest['mlflow_parent_run_id']}`.",
    ]
    (root / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    fig, ax = plt.subplots(figsize=(9, 4))
    for i, fold in enumerate(folds):
        ax.plot([fold.train_start, fold.train_end], [i, i], color="steelblue")
        ax.plot([fold.validation_start, fold.validation_end], [i, i], color="darkorange")
    ax.set(title="Global train / validation timeline (sealed OOS excluded)", ylabel="Fold")
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(root / "timeline.png")
    plt.close(fig)
    reports = metrics["reports"]
    reliability = next(
        (
            [d for d in r["diagnostics"] if d["kind"] == "reliability" and d["slice"] == "combined"]
            for r in reports
            if r["unit"]["task"] == "direction"
        ),
        [],
    )
    fig, ax = plt.subplots()
    supported = [r for r in reliability if r["n"]]
    ax.plot([r["confidence"] for r in supported], [r["accuracy"] for r in supported], "o-")
    ax.plot([0, 1], [0, 1], "--")
    ax.set(
        title="First supported direction unit: reliability", xlabel="Confidence", ylabel="Accuracy"
    )
    fig.savefig(root / "reliability.png")
    plt.close(fig)
    confusion = next(
        (
            d["weighted"]
            for r in reports
            for d in r["diagnostics"]
            if d["kind"] == "confusion" and d["slice"] == "combined"
        ),
        [[0.0, 0.0, 0.0]] * 3,
    )
    fig, ax = plt.subplots()
    ax.imshow(confusion)
    ax.set(
        title="First supported direction unit: weighted confusion",
        xlabel="Prediction DOWN/FLAT/UP",
        ylabel="Target DOWN/FLAT/UP",
    )
    fig.savefig(root / "confusion.png")
    plt.close(fig)
    fig, ax = plt.subplots(figsize=(10, 5))
    if coefficients:
        first = coefficients[0]
        ax.barh(first["columns"], first["weights"])
    ax.set(title="First linear fit: scaled-input feature weights")
    fig.tight_layout()
    fig.savefig(root / "coefficients.png")
    plt.close(fig)
    fig, ax = plt.subplots(figsize=(10, 4))
    slices = next(
        (
            [
                r
                for r in report["records"]
                if r["metric"] in ("mae", "log_loss") and r["value"] is not None
            ]
            for report in reports
        ),
        [],
    )
    ax.barh([r["slice"] for r in slices], [r["value"] for r in slices])
    ax.set(title="First supported unit: primary metric by slice")
    fig.tight_layout()
    fig.savefig(root / "slices.png")
    plt.close(fig)
