from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import matplotlib
import numpy as np
from scipy.stats import rankdata  # type: ignore[import-untyped]

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def report(root: Path, summary: dict[str, Any]) -> None:
    lines = [
        "# Phase 5 candidate research",
        "",
        f"Generation: `{summary['generation_id']}`",
        f"Status: **{summary['status']}**",
        "OOS: **SEALED/NOT_EVALUATED**.",
        "",
        f"History begins {summary['decision_start']}; "
        f"reused {summary['fold_count']} accepted Phase-4 folds.",
        "LightGBM/XGBoost, CPU sequential; native missing values. "
        "Costs remain research assumptions.",
        "",
        "| Task | Horizon | Role | Selected family | Gate | Seeds | Calibration |",
        "|---|---:|---|---|---|---|---|",
    ]
    for unit in summary["units"]:
        lines.append(
            f"| {unit['task']} | {unit['horizon_minutes']} | {unit['role']} | "
            f"{unit.get('family')} | {unit['status']} | {unit.get('seed_status')} | "
            f"{unit.get('calibration', {}).get('status', 'N/A')} |"
        )
    lines += [
        "",
        f"Completed units: {summary['completed_units']}; "
        f"family evaluations: {summary['family_evaluations']}.",
        f"Eligible horizon bundles: {len(summary['bundles'])}.",
        "Rejected/insufficient/resource outcomes remain evidence, "
        "never forced candidate promotion.",
        "No locked metrics, strategy PnL, position sizing, live runtime or source reacquisition.",
        "See unit checkpoints for OOF, nested best iterations, raw/calibrated metrics, "
        "condition support,",
        "three-seed comparison, native replay, importance/contribution and resource observations.",
    ]
    (root / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    fig, ax = plt.subplots(figsize=(10, 4))
    for unit in summary["units"]:
        if unit.get("selected_losses"):
            ax.plot(
                unit["selected_losses"],
                marker=".",
                label=f"{unit['task']}/{unit['horizon_minutes']}/{unit['role']}",
            )
    ax.set(
        title="Selected-family development fold loss",
        xlabel="Imported fold order",
        ylabel="Primary loss",
    )
    if ax.lines:
        ax.legend(fontsize=6)
    fig.tight_layout()
    fig.savefig(root / "fold-comparison.png")
    plt.close(fig)


def diagnostics(root: Path, oof: Any, metrics: Any, task: str) -> None:
    if task == "direction":
        reliable = [
            r
            for r in metrics.diagnostics
            if r["kind"] == "reliability" and r["slice"] == "combined" and r["n"]
        ]
        fig, ax = plt.subplots()
        ax.plot([r["confidence"] for r in reliable], [r["accuracy"] for r in reliable], "o-")
        ax.plot([0, 1], [0, 1], "--")
        ax.set(title="Development direction reliability", xlabel="Confidence", ylabel="Accuracy")
        fig.savefig(root / "reliability.png")
        plt.close(fig)
        confusion = next(
            r["weighted"]
            for r in metrics.diagnostics
            if r["kind"] == "confusion" and r["slice"] == "combined"
        )
        fig, ax = plt.subplots()
        ax.imshow(confusion)
        ax.set(title="Weighted DOWN/FLAT/UP confusion", xlabel="Predicted", ylabel="Observed")
        fig.savefig(root / "confusion.png")
        plt.close(fig)
    else:
        error = oof["evaluated_prediction"].to_numpy() - oof[f"target_{task}"].to_numpy()
        fig, ax = plt.subplots()
        ax.hist(error, bins=30, weights=oof["sample_weight"].to_numpy())
        ax.set(title="Weighted development OOF residuals", xlabel="Prediction - target")
        fig.savefig(root / "residuals.png")
        plt.close(fig)
    selected = [
        r for r in metrics.records if r["metric"] in ("log_loss", "mae") and r["value"] is not None
    ]
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.barh([r["slice"] for r in selected], [r["value"] for r in selected])
    ax.set(title="Development primary loss by condition and diagnostic slice")
    fig.tight_layout()
    fig.savefig(root / "conditions.png")
    plt.close(fig)


def explanations(root: Path, seeds: list[dict[str, Any]], checkpoints: Path) -> None:
    records, ranks, gains = [], [], []
    columns: list[str] = []
    for seed in seeds:
        for fit in seed["fits"]:
            if fit["status"] != "PASS":
                continue
            for fold in fit["folds"]:
                path = checkpoints / fit["checkpoint"] / fold["fold_id"] / "explanations.json"
                item = json.loads(path.read_bytes())
                if columns and item["ordered_columns"] != columns:
                    raise ValueError("FEATURE_SCHEMA_MISMATCH")
                columns = item["ordered_columns"]
                gain = np.asarray(item["importance"]["gain"], dtype=float)
                gains.append(gain / max(float(gain.sum()), 1e-12))
                ranks.append(rankdata(-gain))
                records.append({"seed": seed["seed"], "fold_id": fold["fold_id"], **item})
    if not ranks:
        return
    matrix = np.asarray(ranks)
    summary = {
        "ordered_columns": columns,
        "fold_seed_records": records,
        "feature_rank_mean": matrix.mean(0).tolist(),
        "feature_rank_std": matrix.std(0).tolist(),
        "interpretation": (
            "Development diagnostics; correlated features and group-major masks can split gain."
        ),
    }
    (root / "explainability.json").write_text(json.dumps(summary, sort_keys=True), encoding="utf-8")
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.barh(columns, np.mean(gains, axis=0))
    ax.set(title="Mean normalized native gain across folds and seeds")
    fig.tight_layout()
    fig.savefig(root / "feature-importance.png")
    plt.close(fig)
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.barh(columns, matrix.std(0))
    ax.set(title="Feature rank dispersion across development folds and seeds")
    fig.tight_layout()
    fig.savefig(root / "rank-stability.png")
    plt.close(fig)
