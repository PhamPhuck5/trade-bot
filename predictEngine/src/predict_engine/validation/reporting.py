from __future__ import annotations

import html
import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.validation.contracts import EvaluationManifest

ASSUMPTIONS = (
    "Constant notional; fixed universe weights; research_cost_v1; no leverage or compounding; "
    "live fill/slippage evidence unavailable."
)


def _table(rows: list[dict[str, Any]], identity: str) -> str:
    if not rows:
        return f"<p data-evaluation-id='{identity}'>No supported rows. OOS_INCONCLUSIVE.</p>"
    columns = sorted({k for row in rows for k in row})
    header = "".join(f"<th>{html.escape(k)}</th>" for k in columns)
    body = "".join(
        "<tr>"
        + "".join(
            f"<td>{html.escape(json.dumps(row.get(k), default=str, ensure_ascii=False))}</td>"
            for k in columns
        )
        + "</tr>"
        for row in rows
    )
    return (
        f"<div class='scroll'><table data-evaluation-id='{identity}'><caption>{identity} — "
        f"{html.escape(ASSUMPTIONS)}</caption><thead><tr>{header}</tr></thead>"
        f"<tbody>{body}</tbody></table></div>"
    )


def _plot(values: list[float | None], label: str, identity: str) -> str:
    points = [(i, v) for i, v in enumerate(values) if v is not None]
    if not points:
        return f"<p>{html.escape(label)}: unavailable (insufficient evidence).</p>"
    low = min(0.0, min(v for _, v in points))
    high = max(0.0, max(v for _, v in points))
    span = high - low or 1.0
    # Missing observations split the series; they cannot be plotted as zeros.
    segments = []
    current: list[str] = []
    for i, value in enumerate(values):
        if value is None:
            if current:
                segments.append(current)
            current = []
        else:
            current.append(
                f"{30 + 620 * i / max(1, len(values) - 1):.2f},"
                f"{180 - 140 * (value - low) / span:.2f}"
            )
    if current:
        segments.append(current)
    polylines = "".join(
        f"<polyline fill='none' stroke='#2563eb' stroke-width='2' points='{' '.join(s)}'/>"
        for s in segments
    )
    return (
        f"<figure data-evaluation-id='{identity}'>"
        f"<figcaption>{html.escape(label)} — {identity}</figcaption>"
        f"<svg viewBox='0 0 700 220' role='img' aria-label='{html.escape(label)}'>"
        f"<title>{html.escape(label)} | {identity} | {html.escape(ASSUMPTIONS)}</title>"
        f"<path d='M30 30V180H660' fill='none' stroke='#64748b'/>{polylines}"
        f"<text x='30' y='205'>{low:.6g} … {high:.6g}; observed points {len(points)}</text>"
        f"</svg><small>{html.escape(ASSUMPTIONS)}</small></figure>"
    )


def render_reports(root: Path, manifest: EvaluationManifest) -> dict[str, str]:
    from predict_engine.validation.artifacts import TABLE_NAMES

    identity = manifest.evaluation_id
    tables = {
        n: pq.ParquetFile(root / f"{n}.parquet").read(use_threads=False).to_pylist()
        for n in TABLE_NAMES
    }
    payload = json.loads((root / "gate_decisions.json").read_bytes())
    decisions = payload["decisions"]
    provenance = payload["provenance"]
    title = f"Phase 6 — {identity}"
    body = [
        f"<h1>{title}</h1><p>{html.escape(ASSUMPTIONS)}</p><p>Evidence: {provenance}. "
        f"Original receipt: {payload['original_receipt_id']}</p>",
        "<h2>Gate summary</h2>",
        _table(decisions.get("horizons", []), identity),
    ]
    economics = decisions.get("economic", [])
    body += ["<h2>Economic paths and daily uncertainty</h2>", _table(economics, identity)]
    daily = tables["equity_daily"]
    paths = sorted(
        {(r.get("horizon_minutes"), r.get("path_id"), r.get("comparator_id")) for r in daily},
        key=str,
    )
    for horizon, path, comparator in paths:
        selected = [
            r
            for r in daily
            if (r.get("horizon_minutes"), r.get("path_id"), r.get("comparator_id"))
            == (horizon, path, comparator)
        ]
        selected.sort(key=lambda r: str(r.get("date", "")))
        for column, label in (
            ("equity", "Daily equity"),
            ("drawdown", "Daily drawdown"),
            ("turnover", "Daily turnover"),
            ("exposure_seconds", "Daily exposure"),
            ("cost", "Execution cost decomposition"),
            ("funding_pnl", "Funding decomposition"),
        ):
            body.append(
                _plot(
                    [r.get(column) for r in selected],
                    f"{label} | h{horizon} {path} {comparator}",
                    identity,
                )
            )
    for row in tables["predictive_metrics"]:
        if row.get("slice_id") != "combined":
            continue
        suffix = (
            f"h{row.get('horizon_minutes')} {row.get('comparator_id')} "
            f"{row.get('role')} {row.get('path_id')}"
        )
        if row.get("reliability"):
            body.append(
                _plot(
                    [b.get("accuracy") for b in row["reliability"]],
                    f"Reliability observed accuracy | {suffix}",
                    identity,
                )
            )
            body.append(
                _plot(
                    [b.get("confidence") for b in row["reliability"]],
                    f"Calibration confidence | {suffix}",
                    identity,
                )
            )
        if row.get("prediction_buckets"):
            body.append(
                _plot(
                    [b.get("observed_mean") for b in row["prediction_buckets"]],
                    f"Prediction/return buckets | {suffix}",
                    identity,
                )
            )
    for name in TABLE_NAMES:
        body += [f"<h2>{html.escape(name.replace('_', ' '))}</h2>", _table(tables[name], identity)]
    cv = (
        f"# CV and reproducibility — {identity}\n\nCurrent evidence: {provenance}. "
        f"Original immutable receipt: {payload['original_receipt_id']}.\n\n"
        "Development walk-forward evidence belongs to the referenced Phase 4/5/5.5 artifacts. "
        "First locked OOS consumes its period once. Exact replay links that receipt and is not "
        "new independent evidence. Post-selection historical analysis cannot inherit canonical "
        "locked validation. Full-development retraining creates a new deployment candidate.\n\n"
        f"{ASSUMPTIONS}\n\nStatuses and failed/inconclusive reasons are retained; success is at "
        "most OOS_VALIDATED_CANDIDATE, never production promotion.\n"
    )
    md = (
        f"# {title}\n\n{ASSUMPTIONS}\n\nEvidence: {provenance}\n\n```json\n"
        f"{json.dumps(decisions, indent=2, ensure_ascii=False)}\n```\n"
    )
    return {
        "model_card.md": md
        + "\nFrozen native/calibrator/fusion/contracts and comparator refs are in "
        "evaluation_manifest.json. No OOS tuning/refitting occurred.\n",
        "data_card.md": (
            f"# Data card — {identity}\n\nUniverse: {', '.join(manifest.universe)}\n\n"
            f"Window: [{manifest.locked_oos.start.isoformat()}, "
            f"{manifest.locked_oos.end.isoformat()})\n\nOpaque checked snapshots and SHA256 are "
            "recorded in the manifest. Unsupported pairs and outcomes remain explicit.\n\n"
            f"{ASSUMPTIONS}\n"
        ),
        "backtest_report.md": md,
        "cv_reproducibility_note.md": cv,
        "report.html": "<!doctype html><html lang='en'><meta charset='utf-8'><title>"
        + title
        + "</title><style>body{font:14px system-ui;margin:30px;color:#0f172a}"
        ".scroll{overflow:auto;max-height:600px}table{border-collapse:collapse}"
        "td,th{border:1px solid #cbd5e1;padding:6px;max-width:340px;overflow-wrap:anywhere}"
        "caption,small{color:#475569}figure{max-width:900px}svg{width:100%}</style><body>"
        + "".join(body)
        + "</body></html>",
    }
