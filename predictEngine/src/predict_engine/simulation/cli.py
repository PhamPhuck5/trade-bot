"""Checked development-only research simulation and deterministic publication replay."""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from predict_engine.simulation.artifacts import (
    canonical,
    digest,
    load_policy_artifact,
    validate_lineage,
)
from predict_engine.simulation.contracts import ReplayInputs, SimulationConfig, SimulationError
from predict_engine.simulation.handoff import ResearchHandoff, load_research_handoff
from predict_engine.simulation.replay_source import prepare_replay
from predict_engine.simulation.runner import run_simulation


def load_config(path: Path) -> SimulationConfig:
    try:
        return SimulationConfig.model_validate_json(path.read_bytes())
    except (OSError, ValueError) as error:
        raise SimulationError("POLICY_GATE_FAILED") from error


def publication_lineage(handoff: ResearchHandoff, revision: str) -> dict[str, Any]:
    value = {"code_revision": revision, "source_generation": handoff.generation_id}
    validate_lineage(value)
    return value


def replay_publication(
    artifact: Path,
    inputs: tuple[ReplayInputs, ...],
    config: SimulationConfig,
    *,
    source_lineage: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Reproduce packaged simulation outputs; this is not independent arithmetic verification."""
    manifest = load_policy_artifact(artifact)
    if source_lineage is not None and any(
        manifest["lineage"].get(key) != source_lineage.get(key)
        for key in ("source_generation", "fold_evidence", "source_status", "source_reason")
    ):
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    if manifest["config"] != config.model_dump(mode="json"):
        raise SimulationError("POLICY_GATE_FAILED")
    ordered = tuple(
        sorted(inputs, key=lambda i: (i.path_id, i.fold.validation_start, i.fold.fold_id))
    )
    if manifest["input_lineage"] != [i.lineage.model_dump(mode="json") for i in ordered]:
        raise SimulationError("DATASET_MANIFEST_MISMATCH")
    if manifest["folds"] != [
        {**i.fold.model_dump(mode="json"), "path_id": i.path_id} for i in ordered
    ]:
        raise SimulationError("FOLD_MANIFEST_MISMATCH")
    with tempfile.TemporaryDirectory(prefix="phase055-replay-") as temporary:
        reproduced = run_simulation(ordered, config, Path(temporary), manifest["lineage"])
        rebuilt = load_policy_artifact(reproduced)
        if (
            rebuilt["logical_output_sha256"] != manifest["logical_output_sha256"]
            or rebuilt["selected_policy"] != manifest["selected_policy"]
            or rebuilt["status"] != manifest["status"]
            or rebuilt["phase6_eligible"] != manifest["phase6_eligible"]
        ):
            raise SimulationError("ACCOUNTING_RECONCILIATION_FAILED")
    return manifest


def _receipt(root: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    return {
        "status": manifest["status"],
        "artifact_path": str(root),
        "content_id": manifest["content_id"],
        "phase6_eligible": manifest["phase6_eligible"],
        "selected_policy": manifest["selected_policy"],
        "locked_oos_state": manifest["locked_oos_state"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("dataset", "phase04", "phase05", "config", "output-root"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--stage", choices=("preflight", "run", "replay"), default="run")
    parser.add_argument("--artifact", type=Path)
    parser.add_argument("--funding-artifact", type=Path)
    parser.add_argument("--code-revision", default="UNSPECIFIED")
    args = parser.parse_args(argv)
    if args.stage == "replay" and args.artifact is None:
        parser.error("--stage replay requires --artifact")
    if args.stage != "replay" and args.artifact is not None:
        parser.error("--artifact requires --stage replay")
    if args.stage == "preflight" and args.funding_artifact is not None:
        parser.error("--funding-artifact requires run or replay")
    try:
        config = load_config(args.config)
        handoff = load_research_handoff(args.dataset, args.phase04, args.phase05)
        universe = tuple(
            v.rsplit(":", 1)[-1] for v in handoff.phase04.ref.manifest.target_instruments
        )
        if config.universe != universe:
            raise SimulationError("DATASET_MANIFEST_MISMATCH")
        lineage = publication_lineage(handoff, args.code_revision)
        outcome = handoff.outcome(config.horizon_minutes)
        if args.stage == "preflight":
            receipt = {
                "stage": "preflight",
                "status": "PREFLIGHT_PASS"
                if outcome["status"] == "PRODUCTION_CANDIDATE"
                else "DIAGNOSTIC_PARTIAL",
                "source_status": outcome["status"],
                "source_reason": outcome.get("reason"),
                "phase6_eligible": False,
                "locked_oos_state": "SEALED/NOT_EVALUATED",
                "config": config.model_dump(mode="json"),
                "lineage": lineage,
            }
            args.output_root.mkdir(parents=True, exist_ok=True)
            root = args.output_root / ("preflight-" + digest(canonical(receipt)) + ".json")
            with root.open("xb") as stream:
                stream.write(canonical(receipt))
            receipt["artifact_path"] = str(root)
        else:
            unavailable = outcome["status"] == "FUSION_UNAVAILABLE"
            inputs = (
                ()
                if unavailable
                else prepare_replay(handoff, config, funding_artifact=args.funding_artifact)
            )
            lineage["fold_evidence"] = handoff.evidence
            if unavailable:
                lineage.update(source_status="FUSION_UNAVAILABLE", source_reason=outcome["reason"])
            if args.stage == "replay":
                root = args.artifact
                manifest = replay_publication(root, inputs, config, source_lineage=lineage)
                receipt = {**_receipt(root, manifest), "replay_verified": True}
            else:
                root = run_simulation(inputs, config, args.output_root, lineage)
                manifest = load_policy_artifact(root)
                receipt = _receipt(root, manifest)
            receipt["source_status"] = outcome["status"]
    except SimulationError as error:
        print(json.dumps({"status": "FAILED", "reason": error.code}, sort_keys=True))
        return 1
    except FileExistsError:
        print(json.dumps({"status": "FAILED", "reason": "ARTIFACT_ALREADY_EXISTS"}))
        return 1
    except ValidationError:
        print(json.dumps({"status": "FAILED", "reason": "BUNDLE_MANIFEST_MISMATCH"}))
        return 1
    except OSError:
        print(json.dumps({"status": "FAILED", "reason": "ARTIFACT_CHECKSUM_MISMATCH"}))
        return 1
    print(json.dumps(receipt, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
