"""Checked research-only Phase 5 publication. Never loads a native/final model."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from typing import Any

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.contracts import ExperimentError, ModelInputContract, canonical_id
from predict_engine.models.bundles import identity_transform, input_interface, processing_manifest
from predict_engine.models.contracts import CandidateConfig
from predict_engine.models.handoff import Handoff, load_handoff
from predict_engine.simulation.artifacts import file_digest
from predict_engine.simulation.contracts import SimulationError

TASKS = ("direction", "forward_return", "realized_risk")
ROLES = ("PRIMARY", "FALLBACK")


def checked_file(root: Path, checksums: dict[str, str], relative: str) -> Path:
    path = root / relative
    try:
        valid = (
            relative in checksums
            and path.resolve().is_relative_to(root.resolve())
            and path.is_file()
            and not any(p.is_symlink() for p in (path, *path.parents))
            and file_digest(path) == checksums[relative]
        )
    except OSError:
        valid = False
    if not valid:
        raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
    return path


def selected_checkpoint(selection: dict[str, Any]) -> str:
    fits = selection.get("selected_evidence", {}).get("fits", [])
    if len(fits) != 1 or not str(fits[0].get("checkpoint", "")).startswith("fit-"):
        # Selected evidence is canonical seed only, never a final checkpoint or seed ensemble.
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
    return str(fits[0]["checkpoint"])


@dataclass(frozen=True)
class ResearchUnit:
    contract: ModelInputContract
    selection: dict[str, Any]
    checkpoint: str
    oof: dict[str, str]
    cross_oof: str | None
    bundle_relative: str


@dataclass(frozen=True)
class ResearchHandoff:
    phase04: Handoff
    root: Path
    checksums: dict[str, str]
    config: CandidateConfig
    generation_id: str
    units: dict[tuple[int, str, str], ResearchUnit]
    horizons: dict[int, dict[str, Any]]
    anomaly: tuple[dict[str, Any], ...]
    evidence: list[dict[str, Any]] = field(default_factory=list)

    def checked_path(self, relative: str) -> Path:
        return checked_file(self.root, self.checksums, relative)

    def outcome(self, horizon: int) -> dict[str, Any]:
        return self.horizons.get(
            horizon, {"status": "FUSION_UNAVAILABLE", "reason": "TASK_PAIR_GATE_NOT_PASSED"}
        )


def load_research_handoff(
    dataset_root: Path, phase04_root: Path, phase05_root: Path
) -> ResearchHandoff:
    """Validate publication/paired identities; preserve rejected source status for diagnostics."""
    try:
        source = load_handoff(dataset_root, phase04_root)
        checksums = json.loads((phase05_root / "checksums.json").read_bytes())
        marker = json.loads((phase05_root / "completion.json").read_bytes())
        if marker.get("state") != "COMPLETED" or marker.get("checksums_sha256") != file_digest(
            phase05_root / "checksums.json"
        ):
            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
        # Stream hashes, including checkpoint-local checksum manifests; no data row read here.
        for relative in checksums:
            checked_file(phase05_root, checksums, relative)

        def read(relative: str) -> Any:
            return json.loads(checked_file(phase05_root, checksums, relative).read_bytes())

        config = CandidateConfig.model_validate(read("config.json"))
        identity, summary = read("identity.json"), read("summary.json")
        generation_id = sha256(_json_bytes(identity)).hexdigest()[:24]
        if (
            identity["dataset_id"] != source.ref.manifest.dataset_id
            or identity["parquet_sha256"] != source.ref.manifest.parquet_sha256
            or identity["config_id"] != canonical_id(config)
            or identity["baseline_manifest_sha256"] != source.checksums["experiment-manifest.json"]
            or identity["fold_manifest_sha256"] != source.checksums["fold-manifest.json"]
            or summary["generation_id"] != generation_id
            or summary["dataset_id"] != identity["dataset_id"]
            or not summary["lineage"]["canonical_code"]
            or read("fold-manifest.json") != source.folds.model_dump(mode="json")
        ):
            raise SimulationError("FOLD_MANIFEST_MISMATCH")
        if summary["oos_state"] != "SEALED/NOT_EVALUATED" or read(
            "oos-seal.json"
        ) != source.seal.model_dump(mode="json"):
            raise SimulationError("LOCKED_OOS_ACCESS_DENIED")
        horizons = {
            int(item["horizon_minutes"]): dict(item) for item in summary["horizon_outcomes"]
        }
        units: dict[tuple[int, str, str], ResearchUnit] = {}
        for relative in sorted(checksums):
            if not relative.startswith("bundles/") or not relative.endswith("/horizon.json"):
                continue
            bundle_dir = relative.rsplit("/", 1)[0]
            manifest = read(relative)
            h = int(manifest["horizon_minutes"])
            if (
                manifest["dataset_id"] != identity["dataset_id"]
                or manifest["parquet_sha256"] != identity["parquet_sha256"]
                or manifest["fold_manifest_sha256"] != identity["fold_manifest_sha256"]
                or manifest["config_id"] != identity["config_id"]
                or manifest["oos_state"] != "SEALED/NOT_EVALUATED"
            ):
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            horizons[h] = {
                "status": manifest["status"],
                "bundle_id": manifest["bundle_id"],
                "bundle_ref": relative,
                "supported_conditions": manifest["supported_conditions"],
            }
            contracts = []
            for task in TASKS:
                for role in ROLES:
                    ref = manifest["tasks"][task][role]
                    unit_dir = f"{bundle_dir}/{ref['path']}"
                    for name, digest in ref["checksums"].items():
                        if checksums.get(f"{unit_dir}/{name}") != digest:
                            raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
                    contract = ModelInputContract.model_validate(read(f"{unit_dir}/contract.json"))
                    if contract not in source.config.contracts or (
                        contract.task,
                        contract.role,
                        contract.horizon_minutes,
                    ) != (task, role, h):
                        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                    contracts.append(contract)
                    metadata = read(f"{unit_dir}/task.json")
                    if metadata["contract_id"] != canonical_id(contract):
                        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                    for kind, expected in (
                        ("processing", processing_manifest(contract)),
                        ("transform", identity_transform(contract)),
                    ):
                        nested = metadata[kind]
                        nested_path = f"{unit_dir}/{nested['path']}"
                        if (
                            checksums.get(nested_path) != nested["sha256"]
                            or read(nested_path) != expected
                        ):
                            raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                    if metadata["processing_id"] != processing_manifest(contract)["processing_id"]:
                        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                    selection_path = f"analysis/{task}-h{h}-{role}/selection.json"
                    selection = read(selection_path)
                    if (
                        selection["contract_id"] != canonical_id(contract)
                        or selection["status"] != "PASS"
                        or (selection["task"], selection["role"], selection["horizon_minutes"])
                        != (task, role, h)
                        or metadata.get("calibration")
                        != (
                            selection.get("calibration")
                            if task == "direction"
                            else {"status": "NOT_APPLICABLE", "temperature": 1.0}
                        )
                    ):
                        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                    checkpoint = selected_checkpoint(selection)
                    request = read(f"checkpoints/{checkpoint}/request.json")
                    receipt = read(f"checkpoints/{checkpoint}/receipt.json")
                    if (
                        request["seed"] != config.seeds[0]
                        or request["family"] != selection["family"]
                        or request["contract_id"] != canonical_id(contract)
                        or request["contract"] != contract.model_dump(mode="json")
                        or request["generation_id"] != generation_id
                        or not request["retain"]
                        or receipt["status"] != "PASS"
                        or receipt["request_id"] != checkpoint.removeprefix("fit-")
                        or sha256(_json_bytes(request)).hexdigest() != receipt["request_id"]
                    ):
                        raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                    expected_folds = {f.fold_id for f in source.folds.folds}
                    if {f["fold_id"] for f in receipt["folds"]} != expected_folds:
                        raise SimulationError("FOLD_MANIFEST_MISMATCH")
                    oof = {f: f"checkpoints/{checkpoint}/{f}/oof.parquet" for f in expected_folds}
                    for path in oof.values():
                        checked_file(phase05_root, checksums, path)
                    cross = (
                        f"analysis/{task}-h{h}-{role}/cross-calibrated-oof.parquet"
                        if task == "direction"
                        else None
                    )
                    if cross is not None:
                        checked_file(phase05_root, checksums, cross)
                        folds = selection["calibration"]["folds"]
                        if (
                            len(folds) != len(expected_folds)
                            or {f["fold_id"] for f in folds} != expected_folds
                        ):
                            raise SimulationError("FOLD_MANIFEST_MISMATCH")
                    # Keep only necessary checked metadata; release large family reports.
                    compact = {
                        k: selection[k]
                        for k in ("status", "family", "capabilities", "calibration")
                        if k in selection
                    }
                    compact["selection_ref"] = selection_path
                    units[h, task, role] = ResearchUnit(
                        contract, compact, checkpoint, oof, cross, unit_dir
                    )
            interface = read(f"{bundle_dir}/input-interface.json")
            # The accepted interface also declares role-owned anomaly contracts.
            for role in ROLES:
                ref = manifest["anomaly"][role]
                anomaly_path = f"{bundle_dir}/{ref['path']}"
                if checksums.get(anomaly_path) != ref["sha256"]:
                    raise SimulationError("ARTIFACT_CHECKSUM_MISMATCH")
                gate = read(anomaly_path)
                contract = ModelInputContract.model_validate(gate["contract"])
                if contract != units[h, "direction", role].contract:
                    raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
                contracts.append(contract)
            if interface != input_interface(tuple(contracts)):
                raise SimulationError("BUNDLE_MANIFEST_MISMATCH")
            checked_file(phase05_root, checksums, f"{bundle_dir}/input-interface.md")
        anomaly = json.loads(source.checked_path("anomaly.json").read_bytes())
        return ResearchHandoff(
            source, phase05_root, checksums, config, generation_id, units, horizons, tuple(anomaly)
        )
    except ExperimentError as error:
        raise SimulationError(error.code) from error
    except (KeyError, TypeError, ValueError, OSError) as error:
        if isinstance(error, SimulationError):
            raise
        raise SimulationError("BUNDLE_MANIFEST_MISMATCH") from error
