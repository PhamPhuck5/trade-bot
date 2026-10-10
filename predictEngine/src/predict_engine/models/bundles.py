from __future__ import annotations

import json
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from predict_engine.runtime.loading import LocalHorizonBundle

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.contracts import ExperimentError, ModelInputContract, canonical_id
from predict_engine.experiments.reporting import verify_publication
from predict_engine.models import adapters, anomaly, calibration, fusion
from predict_engine.models.artifacts import resolve_file


def input_interface(contracts: tuple[ModelInputContract, ...]) -> dict[str, Any]:
    requirements: dict[str, dict[str, Any]] = {}
    ordered = []
    for contract in contracts:
        for name in contract.predictor_columns:
            if name not in ordered:
                ordered.append(name)
        for name in contract.predictor_columns:
            if name.startswith("fc__"):
                requirements[name] = {
                    "dtype": "float64",
                    "shape": "scalar",
                    "nullable": False,
                    "time_semantics": "family_coverage_as_of_decision",
                    "meaning": "family_coverage",
                }
        for name in contract.assessor_columns:
            prefix = name.split("__", 1)[0]
            rule = next(r for r in contract.rules if r.name == name.split("__", 1)[1])
            item = {
                "dtype": "bool" if prefix == "m" else "float64",
                "shape": "scalar",
                "nullable": prefix in ("f", "a") and rule.allow_missing,
                "time_semantics": "age_seconds_at_decision"
                if prefix == "a"
                else "feature_as_of_decision",
                "meaning": {
                    "f": "feature_value",
                    "m": "missing_mask",
                    "a": "feature_age",
                    "c": "coverage",
                }[prefix],
            }
            if name in requirements and requirements[name]["dtype"] != item["dtype"]:
                raise ExperimentError("FEATURE_SCHEMA_MISMATCH")
            if name in requirements:
                item["nullable"] = item["nullable"] and requirements[name]["nullable"]
            requirements[name] = item
    for name in ("base_example_id", "feature_variant_id", "variant_kind"):
        requirements[name] = {
            "dtype": "string",
            "shape": "scalar",
            "nullable": False,
            "time_semantics": "observation_identity_at_decision",
            "predictor": False,
        }
    for name in ("decision_time", "anchor_time"):
        requirements[name] = {
            "dtype": "timestamp[us,UTC]",
            "shape": "scalar",
            "nullable": False,
            "time_semantics": name,
        }
    return {
        "schema_version": 1,
        "ordered_predictors": ordered,
        "requirements": requirements,
        "contracts": [c.model_dump(mode="json") for c in contracts],
        "contract_ids": [canonical_id(c) for c in contracts],
        "role_processing": "dense_native_nan_identity_v1",
        "health_policy": "role_owned_contract_coverage_masks_age_anchor_v1",
    }


def resolve_reference(root: Path, relative: str, checksum: str) -> Path:
    return resolve_file(root, relative, checksum)


def validate_horizon(manifest: dict[str, Any]) -> None:
    if set(manifest.get("tasks", {})) != {"direction", "forward_return", "realized_risk"}:
        raise ExperimentError("FUSION_UNAVAILABLE")
    for task in manifest["tasks"].values():
        if set(task) != {"PRIMARY", "FALLBACK"}:
            raise ExperimentError("FUSION_UNAVAILABLE")
    if set(manifest.get("anomaly", {})) != {"PRIMARY", "FALLBACK"}:
        raise ExperimentError("FUSION_UNAVAILABLE")


@dataclass(frozen=True)
class LoadedHorizon:
    manifest: dict[str, Any]
    models: dict[str, dict[str, adapters.NativeModel]]
    metadata: dict[str, dict[str, Any]]
    gates: dict[str, dict[str, Any]]

    def predict(self, rows: Any, role: str) -> dict[str, Any]:
        if role not in ("PRIMARY", "FALLBACK"):
            raise ExperimentError("MODEL_INPUT_CONTRACT_MISMATCH")
        outputs = {}
        for task, models in self.models.items():
            assessment = assess_inputs(
                rows, models["PRIMARY"].contract, models["FALLBACK"].contract
            )
            if set(assessment["role"].to_pylist()) != {role}:
                raise ExperimentError("MODEL_INPUT_CONTRACT_MISMATCH")
            if role == "FALLBACK":
                allowed = set(self.metadata[task][role]["supported_conditions"]) & set(
                    self.manifest["supported_conditions"]
                )
                if any(
                    not set(c.split("+")).issubset(allowed)
                    for c in assessment["condition"].to_pylist()
                ):
                    raise ExperimentError("MODEL_INPUT_CONTRACT_MISMATCH")
            prediction = adapters.predict(models[role], rows)
            if task == "direction":
                prediction = calibration.apply(prediction, self.metadata[task][role]["calibration"])
            outputs[task] = prediction
        gate = anomaly.score_export(self.gates[role], rows)
        policies = self.manifest["fusion"][role]
        direction = outputs["direction"]
        scores = [
            fusion.fuse(
                tuple(direction[c][i].as_py() for c in ("prob_down", "prob_flat", "prob_up")),
                outputs["forward_return"]["evaluated_prediction"][i].as_py(),
                outputs["realized_risk"]["evaluated_prediction"][i].as_py(),
                state,
                policies,
            )
            for i, state in enumerate(gate["anomaly_state"])
        ]
        return {"tasks": outputs, "anomaly": gate, "fusion": scores, "role": role}


def load_horizon(root: Path) -> LoadedHorizon:
    verify_publication(root)
    manifest = json.loads((root / "horizon.json").read_bytes())
    validate_horizon(manifest)
    if manifest["status"] != "PRODUCTION_CANDIDATE":
        raise ExperimentError("FUSION_UNAVAILABLE")
    models: dict[str, dict[str, adapters.NativeModel]] = {}
    metadata: dict[str, dict[str, Any]] = {}
    for task, roles in manifest["tasks"].items():
        models[task], metadata[task] = {}, {}
        for role, reference in roles.items():
            model_dir = root / reference["path"]
            for relative, checksum in reference["checksums"].items():
                resolve_file(root, f"{reference['path']}/{relative}", checksum)
            model = adapters.load_native(model_dir)
            item = json.loads((model_dir / "task.json").read_bytes())
            if (
                model.contract.task != task
                or model.contract.role != role
                or model.contract.horizon_minutes != manifest["horizon_minutes"]
                or item["contract_id"] != canonical_id(model.contract)
            ):
                raise ExperimentError("MODEL_INPUT_CONTRACT_MISMATCH")
            expected_processing = processing_manifest(model.contract)
            for kind, expected in (
                ("processing", expected_processing),
                ("transform", identity_transform(model.contract)),
            ):
                ref = item[kind]
                checked = resolve_file(root, f"{reference['path']}/{ref['path']}", ref["sha256"])
                if json.loads(checked.read_bytes()) != expected:
                    raise ExperimentError("MODEL_INPUT_CONTRACT_MISMATCH")
            if item["processing_id"] != expected_processing["processing_id"]:
                raise ExperimentError("MODEL_INPUT_CONTRACT_MISMATCH")
            models[task][role], metadata[task][role] = model, item
    gates = {
        role: json.loads(resolve_reference(root, ref["path"], ref["sha256"]).read_bytes())
        for role, ref in manifest["anomaly"].items()
    }
    if any(gates[role]["contract"]["role"] != role for role in gates):
        raise ExperimentError("MODEL_INPUT_CONTRACT_MISMATCH")
    return LoadedHorizon(manifest, models, metadata, gates)


def load_horizon_bundle(
    activation_path: Path, *, allow_primary_only_diagnostics: bool = False
) -> LocalHorizonBundle:
    """Phase-7 boundary: admit Phase-6 evidence before loading any selected estimator."""
    from predict_engine.runtime.loading import load_runtime_bundle

    return load_runtime_bundle(
        activation_path, allow_primary_only_diagnostics=allow_primary_only_diagnostics
    )


def common_conditions(units: list[dict[str, Any]]) -> list[str]:
    sets = [set(u["capabilities"]["supported"]) for u in units if u["role"] == "FALLBACK"]
    return sorted(set.intersection(*sets)) if len(sets) == 3 else []


def processing_manifest(contract: ModelInputContract) -> dict[str, Any]:
    payload = {
        "schema_version": 1,
        "task": contract.task,
        "horizon_minutes": contract.horizon_minutes,
        "role": contract.role,
        "input_contract_id": canonical_id(contract),
        "input_contract": contract.model_dump(mode="json"),
        "input_order": list(contract.predictor_columns),
        "output_order": list(contract.predictor_columns),
        "retained_columns": list(contract.predictor_columns),
        "dropped_columns": [],
        "preprocessing": "dense_native_nan_identity_v1",
        "fitted_state": None,
        "feature_version": contract.feature_version,
        "implementation_revision": contract.implementation_revision,
        "source_time_policy": contract.source_time_policy,
        "mandatory_degradation_classes": list(contract.mandatory_classes),
        "population_policy": "phase04_contract_role_base_weight_v1",
    }
    return {"processing_id": sha256(_json_bytes(payload)).hexdigest(), **payload}


def identity_transform(contract: ModelInputContract) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "role": contract.role,
        "input_contract_id": canonical_id(contract),
        "kind": "dense_native_nan_identity_v1",
        "fitted_state": None,
        "input_order": list(contract.predictor_columns),
        "output_order": list(contract.predictor_columns),
    }
