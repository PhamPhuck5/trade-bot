from __future__ import annotations

import argparse
import json
import subprocess
import sys
from hashlib import sha256
from pathlib import Path

from predict_engine.simulation.artifacts import canonical, file_digest
from predict_engine.validation.artifacts import load_evaluation, write_preflight_receipt
from predict_engine.validation.contracts import (
    ArtifactRef,
    ComparatorSelection,
    EvaluationError,
    EvaluationRequest,
    SliceConfig,
    StressConfig,
    ValidationGateConfig,
)
from predict_engine.validation.preflight import preflight
from predict_engine.validation.runner import run_evaluation


def current_environment(lock: Path | None = None) -> str:
    if lock is None:
        lock = Path(__file__).resolve().parents[3] / "uv.lock"
    if not lock.is_file():
        raise EvaluationError("ENVIRONMENT_CHECKSUM_MISMATCH")
    return sha256(lock.read_bytes() + sys.version.encode()).hexdigest()


def _git(source_root: Path | None = None) -> tuple[str, bool]:
    def run(*args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=source_root, check=True, capture_output=True, text=True
        ).stdout.strip()

    return run("rev-parse", "HEAD"), not bool(run("status", "--porcelain"))


def _source_root(requested: Path | None) -> Path:
    root = requested.resolve() if requested is not None else Path(__file__).resolve().parents[3]
    source = root / "src/predict_engine"
    runtime = Path(__file__).resolve().parents[1]
    if not (root / "pyproject.toml").is_file() or not source.is_dir():
        raise EvaluationError("DIRTY_REVISION_NOT_CANONICAL")
    expected = {p.relative_to(source).as_posix(): file_digest(p) for p in source.rglob("*.py")}
    actual = {p.relative_to(runtime).as_posix(): file_digest(p) for p in runtime.rglob("*.py")}
    if actual != expected:
        raise EvaluationError("DIRTY_REVISION_NOT_CANONICAL")
    return root


def build_request(
    args: argparse.Namespace, revision: str, environment: str
) -> tuple[EvaluationRequest, dict[str, Path]]:
    payload = json.loads(args.config.read_bytes())
    roots: dict[str, Path] = {}
    if "dataset" in payload:
        request = EvaluationRequest.model_validate(payload)
        for name, path in (
            ("dataset", args.dataset),
            ("fold_manifest", args.phase04 / "fold-manifest.json"),
            ("phase04", args.phase04),
            ("phase05", args.phase05),
            ("policy_source", args.policy),
            ("raw_snapshot", args.raw_snapshot),
            ("funding_artifact", args.funding_artifact),
        ):
            supplied_ref = getattr(request, name)
            if supplied_ref is not None and path is not None:
                roots[supplied_ref.artifact_id] = path
        # Native and processing refs are explicitly resolved using the full local roots map.
        for artifact_id, value in getattr(args, "artifact_roots", {}).items():
            roots[artifact_id] = Path(value)
        return request, roots

    def ref(
        path: Path,
        name: str,
        filename: str | None = None,
        *,
        kind: str = "metadata",
        version: int = 1,
    ) -> ArtifactRef:
        target = path / filename if filename is not None and path.is_dir() else path
        value = json.loads(target.read_bytes())
        identity = (
            value.get("dataset_id", name) if name == "dataset" else f"{name}-{file_digest(target)}"
        )
        roots[identity] = target
        return ArtifactRef(
            artifact_id=identity, sha256=file_digest(target), kind=kind, schema_version=version
        )

    dataset = ref(args.dataset, "dataset", "manifest.json", kind="dataset", version=4)
    phase04 = ref(args.phase04, "phase04", "experiment-manifest.json")
    phase05 = ref(args.phase05, "phase05", "identity.json")
    fold = ref(args.phase04 / "fold-manifest.json", "fold")
    policy = ref(args.policy, "policy", "strategy_policy_manifest.json")
    bundles = []
    selections = []
    baseline = json.loads((args.phase04 / "metrics.json").read_bytes())
    from predict_engine.experiments.baselines import BaselineConfig
    from predict_engine.experiments.contracts import ExperimentConfig, canonical_id

    p4config = ExperimentConfig.model_validate_json((args.phase04 / "config.json").read_bytes())
    # Metadata-only discovery, no native model load or dataset scanner.
    for path in sorted((args.phase05 / "bundles").glob("*/horizon.json")):
        value = json.loads(path.read_bytes())
        if value.get("status") != "PRODUCTION_CANDIDATE":
            continue
        bundles.append(ref(path, "candidate"))
        for contract in p4config.contracts:
            if contract.horizon_minutes != value["horizon_minutes"]:
                continue
            matches = [
                r
                for r in baseline.get("references", [])
                if r["unit"]["task"] == contract.task
                and r["unit"]["role"] == contract.role
                and r["unit"]["horizon_minutes"] == contract.horizon_minutes
                and r["unit"]["contract_id"] == canonical_id(contract)
                and r["baseline"] is not None
            ]
            if len(matches) != 1:
                continue
            contract_path = path.parent / contract.task / contract.role / "contract.json"
            selections.append(
                ComparatorSelection(
                    horizon_minutes=contract.horizon_minutes,
                    task=contract.task,
                    role=contract.role,
                    config=BaselineConfig(
                        task=contract.task,
                        name=matches[0]["baseline"],
                        seed=p4config.seed,
                        minimum_train_rows=p4config.folds.minimum_train_rows,
                        minimum_eval_rows=p4config.folds.minimum_eval_rows,
                    ),
                    contract=ref(contract_path, f"contract-{contract.task}-{contract.role}"),
                    selection_ref=ref(args.phase04 / "metrics.json", "metrics"),
                )
            )
    policy_metadata_path = (
        args.policy / "strategy_policy_manifest.json" if args.policy.is_dir() else args.policy
    )
    policy_metadata = json.loads(policy_metadata_path.read_bytes())
    request = EvaluationRequest(
        dataset=dataset,
        fold_manifest=fold,
        phase04=phase04,
        phase05=phase05,
        policy_source=policy,
        candidate_bundles=tuple(bundles),
        strategy_policies=(policy,) if policy_metadata.get("phase6_eligible") is True else (),
        horizons=tuple(args.horizon) if args.horizon else None,
        universe=None,
        code_revision=revision,
        environment_checksum=environment,
        gates=ValidationGateConfig.from_payload(payload["gates"]),
        slices=SliceConfig.model_validate(payload["slices"]),
        stress=StressConfig.model_validate(payload["stress"]),
        raw_snapshot=ref(args.raw_snapshot, "raw", "manifest.json") if args.raw_snapshot else None,
        funding_artifact=ref(args.funding_artifact, "funding", "manifest.json")
        if args.funding_artifact
        else None,
        comparator_selections=tuple(selections),
        enabled_comparators=("candidate", "baseline", "direction_only", "return_only"),
        deferred_comparators=("RiskPersistence",),
        candidate_experiment_count=payload.get("candidate_experiment_count", 1),
        policy_experiment_count=payload.get("policy_experiment_count", 1),
        metric_config_version="phase06_v1",
        output_namespace="phase06",
    )
    return request, roots


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Checked local frozen locked-OOS validation")
    parser.add_argument("--stage", required=True, choices=("preflight", "run", "replay"))
    for name in ("dataset", "phase04", "phase05", "policy", "config", "registry", "output-root"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    for name in ("raw-snapshot", "funding-artifact", "artifact", "roots"):
        parser.add_argument(f"--{name}", type=Path)
    parser.add_argument("--horizon", type=int, action="append")
    parser.add_argument("--code-revision")
    parser.add_argument("--environment-checksum")
    parser.add_argument(
        "--environment-lock", type=Path, help="Explicit environment lock to checksum"
    )
    parser.add_argument(
        "--source-root",
        type=Path,
        help="Clean predictEngine checkout; required for wheel-installed execution",
    )
    args = parser.parse_args(argv)
    if args.stage == "replay" and args.artifact is None:
        parser.error("--artifact is required for replay")
    try:
        source_root = _source_root(args.source_root)
        revision, clean = _git(source_root)
        environment = current_environment(args.environment_lock or source_root / "uv.lock")
        args.artifact_roots = json.loads(args.roots.read_bytes()) if args.roots else {}
        request, roots = build_request(
            args, args.code_revision or revision, args.environment_checksum or environment
        )
        result = preflight(
            request,
            roots,
            current_revision=revision,
            environment_checksum=environment,
            revision_clean=clean,
        )
        status: str
        if args.stage == "preflight":
            artifact = write_preflight_receipt(result, request, args.output_root)
            status = result.status
        else:
            artifact = run_evaluation(
                request,
                roots,
                args.registry,
                args.output_root,
                current_revision=revision,
                environment_checksum=environment,
                revision_clean=clean,
                replay_artifact=args.artifact if args.stage == "replay" else None,
            )
            status = "BLOCKED" if (artifact / "preflight.json").exists() else "COMPLETE"
            if status == "COMPLETE":
                load_evaluation(artifact)
        print(
            canonical(
                dict(
                    status=status,
                    artifact=str(artifact),
                    issues=[i.code for i in result.issues],
                    locked_oos_state="SEALED/NOT_EVALUATED" if status != "COMPLETE" else "CONSUMED",
                )
            ).decode()
        )
        return 1 if status == "BLOCKED" else 0
    except (ValueError, OSError, KeyError, subprocess.CalledProcessError) as exc:
        print(
            canonical(
                dict(status="FAILED", code=getattr(exc, "code", "EVALUATION_MANIFEST_INVALID"))
            ).decode()
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
