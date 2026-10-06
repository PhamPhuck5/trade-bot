from __future__ import annotations

import importlib.metadata
import os
import platform
import subprocess
from hashlib import sha256
from pathlib import Path
from typing import Any

from predict_engine.datasets.artifacts import _sha256


def code_lineage() -> dict[str, Any]:
    root = Path(__file__).resolve().parents[4]
    scope = [
        "predictEngine/src",
        "predictEngine/config",
        "predictEngine/pyproject.toml",
        "predictEngine/uv.lock",
    ]

    def git(*args: str) -> bytes:
        return subprocess.run(
            ["git", "-c", f"safe.directory={root.as_posix()}", "-C", str(root), *args],
            check=True,
            capture_output=True,
        ).stdout

    revision = git("rev-parse", "HEAD").decode().strip()
    status = git("status", "--porcelain", "--", *scope)
    patch = git("diff", "HEAD", "--binary", "--", *scope)
    for relative in (
        git("ls-files", "--others", "--exclude-standard", "--", *scope).decode().splitlines()
    ):
        patch += relative.encode() + b"\0" + (root / relative).read_bytes()
    return {
        "revision": revision,
        "git_dirty": bool(status),
        "patch_sha256": sha256(patch).hexdigest() if status else None,
        "canonical_code": not bool(status),
        "lock_sha256": _sha256(root / "predictEngine/uv.lock"),
        "python": platform.python_version(),
        "dependencies": {
            name: importlib.metadata.version(name)
            for name in (
                "numpy",
                "scikit-learn",
                "scipy",
                "pyarrow",
                "joblib",
                "matplotlib",
                "mlflow",
                "pydantic",
            )
        },
    }


class LocalTracker:
    def __init__(self, root: Path, experiment_id: str, lineage: dict[str, Any]) -> None:
        # The client is explicitly bound to a local URI; environment remote URIs are ignored.
        os.environ.setdefault("MLFLOW_ENABLE_ASYNC_LOGGING", "false")
        from mlflow.tracking import MlflowClient

        root.mkdir(parents=True, exist_ok=True)
        self.client = MlflowClient(tracking_uri=root.resolve().as_uri())
        experiment = self.client.get_experiment_by_name("phase04-baselines")
        self.experiment = (
            experiment.experiment_id
            if experiment
            else self.client.create_experiment("phase04-baselines")
        )
        run = self.client.create_run(
            self.experiment,
            tags={
                "mlflow.runName": experiment_id,
                "experiment_id": experiment_id,
                "oos_state": "SEALED/NOT_EVALUATED",
                "canonical_code": str(lineage["canonical_code"]),
            },
        )
        self.parent = run.info.run_id
        self.units: dict[str, str] = {}

    def fold(
        self,
        unit: str,
        fold_id: str,
        status: str,
        params: dict[str, Any],
        metrics: dict[str, float],
    ) -> str:
        if unit not in self.units:
            self.units[unit] = self.client.create_run(
                self.experiment, tags={"mlflow.parentRunId": self.parent, "mlflow.runName": unit}
            ).info.run_id
        child = self.client.create_run(
            self.experiment,
            tags={
                "mlflow.parentRunId": self.units[unit],
                "mlflow.runName": fold_id,
                "status": status,
            },
        ).info.run_id
        for name, value in params.items():
            self.client.log_param(child, name, str(value))
        for name, value in metrics.items():
            self.client.log_metric(child, name, value)
        self.client.set_terminated(child, "FINISHED" if status != "MODEL_FIT_FAILED" else "FAILED")
        return str(child)

    def finish(self, artifact_root: Path) -> None:
        # Native pipelines/OOF are path/hash linked, not duplicated in tracking.
        for name in ("experiment-manifest.json", "checksums.json", "report.md", "metrics.json"):
            self.client.log_artifact(self.parent, str(artifact_root / name))
        for run_id in self.units.values():
            self.client.set_terminated(run_id)
        self.client.set_terminated(self.parent)

    def fail(self) -> None:
        for run_id in self.units.values():
            self.client.set_terminated(run_id, "FAILED")
        self.client.set_terminated(self.parent, "FAILED")
