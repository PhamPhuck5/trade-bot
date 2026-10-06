from __future__ import annotations

import os
from pathlib import Path
from typing import Any


class CandidateTracker:
    def __init__(self, root: Path, generation_id: str, lineage: dict[str, Any]) -> None:
        os.environ.setdefault("MLFLOW_ENABLE_ASYNC_LOGGING", "false")
        from mlflow.tracking import MlflowClient

        root.mkdir(parents=True, exist_ok=True)
        self.client = MlflowClient(tracking_uri=root.resolve().as_uri())
        experiment = self.client.get_experiment_by_name("phase05-candidates")
        self.experiment = (
            experiment.experiment_id
            if experiment
            else self.client.create_experiment("phase05-candidates")
        )
        existing = self.client.search_runs(
            [self.experiment],
            filter_string=f"tags.generation_id = '{generation_id}' and tags.kind = 'generation'",
        )
        self.parent = (
            str(existing[0].info.run_id)
            if existing
            else str(
                self.client.create_run(
                    self.experiment,
                    tags={
                        "mlflow.runName": generation_id,
                        "generation_id": generation_id,
                        "kind": "generation",
                        "oos_state": "SEALED/NOT_EVALUATED",
                        "canonical_code": str(lineage["canonical_code"]),
                    },
                ).info.run_id
            )
        )
        self.units: dict[str, str] = {}

    def record(
        self,
        unit: str,
        key: str,
        status: str,
        params: dict[str, Any],
        metrics: dict[str, float],
        *,
        parent: str | None = None,
    ) -> str:
        existing = self.client.search_runs(
            [self.experiment],
            filter_string=(
                f"tags.checkpoint_id = '{key}' and tags.generation_run_id = '{self.parent}'"
            ),
        )
        if unit not in self.units:
            found = self.client.search_runs(
                [self.experiment],
                filter_string=f"tags.unit_id = '{unit}' and tags.generation_id = '{self.parent}'",
            )
            self.units[unit] = (
                str(found[0].info.run_id)
                if found
                else str(
                    self.client.create_run(
                        self.experiment,
                        tags={
                            "mlflow.parentRunId": self.parent,
                            "mlflow.runName": unit,
                            "unit_id": unit,
                            "generation_id": self.parent,
                        },
                    ).info.run_id
                )
            )
        run = (
            str(existing[0].info.run_id)
            if existing
            else str(
                self.client.create_run(
                    self.experiment,
                    tags={
                        "mlflow.parentRunId": parent or self.units[unit],
                        "mlflow.runName": key,
                        "checkpoint_id": key,
                        "generation_run_id": self.parent,
                        "status": status,
                    },
                ).info.run_id
            )
        )
        recorded = self.client.get_run(run)
        for name, value in params.items():
            encoded = str(value)
            if name in recorded.data.params:
                if recorded.data.params[name] != encoded:
                    raise ValueError(f"Checkpoint parameter changed: {key}/{name}")
            else:
                self.client.log_param(run, name, encoded)
        for name, value in metrics.items():
            if name in recorded.data.metrics:
                if recorded.data.metrics[name] != value:
                    raise ValueError(f"Checkpoint metric changed: {key}/{name}")
            else:
                self.client.log_metric(run, name, value)
        self.client.set_tag(run, "status", status)
        self.client.set_terminated(run, "FINISHED" if status == "PASS" else "FAILED")
        return run

    def fit(
        self, unit: str, key: str, receipt: dict[str, Any], *, parent: str | None = None
    ) -> None:
        resource = receipt.get("resources", {})
        run = self.record(
            unit,
            key,
            receipt["status"],
            {},
            {
                name: float(value)
                for name, value in resource.items()
                if isinstance(value, (int, float))
            },
            parent=parent,
        )
        # One complete trace avoids a separate cluster-heavy MLflow run per fold.
        self.client.log_dict(run, receipt, "fit.json")

    def finish(self, root: Path) -> None:
        for name in (
            "summary.json",
            "report.md",
            "checksums.json",
            "config.json",
            "lineage.json",
            "identity.json",
            "fold-manifest.json",
            "contracts.json",
            "processing.json",
            "oos-seal.json",
        ):
            self.client.log_artifact(self.parent, str(root / name))
        # Resume may skip finished units, so close runs from durable generation tags.
        for run in self.client.search_runs(
            [self.experiment],
            filter_string=f"tags.generation_run_id = '{self.parent}'",
            max_results=50000,
        ):
            self.client.set_terminated(
                run.info.run_id,
                "FINISHED" if run.data.tags.get("status") == "PASS" else "FAILED",
            )
        for run in self.client.search_runs(
            [self.experiment],
            filter_string=f"tags.generation_id = '{self.parent}'",
            max_results=50000,
        ):
            self.client.set_terminated(run.info.run_id)
        self.client.set_terminated(self.parent)
