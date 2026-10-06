from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from predict_engine.datasets.artifacts import _sha256
from predict_engine.experiments.contracts import (
    DatasetRef,
    ExperimentConfig,
    ExperimentError,
    canonical_id,
)
from predict_engine.experiments.dataset import DevelopmentReader, verify_config, verify_dataset
from predict_engine.experiments.folds import FoldManifest
from predict_engine.experiments.oos import LockedOosSeal
from predict_engine.experiments.populations import FrozenReview, contract_pairs
from predict_engine.experiments.reporting import verify_publication


@dataclass(frozen=True)
class Handoff:
    root: Path
    ref: DatasetRef
    config: ExperimentConfig
    folds: FoldManifest
    review: FrozenReview
    seal: LockedOosSeal
    manifest: dict[str, Any]
    references: tuple[dict[str, Any], ...]
    checksums: dict[str, str]
    reader: DevelopmentReader

    def checked_path(self, relative: str) -> Path:
        path = self.root / relative
        if (
            not path.resolve().is_relative_to(self.root.resolve())
            or path.is_symlink()
            or relative not in self.checksums
            or _sha256(path) != self.checksums[relative]
        ):
            raise ExperimentError("ARTIFACT_CHECKSUM_MISMATCH")
        return path


def load_handoff(dataset_root: Path, experiment_root: Path) -> Handoff:
    verify_publication(experiment_root)
    config = ExperimentConfig.model_validate_json((experiment_root / "config.json").read_bytes())
    ref = verify_dataset(dataset_root)
    verify_config(ref, config)
    contract_pairs(config)
    fold_manifest = FoldManifest.model_validate_json(
        (experiment_root / "fold-manifest.json").read_bytes()
    )
    review = FrozenReview.model_validate_json((experiment_root / "frozen-review.json").read_bytes())
    seal = LockedOosSeal.model_validate_json((experiment_root / "oos-seal.json").read_bytes())
    manifest = json.loads((experiment_root / "experiment-manifest.json").read_bytes())
    if manifest["status"] != "PHASE04_ACCEPTANCE_PASS" or not manifest["lineage"]["canonical_code"]:
        raise ExperimentError("DATASET_MANIFEST_MISMATCH")
    if (
        fold_manifest.dataset_id != ref.manifest.dataset_id
        or fold_manifest.config_id != canonical_id(config)
        or len(fold_manifest.folds) < config.folds.minimum_evaluable_folds
        or review.review.config_id != canonical_id(config)
        or review.review.contracts != config.contracts
        or review.state != "FROZEN_BEFORE_METRICS"
    ):
        raise ExperimentError("FOLD_MANIFEST_MISMATCH")
    if (seal.dataset_id, seal.dataset_checksum, seal.start, seal.end, seal.state) != (
        ref.manifest.dataset_id,
        ref.manifest.parquet_sha256,
        config.folds.locked_oos_start,
        config.folds.locked_oos_end,
        "SEALED/NOT_EVALUATED",
    ):
        raise ExperimentError("LOCKED_OOS_ACCESS_DENIED")
    previous_end = None
    for fold in fold_manifest.folds:
        if (
            fold.validation_end > seal.start
            or fold.effective_lookahead_minutes != ref.manifest.effective_lookahead_minutes
            or (previous_end is not None and fold.validation_start < previous_end)
        ):
            raise ExperimentError("FOLD_MANIFEST_MISMATCH")
        previous_end = fold.validation_end
    metrics = json.loads((experiment_root / "metrics.json").read_bytes())
    return Handoff(
        experiment_root,
        ref,
        config,
        fold_manifest,
        review,
        seal,
        manifest,
        tuple(metrics["references"]),
        json.loads((experiment_root / "checksums.json").read_bytes()),
        DevelopmentReader(ref, seal.start),
    )
