"""Development-only reference fitting and checksum-bound inference pipelines."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import joblib  # type: ignore[import-untyped]
import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.assessment import assess_inputs
from predict_engine.experiments.baselines import (
    CLASSES,
    PREDICTION_METADATA,
    PROB_COLUMNS,
    fit_predict_baseline,
)
from predict_engine.experiments.contracts import ModelInputContract
from predict_engine.experiments.populations import contract_pairs, select_population
from predict_engine.models.handoff import load_handoff
from predict_engine.simulation.artifacts import file_digest
from predict_engine.validation.contracts import (
    ArtifactRef,
    CheckedEvaluation,
    EvaluationError,
    FrozenComparator,
    FrozenComparatorSet,
)
from predict_engine.validation.preflight import _Files, preflight


@dataclass(frozen=True)
class LoadedComparator:
    reference: FrozenComparator
    pipeline: Any
    processing: dict[str, Any]


def _root(checked: CheckedEvaluation, ref: ArtifactRef) -> Path:
    path = checked.roots[ref.artifact_id]
    return path if path.is_dir() else path.parent


def freeze_comparators(checked: CheckedEvaluation, output_root: Path) -> FrozenComparatorSet:
    """Fit only authenticated selected references on purged eligible development."""
    request = checked.request
    fresh = preflight(
        request,
        checked.roots,
        current_revision=request.code_revision,
        environment_checksum=request.environment_checksum,
        revision_clean=True,
    )
    if fresh.checked is None or fresh.checked.metadata != checked.metadata:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    source = load_handoff(_root(checked, request.dataset), _root(checked, request.phase04))
    start = source.config.folds.locked_oos_start
    table = source.reader.scan(
        source.ref.manifest.decision_start, start, source.ref.manifest.columns
    )
    table = table.filter(pc.less(table["label_end_time"], pa.scalar(start)))
    if output_root.exists() or any(p.is_symlink() or p.is_junction() for p in output_root.parents):
        raise EvaluationError("COMPARATOR_NOT_FROZEN")
    output_root.mkdir(parents=True)
    frozen = []
    for index, selection in enumerate(request.comparator_selections):
        (pair,) = [
            (p, f)
            for p, f in contract_pairs(source.config)
            if (p.task, p.horizon_minutes) == (selection.task, selection.horizon_minutes)
        ]
        contract = pair[0] if selection.role == "PRIMARY" else pair[1]
        subset = table.filter(pc.equal(table["horizon_minutes"], selection.horizon_minutes))
        population = select_population(subset, assess_inputs(subset, *pair), selection.role)
        result = fit_predict_baseline(population, population, contract, selection.config)
        if result.status != "PASS" or result.pipeline is None:
            raise EvaluationError("COMPARATOR_NOT_FROZEN")
        cutoff = max(population["label_end_time"].to_pylist())
        processor = result.pipeline.named_steps["preprocessing"]
        folder = output_root / str(index)
        folder.mkdir()
        path = folder / "pipeline.joblib"
        joblib.dump(result.pipeline, path, compress=3)
        artifact = ArtifactRef(
            artifact_id=f"reference-{index}-pipeline-{file_digest(path)}",
            sha256=file_digest(path),
            kind="baseline-pipeline",
            schema_version=1,
        )
        metadata = dict(
            schema_version=1,
            selection=selection.model_dump(mode="json"),
            artifact=artifact.model_dump(mode="json"),
            training_cutoff=cutoff.isoformat().replace("+00:00", "Z"),
            available_classes=list(result.available_classes),
            dropped_columns=list(processor.dropped_columns_),
            fit_population="purged_full_development",
            fitted=True,
            contract=contract.model_dump(mode="json"),
            input_order=list(contract.predictor_columns),
            output_order=list(processor.output_columns_),
            indices=processor.indices_.tolist(),
            medians=processor.medians_.tolist(),
            means=processor.means_.tolist(),
            scales=processor.scales_.tolist(),
        )
        processing_path = folder / "processing.json"
        processing_path.write_bytes(_json_bytes(metadata))
        processing = ArtifactRef(
            artifact_id=f"reference-{index}-processing-{file_digest(processing_path)}",
            sha256=file_digest(processing_path),
            kind="baseline-processing",
            schema_version=1,
        )
        reference = FrozenComparator(
            selection=selection,
            comparator_id=f"reference-{index}",
            artifact=artifact,
            processing=processing,
            training_cutoff=cutoff,
            available_classes=result.available_classes,
            dropped_columns=tuple(processor.dropped_columns_),
        )
        checked.roots.update({artifact.artifact_id: path, processing.artifact_id: processing_path})
        frozen.append(reference)
    return FrozenComparatorSet(
        comparators=tuple(frozen),
        enabled=request.enabled_comparators,
        deferred=request.deferred_comparators,
    )


def load_comparators(
    refs: tuple[FrozenComparator, ...] | FrozenComparatorSet, roots: dict[str, Path]
) -> tuple[LoadedComparator, ...]:
    """Check both byte bindings before deserializing the producer-owned pipeline."""
    references = refs.comparators if isinstance(refs, FrozenComparatorSet) else refs
    files = _Files(roots)
    result = []
    for ref in references:
        path, metadata_path = files.ref(ref.artifact), files.ref(ref.processing)
        metadata = json.loads(metadata_path.read_bytes())
        expected = dict(
            schema_version=1,
            selection=ref.selection.model_dump(mode="json"),
            artifact=ref.artifact.model_dump(mode="json"),
            available_classes=list(ref.available_classes),
            dropped_columns=list(ref.dropped_columns),
            fit_population="purged_full_development",
            fitted=True,
        )
        try:
            if any(metadata[k] != v for k, v in expected.items()):
                raise ValueError
            from datetime import datetime

            if (
                datetime.fromisoformat(metadata["training_cutoff"].replace("Z", "+00:00"))
                != ref.training_cutoff
            ):
                raise ValueError
            pipeline = joblib.load(path)
            processor = pipeline.named_steps["preprocessing"]
            contract = ModelInputContract.model_validate(metadata["contract"])
            if (
                processor.contract != contract
                or contract.task != ref.selection.task
                or contract.role != ref.selection.role
                or contract.horizon_minutes != ref.selection.horizon_minutes
                or tuple(metadata["input_order"]) != contract.predictor_columns
                or tuple(metadata["output_order"]) != tuple(processor.output_columns_)
                or tuple(processor.dropped_columns_) != ref.dropped_columns
            ):
                raise ValueError
            for name in ("indices", "medians", "means", "scales"):
                if name in metadata and not np.array_equal(
                    metadata[name], getattr(processor, name + "_")
                ):
                    raise ValueError
            estimator = pipeline.named_steps["estimator"]
            names = {
                "LogisticRegression": "LogisticRegression",
                "LogisticBalanced": "LogisticRegression",
                "Ridge": "Ridge",
                "ElasticNet": "ElasticNet",
            }
            name = ref.selection.config.name
            if name in names:
                if type(estimator).__name__ != names[name]:
                    raise ValueError
            elif getattr(estimator, "name", None) != name:
                raise ValueError
            if (
                ref.selection.task == "direction"
                and tuple(str(v) for v in estimator.classes_) != ref.available_classes
            ):
                raise ValueError
            if not hasattr(processor, "indices_"):
                raise ValueError
        except (KeyError, AttributeError, TypeError, ValueError) as exc:
            raise EvaluationError("COMPARATOR_NOT_FROZEN") from exc
        result.append(LoadedComparator(ref, pipeline, metadata))
    return tuple(result)


def predict_comparator(frozen: LoadedComparator, rows: Any) -> Any:
    """Inference only; risk baselines retain their original untransformed target scale."""
    task = frozen.reference.selection.task
    table = rows.select([name for name in PREDICTION_METADATA if name in rows.column_names])
    if task == "direction":
        probabilities = frozen.pipeline.predict_proba(rows)
        classes = list(frozen.pipeline.named_steps["estimator"].classes_)
        for label, column in zip(CLASSES, PROB_COLUMNS, strict=True):
            values = (
                probabilities[:, classes.index(label)]
                if label in classes
                else np.zeros(rows.num_rows)
            )
            table = table.append_column(column, pa.array(values, type=pa.float64()))
    else:
        raw = frozen.pipeline.predict(rows)
        if not np.isfinite(raw).all():
            raise EvaluationError("MODEL_FAILURE")
        evaluated = np.maximum(0, raw) if task == "realized_risk" else raw
        for name, values in (
            ("raw_prediction", raw),
            ("inverse_prediction", raw),
            ("evaluated_prediction", evaluated),
        ):
            table = table.append_column(name, pa.array(values, type=pa.float64()))
    return table
