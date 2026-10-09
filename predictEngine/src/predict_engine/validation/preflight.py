"""Metadata-only eligibility and freeze boundary; never opens a row scanner."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import timedelta
from hashlib import sha256
from pathlib import Path, PurePosixPath
from typing import Any

import pyarrow.parquet as pq  # type: ignore[import-untyped]

from predict_engine.data.contracts import DataKind
from predict_engine.experiments.baselines import baseline_configs
from predict_engine.experiments.contracts import canonical_id
from predict_engine.features.contracts import FeatureSetConfig
from predict_engine.simulation.artifacts import (
    EXPECTED_EIGHT_FILES,
    canonical,
    file_digest,
    schema_for,
    validate_lineage,
)
from predict_engine.simulation.contracts import DevelopmentFold, InputLineage, PolicyConfig
from predict_engine.simulation.handoff import ResearchHandoff, load_research_handoff
from predict_engine.simulation.metrics import AGGREGATION, DAILY_ALLOCATION
from predict_engine.validation.contracts import (
    ArtifactRef,
    CheckedEvaluation,
    EvaluationError,
    EvaluationManifest,
    EvaluationRequest,
    FrozenComparatorSet,
    HorizonEvidence,
    PreflightIssue,
    PreflightResult,
    TemporalSlice,
    evaluation_id,
)


@dataclass(frozen=True)
class _Proof:
    identity: str
    files: tuple[tuple[ArtifactRef, Path], ...]


def _safe(path: Path) -> Path:
    if any(p.is_symlink() or p.is_junction() for p in (path, *path.parents)):
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    return path.resolve()


def _contained(root: Path, relative: str) -> Path:
    posix = PurePosixPath(relative)
    if (
        not relative
        or "\\" in relative
        or ":" in relative
        or posix.is_absolute()
        or any(p in (".", "..") for p in relative.split("/"))
    ):
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    path = _safe(root / relative)
    if not path.is_relative_to(_safe(root)) or not path.is_file():
        raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
    return path


def _read(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    return value


class _Files:
    def __init__(self, roots: dict[str, Path]) -> None:
        self.roots = dict(roots)
        self.refs: dict[str, ArtifactRef] = {}
        self.captured: dict[tuple[Path, str], ArtifactRef] = {}

    def ref(self, ref: ArtifactRef, filename: str | None = None) -> Path:
        if ref.schema_version != 1 and not (ref.kind == "dataset" and ref.schema_version == 4):
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        path = _safe(self.roots[ref.artifact_id])
        if path.is_dir() and filename is not None:
            path = _contained(path, filename)
        if not path.is_file() or file_digest(path) != ref.sha256:
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        prior = self.refs.get(ref.artifact_id)
        if prior is not None and prior != ref:
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        self.refs[ref.artifact_id] = ref
        self.roots[ref.artifact_id] = path
        return path

    def capture(self, path: Path, kind: str) -> ArtifactRef:
        path = _safe(path)
        key = path, kind
        if key in self.captured:
            return self.captured[key]
        digest = file_digest(path)
        base = f"{kind}-{digest}"
        index = sum(r.kind == kind and r.sha256 == digest for r in self.refs.values())
        ref = ArtifactRef(artifact_id=f"{base}-{index}", sha256=digest, kind=kind, schema_version=1)
        self.roots[ref.artifact_id] = path
        self.refs[ref.artifact_id] = ref
        self.captured[key] = ref
        return ref

    def publication(self, root: Path, *, completed: bool = False) -> dict[str, Any]:
        for child in root.rglob("*"):
            _safe(child)
        checksums_path = _contained(root, "checksums.json")
        checksums = _read(checksums_path)
        for relative, expected in checksums.items():
            path = _contained(root, relative)
            if not isinstance(expected, str) or file_digest(path) != expected:
                raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
            self.capture(path, "upstream")
        self.capture(checksums_path, "checksums")
        if completed:
            marker = _contained(root, "completion.json")
            value = _read(marker)
            _require(
                value.get("state") == "COMPLETED"
                and value.get("checksums_sha256") == file_digest(checksums_path),
                "ARTIFACT_CHECKSUM_MISMATCH",
            )
            self.capture(marker, "completion")
        return checksums


def _require(condition: bool, code: str) -> None:
    if not condition:
        raise EvaluationError(code)


def _policy(files: _Files, ref: ArtifactRef) -> tuple[dict[str, Any], PolicyConfig]:
    path = files.ref(ref, "strategy_policy_manifest.json")
    root = path.parent
    sums = files.publication(root)
    _require(
        set(p.name for p in root.iterdir()) == EXPECTED_EIGHT_FILES
        and set(sums) == EXPECTED_EIGHT_FILES - {"checksums.json"},
        "STRATEGY_POLICY_MISMATCH",
    )
    value = _read(path)
    _require(
        value.get("schema_version") == 1
        and ref.schema_version == 1
        and value.get("phase6_eligible") is True
        and value.get("status") == "ELIGIBLE"
        and value.get("selected_policy") is not None
        and value.get("locked_oos_state") == "SEALED/NOT_EVALUATED",
        "STRATEGY_POLICY_MISMATCH",
    )
    body = {k: v for k, v in value.items() if k != "content_id"}
    _require(
        value["content_id"] == sha256(canonical(body)).hexdigest()
        and root.name == value["content_id"],
        "STRATEGY_POLICY_MISMATCH",
    )
    validate_lineage(value["lineage"])
    policy = PolicyConfig(config=value["config"], **value["selected_policy"])
    _require(
        value["aggregation"] == AGGREGATION
        and value["daily_allocation_version"] == DAILY_ALLOCATION
        and value["candidate_grid"] == list(policy.config.threshold_grid)
        and value["weights"]
        == {s: 1 / len(policy.config.universe) for s in policy.config.universe},
        "STRATEGY_POLICY_MISMATCH",
    )
    _require(bool(value["input_lineage"]) and bool(value["folds"]), "STRATEGY_POLICY_MISMATCH")
    for item in value["input_lineage"]:
        lineage = InputLineage.model_validate(item)
        _require(
            lineage.source_status == "PASS"
            and all(
                (
                    lineage.primary_bundle_ref,
                    lineage.fallback_bundle_ref,
                    lineage.processing_ref,
                    lineage.calibration_ref,
                    lineage.interface_ref,
                )
            ),
            "STRATEGY_POLICY_MISMATCH",
        )
    for item in value["folds"]:
        fold = DevelopmentFold.model_validate({k: v for k, v in item.items() if k != "path_id"})
        _require(
            fold.train_end < fold.validation_start < fold.validation_end < fold.sealed_start,
            "STRATEGY_POLICY_MISMATCH",
        )
    expected = EXPECTED_EIGHT_FILES - {"checksums.json", "strategy_policy_manifest.json"}
    _require(
        set(value["output_checksums"]) == expected
        and all(value["output_checksums"][name] == sums[name] for name in expected),
        "STRATEGY_POLICY_MISMATCH",
    )
    for name, kind in (
        ("policy_candidate_metrics.parquet", "candidates"),
        ("development_ledger.parquet", "ledger"),
        ("development_equity.parquet", "equity"),
        ("event_study_metrics.parquet", "events"),
    ):
        _require(
            pq.ParquetFile(root / name).schema_arrow.equals(schema_for(kind), check_metadata=True),
            "STRATEGY_POLICY_MISMATCH",
        )
    return value, policy


def _horizon(
    files: _Files,
    ref: ArtifactRef,
    handoff: ResearchHandoff,
    policy_ref: ArtifactRef,
    classes: tuple[str, ...],
) -> HorizonEvidence:
    path = files.ref(ref, "horizon.json")
    root, value = path.parent, _read(path)
    h = value["horizon_minutes"]
    outcome = handoff.outcome(h)
    _require(
        value.get("schema_version") == 1
        and value["status"] == "PRODUCTION_CANDIDATE"
        and outcome["status"] == "PRODUCTION_CANDIDATE"
        and outcome["bundle_id"] == value["bundle_id"]
        and handoff.checksums.get(path.relative_to(handoff.root).as_posix()) == ref.sha256,
        "BUNDLE_MANIFEST_MISMATCH",
    )
    contracts, processing, transforms, calibrations = [], [], [], []
    supported: list[set[str]] = []
    for task in ("direction", "forward_return", "realized_risk"):
        for role in ("PRIMARY", "FALLBACK"):
            unit = handoff.units[h, task, role]
            directory = _contained(root, value["tasks"][task][role]["path"] + "/task.json").parent
            item = _read(directory / "task.json")
            native = _read(directory / "native.json")
            selected = _read(handoff.checked_path(f"checkpoints/{unit.checkpoint}/request.json"))
            expected_name = {"lightgbm": "model.txt", "xgboost": "model.ubj"}.get(native["family"])
            _require(
                native["contract"] == unit.contract.model_dump(mode="json")
                and native["family"] == unit.selection["family"] == selected["family"]
                and native["seed"] == selected["seed"] == handoff.config.seeds[0]
                and ("params" not in selected or native["params"] == selected["params"])
                and native["model_file"] == expected_name
                and native["best_iteration"] > 0
                and native["processing"] == "dense_native_nan_identity_v1"
                and native["class_order"] == ["down", "flat", "up"]
                and item["status"] == "PRODUCTION_CANDIDATE"
                and (item["task"], item["role"], item["horizon_minutes"]) == (task, role, h),
                "MODEL_INPUT_CONTRACT_MISMATCH",
            )
            model = _contained(directory, native["model_file"])
            _require(file_digest(model) == native["sha256"], "ARTIFACT_CHECKSUM_MISMATCH")
            for name in ("native.json", native["model_file"]):
                _require(
                    handoff.checksums.get((directory / name).relative_to(handoff.root).as_posix())
                    == file_digest(directory / name),
                    "ARTIFACT_CHECKSUM_MISMATCH",
                )
            _require(
                set(classes).issubset(unit.contract.mandatory_classes),
                "MODEL_INPUT_CONTRACT_MISMATCH",
            )
            if role == "FALLBACK":
                supported.append(set(item["supported_conditions"]))
                _require(
                    set(classes).issubset(item["supported_conditions"]),
                    "MODEL_INPUT_CONTRACT_MISMATCH",
                )
            contracts.append(files.capture(directory / "contract.json", "contract"))
            processing.append(files.capture(directory / "processing.json", "processing"))
            transforms.append(files.capture(directory / "transform.json", "transform"))
            if task == "direction":
                calibrations.append(files.capture(directory / "task.json", "calibration"))
    _require(
        set(value["supported_conditions"]) == set.intersection(*supported),
        "MODEL_INPUT_CONTRACT_MISMATCH",
    )
    _require(set(value["fusion"]) == {"PRIMARY", "FALLBACK"}, "BUNDLE_MANIFEST_MISMATCH")
    return HorizonEvidence(
        horizon_minutes=h,
        candidate=ref,
        policy=policy_ref,
        contracts=tuple(contracts),
        processing=tuple(processing),
        transforms=tuple(transforms),
        calibrations=tuple(calibrations),
        generated_interface=files.capture(root / "input-interface.json", "interface"),
        anomaly=files.capture(path, "anomaly-lineage"),
        fusion=(files.capture(path, "fusion"),),
        supported_conditions=tuple(sorted(value["supported_conditions"])),
        mandatory_classes=classes,
    )


def _family_map(request: EvaluationRequest) -> dict[str, tuple[str, ...]]:
    core = {"agg_trade", "candle", "market_statistics"}
    allowed = {
        family: core
        for family in ("return", "volatility", "range", "liquidity", "flow", "market_context")
    }
    allowed.update(
        trade_activity={"agg_trade", "market_statistics"},
        funding={"funding"},
        open_interest={"open_interest"},
    )
    result: dict[str, tuple[str, ...]] = {}
    for family, kinds in request.stress.family_raw_kinds.items():
        if (
            not isinstance(kinds, (tuple, list))
            or not kinds
            or any(not isinstance(k, str) for k in kinds)
        ):
            raise EvaluationError("VALIDATION_GATE_CONFIG_INCOMPLETE")
        if family not in allowed or not set(kinds).issubset(allowed[family]):
            raise EvaluationError("VALIDATION_GATE_CONFIG_INCOMPLETE")
        result[family] = tuple(str(k) for k in kinds)
    return result


def _raw(files: _Files, request: EvaluationRequest, source: ResearchHandoff) -> dict[str, Any]:
    _require(request.raw_snapshot is not None, "RAW_STRESS_INPUT_UNAVAILABLE")
    assert request.raw_snapshot is not None
    path = files.ref(request.raw_snapshot, "manifest.json")
    value = _read(path)
    required = {
        "schema_version",
        "snapshot_id",
        "dataset_id",
        "dataset_sha256",
        "feature_config",
        "feature_version",
        "lookback_minutes",
        "start",
        "end",
        "batches",
    }
    _require(
        set(value) == required and value["schema_version"] == 1, "RAW_STRESS_INPUT_UNAVAILABLE"
    )
    feature = FeatureSetConfig.model_validate(value["feature_config"])
    dataset, seal = source.phase04.ref.manifest, source.phase04.seal
    _require(
        value["snapshot_id"] == request.raw_snapshot.artifact_id
        and value["dataset_id"] == dataset.dataset_id
        and value["dataset_sha256"] == dataset.parquet_sha256
        and value["feature_version"] == feature.version == dataset.feature_set_version
        and type(value["lookback_minutes"]) is int
        and value["lookback_minutes"] >= feature.maximum_lookback_minutes + 1,
        "RAW_STRESS_INPUT_UNAVAILABLE",
    )
    interval = TemporalSlice(period_id="raw", start=value["start"], end=value["end"])
    _require(
        interval.start <= seal.start - timedelta(minutes=value["lookback_minutes"])
        and interval.end >= seal.end,
        "RAW_STRESS_INPUT_UNAVAILABLE",
    )
    expected_kinds = {kind for kinds in _family_map(request).values() for kind in kinds}
    _require(
        bool(expected_kinds) and expected_kinds.issubset({k.value for k in DataKind}),
        "RAW_STRESS_INPUT_UNAVAILABLE",
    )
    coverage: set[tuple[str, str]] = set()
    for batch in value["batches"]:
        _require(
            set(batch)
            == {
                "artifact",
                "instrument",
                "data_type",
                "event_start",
                "event_end",
                "available_start",
                "available_end",
                "coverage",
            },
            "RAW_STRESS_INPUT_UNAVAILABLE",
        )
        ref = ArtifactRef.model_validate(batch["artifact"])
        _require(
            ref.kind == "market-data-batch" and ref.schema_version == 1,
            "RAW_STRESS_INPUT_UNAVAILABLE",
        )
        files.ref(ref)
        events = TemporalSlice(
            period_id="events", start=batch["event_start"], end=batch["event_end"]
        )
        available = TemporalSlice(
            period_id="availability", start=batch["available_start"], end=batch["available_end"]
        )
        _require(
            batch["data_type"] in expected_kinds
            and batch["coverage"] == "complete"
            and events.start <= interval.start
            and events.end >= interval.end
            and available.start <= seal.start
            and available.end >= seal.end,
            "RAW_STRESS_INPUT_UNAVAILABLE",
        )
        coverage.add((batch["instrument"], batch["data_type"]))
    _require(
        all(
            (instrument, kind) in coverage
            for instrument in dataset.instruments
            for kind in expected_kinds
        ),
        "RAW_STRESS_INPUT_UNAVAILABLE",
    )
    return value


def _funding(files: _Files, request: EvaluationRequest, source: ResearchHandoff) -> None:
    if request.funding_artifact is None:
        return  # Explicit missing payment evidence is handled by evaluation, never fabricated.
    path = files.ref(request.funding_artifact, "manifest.json")
    value = _read(path)
    sums = files.publication(path.parent)
    dataset, seal = source.phase04.ref.manifest, source.phase04.seal
    _require(
        value["schema_version"] == 1
        and value["dataset_id"] == dataset.dataset_id
        and value["dataset_sha256"] == dataset.parquet_sha256
        and value["fold_manifest_sha256"] == source.phase04.checksums["fold-manifest.json"]
        and value["universe"] == [s.rsplit(":", 1)[-1] for s in dataset.target_instruments]
        and value["locked_oos_state"] == "SEALED/NOT_EVALUATED"
        and value["files"] == {k: sums[k] for k in ("events.parquet", "coverage.parquet")},
        "FUNDING_DATA_UNAVAILABLE",
    )
    _require(
        value["artifact_id"]
        == sha256(canonical({k: v for k, v in value.items() if k != "artifact_id"})).hexdigest(),
        "FUNDING_DATA_UNAVAILABLE",
    )
    interval = TemporalSlice(period_id="funding", start=value["start"], end=value["end"])
    _require(interval.start <= seal.start and interval.end >= seal.end, "FUNDING_DATA_UNAVAILABLE")
    from predict_engine.simulation.replay_source import funding_schema

    for kind in ("events", "coverage"):
        _require(
            pq.ParquetFile(path.parent / f"{kind}.parquet").schema_arrow.equals(
                funding_schema(kind), check_metadata=True
            ),
            "FUNDING_DATA_UNAVAILABLE",
        )


def _contract_families(source: ResearchHandoff, horizons: tuple[int, ...]) -> set[str]:
    """Names emitted by the inherited market_v1 FeaturePipeline, without building rows."""
    from predict_engine.features.trade_activity import NAMES

    result: set[str] = set()
    prefixes = {
        "return_": "return",
        "vol_": "volatility",
        "range_": "range",
        "imbalance_": "flow",
        "funding_": "funding",
        "oi_": "open_interest",
        "ctx_": "market_context",
    }
    for (horizon, _, _), unit in source.units.items():
        if horizon not in horizons:
            continue
        for rule in unit.contract.rules:
            name = rule.name
            if name in {"tod_sin", "tod_cos", "dow_sin", "dow_cos"}:
                continue  # Calendar is deterministic, not a market observation family.
            if name in NAMES:
                family = "trade_activity"
            elif name in {"log_quote_volume_1m", "volume_ratio_5m", "vwap_distance_1m"}:
                family = "liquidity"
            elif name == "log_open_interest":
                family = "open_interest"
            else:
                family = next((v for k, v in prefixes.items() if name.startswith(k)), "")
            _require(bool(family), "MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")
            result.add(family)
    return result


def _declarations(
    request: EvaluationRequest, source: ResearchHandoff, files: _Files, horizons: tuple[int, ...]
) -> None:
    stress = request.stress
    families = _family_map(request)
    _require(
        _contract_families(source, horizons).issubset(families), "VALIDATION_GATE_CONFIG_INCOMPLETE"
    )
    _require(
        bool(request.slices.periods)
        and bool(request.slices.market_buckets)
        and bool(stress.family_raw_kinds)
        and stress.require_raw_snapshot,
        "VALIDATION_GATE_CONFIG_INCOMPLETE",
    )
    # Every frozen family requires all raw degradation modes; cost/delay/funding/failures
    # are explicit scenarios, not an implied grid silently filled in after seeing OOS.
    for family, kinds in families.items():
        _require(
            isinstance(kinds, (tuple, list)) and bool(kinds), "VALIDATION_GATE_CONFIG_INCOMPLETE"
        )
        for mode in ("hide", "stale", "partial"):
            _require(
                any(
                    s.kind == mode and family in s.families and set(kinds).issubset(s.raw_kinds)
                    for s in stress.scenarios
                ),
                "VALIDATION_GATE_CONFIG_INCOMPLETE",
            )
        for minutes in stress.burst_grid(horizons):
            _require(
                any(
                    s.kind == "burst"
                    and s.burst_minutes == minutes
                    and family in s.families
                    and set(kinds).issubset(s.raw_kinds)
                    for s in stress.scenarios
                ),
                "VALIDATION_GATE_CONFIG_INCOMPLETE",
            )
    for attr, mode, values in (
        ("cost_multiplier", "cost", stress.cost_multipliers),
        ("delay_minutes", "delay", stress.delay_minutes),
        ("funding_mode", "funding", stress.funding_modes),
        ("failure_code", "failure", stress.failure_codes),
    ):
        _require(
            set(values) == {getattr(s, attr) for s in stress.scenarios if s.kind == mode},
            "VALIDATION_GATE_CONFIG_INCOMPLETE",
        )
    for scenario in stress.scenarios:
        if scenario.kind in ("hide", "stale", "partial", "burst"):
            _require(
                bool(scenario.families)
                and set(scenario.families).issubset(stress.family_raw_kinds),
                "VALIDATION_GATE_CONFIG_INCOMPLETE",
            )
            raw = {k for family in scenario.families for k in families[family]}
            collateral = {
                family for family, kinds in families.items() if set(kinds).intersection(raw)
            } - set(scenario.families)
            _require(
                set(scenario.raw_kinds) == raw and set(scenario.collateral_families) == collateral,
                "VALIDATION_GATE_CONFIG_INCOMPLETE",
            )
    seal = source.phase04.seal
    periods = sorted(request.slices.periods, key=lambda p: p.start)
    _require(
        periods[0].start == seal.start
        and periods[-1].end == seal.end
        and all(a.end == b.start for a, b in zip(periods, periods[1:], strict=False))
        and len({p.period_id for p in periods}) == len(periods),
        "VALIDATION_GATE_CONFIG_INCOMPLETE",
    )
    for bucket in request.slices.market_buckets:
        boundary = _read(files.ref(bucket.boundary_source))
        interval = TemporalSlice(
            period_id="development",
            start=boundary["development_start"],
            end=boundary["development_end"],
        )
        _require(
            boundary["dataset_sha256"] == source.phase04.ref.manifest.parquet_sha256
            and interval.end < seal.start
            and bucket.model_dump(mode="json", exclude={"boundary_source"}) in boundary["buckets"],
            "VALIDATION_GATE_CONFIG_INCOMPLETE",
        )


def _policy_binding(
    value: dict[str, Any], source: ResearchHandoff, ref: ArtifactRef, evidence: HorizonEvidence
) -> None:
    h = evidence.horizon_minutes
    tasks, roles = ("direction", "forward_return", "realized_risk"), ("PRIMARY", "FALLBACK")
    expected = {
        "dataset_id": source.phase04.ref.manifest.dataset_id,
        "dataset_sha256": source.phase04.ref.manifest.parquet_sha256,
        "fold_manifest_id": sha256(
            canonical(source.phase04.folds.model_dump(mode="json"))
        ).hexdigest(),
        "fold_manifest_sha256": source.phase04.checksums["fold-manifest.json"],
        "bundle_id": source.outcome(h)["bundle_id"],
        "bundle_sha256": ref.sha256,
        "interface_ref": evidence.generated_interface.sha256,
        "calibration_ref": sha256(
            canonical(
                {
                    role: source.checksums[str(source.units[h, "direction", role].cross_oof)]
                    for role in roles
                }
            )
        ).hexdigest(),
        "processing_ref": sha256(
            canonical(
                [
                    source.checksums[f"{source.units[h, t, r].bundle_relative}/processing.json"]
                    for t in tasks
                    for r in roles
                ]
            )
        ).hexdigest(),
    }
    for role in roles:
        expected[f"{role.lower()}_bundle_ref"] = sha256(
            canonical([source.units[h, task, role].bundle_relative for task in tasks])
        ).hexdigest()
    for lineage in value["input_lineage"]:
        _require(all(lineage[k] == v for k, v in expected.items()), "STRATEGY_POLICY_MISMATCH")
    actual_folds = {f.fold_id: f for f in source.phase04.folds.folds}
    for item in value["folds"]:
        fold = actual_folds[item["fold_id"]]
        expected_fold = DevelopmentFold(
            fold_id=fold.fold_id,
            train_end=fold.train_end,
            validation_start=fold.validation_start,
            validation_end=fold.validation_end,
            sealed_start=source.phase04.seal.start,
        ).model_dump(mode="json")
        _require(
            {k: v for k, v in item.items() if k != "path_id"} == expected_fold,
            "STRATEGY_POLICY_MISMATCH",
        )


def preflight(
    request: EvaluationRequest,
    roots: dict[str, Path],
    *,
    current_revision: str,
    environment_checksum: str,
    revision_clean: bool,
) -> PreflightResult:
    files, issues = _Files(roots), []
    metadata: dict[str, Any] = {}

    def issue(code: str, ref: ArtifactRef | None = None) -> None:
        issues.append(
            PreflightIssue(
                code=code,
                artifact_id=ref.artifact_id if ref else None,
                detail="Metadata prerequisite failed; locked rows remain sealed.",
            )
        )

    if not revision_clean or current_revision != request.code_revision:
        issue("DIRTY_REVISION_NOT_CANONICAL")
    if environment_checksum != request.environment_checksum:
        issue("ENVIRONMENT_CHECKSUM_MISMATCH")
    if not request.candidate_bundles:
        issue("BUNDLE_MANIFEST_MISMATCH", request.phase05)
    if not request.strategy_policies:
        issue("STRATEGY_POLICY_MISMATCH", request.policy_source)
    if request.raw_snapshot is None:
        issue("RAW_STRESS_INPUT_UNAVAILABLE")
    if (
        not request.slices.periods
        or not request.slices.market_buckets
        or not request.stress.scenarios
        or not request.stress.family_raw_kinds
    ):
        issue("VALIDATION_GATE_CONFIG_INCOMPLETE")
    if not {"candidate", "baseline", "direction_only", "return_only"}.issubset(
        request.enabled_comparators
    ):
        issue("COMPARATOR_NOT_FROZEN")
    if not request.comparator_selections:
        issue("COMPARATOR_NOT_FROZEN")
    paths: dict[str, Path] = {}
    for name, filename in (
        ("dataset", "manifest.json"),
        ("phase04", "experiment-manifest.json"),
        ("phase05", "identity.json"),
        ("fold_manifest", "fold-manifest.json"),
        ("policy_source", "strategy_policy_manifest.json"),
    ):
        ref = getattr(request, name)
        try:
            paths[name] = files.ref(ref, filename)
        except (KeyError, OSError, ValueError):
            issue("ARTIFACT_CHECKSUM_MISMATCH", ref)
    source = None
    if {"dataset", "phase04", "phase05", "fold_manifest"}.issubset(paths):
        try:
            for key in ("phase04", "phase05"):
                files.publication(paths[key].parent, completed=key == "phase05")
            source = load_research_handoff(
                paths["dataset"].parent, paths["phase04"].parent, paths["phase05"].parent
            )
            _require(
                paths["fold_manifest"] == paths["phase04"].parent / "fold-manifest.json",
                "FOLD_MANIFEST_MISMATCH",
            )
            dataset = source.phase04.ref.manifest
            for path in sorted(source.phase04.ref.root.iterdir()):
                files.capture(path, "dataset-component")
            horizons = (
                tuple(dataset.horizons_minutes) if request.horizons is None else request.horizons
            )
            symbols = tuple(s.rsplit(":", 1)[-1] for s in dataset.target_instruments)
            universe = symbols if request.universe is None else request.universe
            _require(
                bool(horizons)
                and set(horizons).issubset(dataset.horizons_minutes)
                and len(set(horizons)) == len(horizons),
                "DATASET_MANIFEST_MISMATCH",
            )
            _require(
                universe == symbols and len(set(symbols)) == len(symbols),
                "DATASET_MANIFEST_MISMATCH",
            )
            metadata.update(
                horizons=list(horizons),
                universe=list(universe),
                locked_oos=TemporalSlice(
                    period_id="locked_oos",
                    start=source.phase04.seal.start,
                    end=source.phase04.seal.end,
                ).model_dump(mode="json"),
            )
        except (KeyError, TypeError, OSError, ValueError) as exc:
            issue(getattr(exc, "code", "BUNDLE_MANIFEST_MISMATCH"))
            source = None
    policies: dict[int, tuple[ArtifactRef, dict[str, Any], PolicyConfig]] = {}
    for ref in request.strategy_policies:
        try:
            value, policy = _policy(files, ref)
            _require(policy.config.horizon_minutes not in policies, "STRATEGY_POLICY_MISMATCH")
            policies[policy.config.horizon_minutes] = ref, value, policy
        except (KeyError, TypeError, OSError, ValueError) as exc:
            issue(getattr(exc, "code", "STRATEGY_POLICY_MISMATCH"), ref)
    if source is not None:
        evidence = []
        for ref in request.candidate_bundles:
            try:
                h = _read(files.ref(ref, "horizon.json"))["horizon_minutes"]
                policy_ref, value, policy = policies[h]
                _require(
                    policy.config.universe == tuple(metadata["universe"]),
                    "STRATEGY_POLICY_MISMATCH",
                )
                item = _horizon(files, ref, source, policy_ref, request.slices.mandatory_classes)
                _policy_binding(value, source, ref, item)
                evidence.append(item)
            except (KeyError, TypeError, OSError, ValueError) as exc:
                issue(getattr(exc, "code", "BUNDLE_MANIFEST_MISMATCH"), ref)
        if {e.horizon_minutes for e in evidence} != set(metadata["horizons"]) or len(
            evidence
        ) != len(metadata["horizons"]):
            issue("BUNDLE_MANIFEST_MISMATCH")
        if (
            set(policies) != set(metadata["horizons"])
            or request.policy_source not in request.strategy_policies
        ):
            issue("STRATEGY_POLICY_MISMATCH")
        metadata["horizon_evidence"] = [e.model_dump(mode="json") for e in evidence]
        for check in (_raw, _funding):
            try:
                result = check(files, request, source)
                if result is not None:
                    metadata["raw_snapshot"] = result
            except (KeyError, TypeError, OSError, ValueError) as exc:
                issue(getattr(exc, "code", "EVALUATION_MANIFEST_INVALID"))
        try:
            _declarations(request, source, files, tuple(metadata["horizons"]))
        except (KeyError, TypeError, OSError, ValueError) as exc:
            issue(getattr(exc, "code", "VALIDATION_GATE_CONFIG_INCOMPLETE"))
        try:
            expected_units = {
                (h, task, role)
                for h in metadata["horizons"]
                for task in ("direction", "forward_return", "realized_risk")
                for role in ("PRIMARY", "FALLBACK")
            }
            _require(
                {(s.horizon_minutes, s.task, s.role) for s in request.comparator_selections}
                == expected_units
                and len(request.comparator_selections) == len(expected_units),
                "COMPARATOR_NOT_FROZEN",
            )
            for selection in request.comparator_selections:
                contract = source.units[
                    selection.horizon_minutes, selection.task, selection.role
                ].contract
                _require(
                    _read(files.ref(selection.contract)) == contract.model_dump(mode="json"),
                    "MODEL_INPUT_CONTRACT_MISMATCH",
                )
                selected = _read(files.ref(selection.selection_ref))
                _require(
                    selected == _read(paths["phase04"].parent / "metrics.json"),
                    "COMPARATOR_NOT_FROZEN",
                )
                match = [
                    r
                    for r in selected["references"]
                    if r["unit"]
                    == dict(
                        horizon_minutes=selection.horizon_minutes,
                        task=selection.task,
                        role=selection.role,
                        contract_id=canonical_id(contract),
                    )
                ]
                config = source.phase04.config
                configs = [
                    b.model_copy(
                        update={
                            "seed": config.seed,
                            "minimum_train_rows": config.folds.minimum_train_rows,
                            "minimum_eval_rows": config.folds.minimum_eval_rows,
                        }
                    )
                    for b in baseline_configs(selection.task)
                ]
                _require(
                    len(match) == 1
                    and match[0]["status"] == "REFERENCE_ONLY"
                    and match[0]["baseline"] == selection.config.name
                    and not selection.config.diagnostic
                    and selection.config in configs,
                    "COMPARATOR_NOT_FROZEN",
                )
            metadata["execution_assumptions"] = {
                "costs": source.phase04.config.costs.model_dump(mode="json"),
                "execution_proxy": source.phase04.ref.manifest.execution_proxy,
                "policies": {
                    str(h): p.config.model_dump(mode="json") for h, (_, _, p) in policies.items()
                },
                "funding_available": request.funding_artifact is not None,
            }
        except (KeyError, TypeError, OSError, ValueError) as exc:
            issue(getattr(exc, "code", "COMPARATOR_NOT_FROZEN"))
    checked = None
    refs = tuple(files.refs[k] for k in sorted(files.refs))
    if not issues:
        checked = CheckedEvaluation(
            request=request,
            verified_refs=refs,
            metadata=metadata,
            roots=files.roots,
            status="SOURCES_READY",
        )
    return PreflightResult(
        status="BLOCKED" if issues else "SOURCES_READY",
        issues=tuple(issues),
        checked_refs=refs,
        locked_oos_state="SEALED/NOT_EVALUATED",
        checked=checked,
    )


def checked_evaluation(
    result: PreflightResult, request: EvaluationRequest, roots: dict[str, Path]
) -> CheckedEvaluation:
    if (
        result.status != "SOURCES_READY"
        or result.issues
        or result.checked is None
        or result.checked.request != request
    ):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    fresh = preflight(
        request,
        roots,
        current_revision=request.code_revision,
        environment_checksum=request.environment_checksum,
        revision_clean=True,
    )
    if fresh.checked is None or fresh.checked.metadata != result.checked.metadata:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    return fresh.checked


def freeze_manifest(
    checked: CheckedEvaluation, comparators: FrozenComparatorSet
) -> EvaluationManifest:
    fresh = preflight(
        checked.request,
        checked.roots,
        current_revision=checked.request.code_revision,
        environment_checksum=checked.request.environment_checksum,
        revision_clean=True,
    )
    if fresh.checked is None or fresh.checked.metadata != checked.metadata:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    files = _Files(fresh.checked.roots)
    for ref in fresh.checked.verified_refs:
        files.ref(ref)
    request, metadata = checked.request, checked.model_dump(mode="json")["metadata"]
    try:
        _require(
            comparators.enabled == request.enabled_comparators
            and comparators.deferred == request.deferred_comparators
            and len(comparators.comparators) == len(request.comparator_selections)
            and {c.selection for c in comparators.comparators} == set(request.comparator_selections)
            and len({c.comparator_id for c in comparators.comparators})
            == len(comparators.comparators),
            "COMPARATOR_NOT_FROZEN",
        )
        cutoff = TemporalSlice.model_validate(metadata["locked_oos"]).start
        for comparator in comparators.comparators:
            files.ref(comparator.artifact)
            processing = _read(files.ref(comparator.processing))
            _require(
                comparator.training_cutoff < cutoff
                and processing["schema_version"] == 1
                and processing["selection"] == comparator.selection.model_dump(mode="json")
                and processing["artifact"] == comparator.artifact.model_dump(mode="json")
                and processing["training_cutoff"]
                == comparator.model_dump(mode="json")["training_cutoff"]
                and processing["available_classes"] == list(comparator.available_classes)
                and processing["dropped_columns"] == list(comparator.dropped_columns)
                and processing["fit_population"] == "purged_full_development"
                and processing["fitted"] is True,
                "COMPARATOR_NOT_FROZEN",
            )
            if comparator.selection.task == "direction":
                _require(
                    comparator.available_classes == ("down", "flat", "up"), "COMPARATOR_NOT_FROZEN"
                )
    except (KeyError, TypeError, OSError, ValueError) as exc:
        raise EvaluationError("COMPARATOR_NOT_FROZEN") from exc
    refs = tuple(files.refs[k] for k in sorted(files.refs))
    payload = dict(
        schema_version=1,
        request=request.model_dump(mode="json"),
        locked_oos=metadata["locked_oos"],
        source_snapshots=[r.model_dump(mode="json") for r in refs],
        universe=list(metadata["universe"]),
        horizons=list(metadata["horizons"]),
        horizon_evidence=metadata["horizon_evidence"],
        comparators=comparators.model_dump(mode="json"),
        stress_burst_minutes=list(request.stress.burst_grid(tuple(metadata["horizons"]))),
        simulator_version="phase055_v1",
        accounting_version="constant_notional_v1",
        execution_assumptions=metadata["execution_assumptions"],
        required_predictive_metrics=[
            "log_loss",
            "brier",
            "macro_f1",
            "balanced_accuracy",
            "mae",
            "rmse",
            "bias",
            "correlation",
            "calibration",
        ],
        required_trading_metrics=[
            "daily_net",
            "drawdown",
            "turnover",
            "trades",
            "funding",
            "coverage",
        ],
        degradation_comparators=["fallback", "diagnostic_primary", "baseline", "NO_PREDICTION"],
        artifact_schema_versions={"evaluation": 1, "receipt": 1},
    )
    manifest = EvaluationManifest.from_payload({"evaluation_id": evaluation_id(payload), **payload})
    manifest._provenance = _Proof(
        manifest.evaluation_id, tuple((r, files.roots[r.artifact_id]) for r in refs)
    )
    verify_frozen(manifest)
    return manifest


def verify_frozen(manifest: EvaluationManifest) -> None:
    proof = manifest._provenance
    if (
        not isinstance(proof, _Proof)
        or proof.identity != manifest.evaluation_id
        or evaluation_id(manifest.model_dump(mode="json")) != proof.identity
    ):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    if tuple(r for r, _ in proof.files) != manifest.source_snapshots:
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    for ref, path in proof.files:
        try:
            if not _safe(path).is_file() or file_digest(path) != ref.sha256:
                raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH")
        except OSError as exc:
            raise EvaluationError("ARTIFACT_CHECKSUM_MISMATCH") from exc
