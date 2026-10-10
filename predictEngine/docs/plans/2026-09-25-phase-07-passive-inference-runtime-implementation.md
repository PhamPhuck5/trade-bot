# Kế hoạch triển khai Phase 7 — Passive Inference Runtime

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** Xây runtime inference thụ động, task-aware cho `predictEngine`: bundle công bố chính xác
input từng model cần, orchestrator cung cấp payload, engine đánh giá primary/fallback contract,
chạy direction/return/risk models và trả `PredictionEnvelope` có lineage đủ để audit/replay.

**Architecture:** Mỗi `task × horizon × role` giữ nguyên canonical `ModelInputContract` từ Phase
5–6; Phase 7 không rút gọn chúng thành một contract chung. Requirement planner xuất union của các
task contracts, còn horizon router chỉ chọn fallback khi primary fail vì contracted degradation,
mọi fallback task contract đều pass và condition thuộc validated intersection. Runtime không tự
gọi Historian, exchange, broker hoặc Risk/OMS.

**Binding Phase-3.6 r2 amendment (2026-10-04):** implement two role-specific end-to-end
processing/model pipelines, following
[design](../research/phase-03-6-model-input-contracts/dual-pipeline-design.md).
Pure feature/PIT work may be shared; projection, transform state, estimator, calibration
and uncertainty follow the selected task/horizon/role manifest. This amendment is a plan
requirement, not a claim runtime already implements it.

**Tech Stack:** Python 3.13, Pydantic 2, standard-library
`argparse`/`hashlib`/`json`/`math`/`pathlib`/`time`, Phase 1–3 data/feature contracts, Phase 5
native model/bundle adapters, pytest, Ruff, mypy strict.

**Spec:**

- `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md`
- `predictEngine/docs/specs/2026-09-25-phase-06-locked-oos-validation-backtest-design.md`
- `predictEngine/docs/defect/2026-09-25-phase-01-03-model-driven-input-contract-defects.md`

## Global Constraints

### Execution amendment — 2026-10-10

Execute the seven tasks inline on `feature/predict-engine-phase-07-runtime`, based on
Phase-6 HEAD `11e0e85`. The approved design and user's instruction authorize implementation
and adaptation; this amendment preserves its routing/admission semantics.

- Reuse `experiments.contracts.ModelInputContract` verbatim, including uppercase roles,
  canonical IDs, mandatory classes and predictor order. The older illustrative contract
  definitions below are superseded by the implemented Phase-4/5 contract.
- Add runtime processing bindings alongside canonical contracts, never rewrite trained
  contracts. Native identity transforms, calibration, anomaly and fusion reuse Phase-5
  adapters; only the selected role executes these artifacts.
- Reuse the canonical partial-window/bounded-delay material classes and their intersections,
  including combined conditions; do not collapse a combination into an invented condition.
- Local activation descriptors bind Phase-5 bundles to immutable Phase-6 metadata receipts.
  Metadata admission precedes native model loading. `describe` reads verified metadata only;
  it does not read prediction tables, raw batches, datasets or model binaries into estimators.
- PRIMARY_ONLY_VALIDATED requires explicit restricted diagnostic admission. Real source
  handoff is currently BLOCKED; controlled fixture evidence certifies runtime software only.
  No retraining, OOS unlock, repair of old publications or automatic promotion is authorized.
- Existing PIT/processing/loaders are reused, with focused regression coverage. The inherited
  Phase-6 full suite already passed 718 tests; Phase-7 final verification reruns the full suite.

- Phase 7 chỉ bắt đầu sau khi Phase 5 tạo loadable `HorizonPredictionBundle` và Phase 6 gắn
  `OOS_VALIDATED_CANDIDATE` hoặc `PRIMARY_ONLY_VALIDATED` theo horizon.
- Full V1 serving requires a validated primary/fallback pair and the required operating
  classes. PRIMARY_ONLY_VALIDATED admission is explicitly restricted diagnostic/research
  mode, not full acceptance or implicit deployment/promotion approval.
- `predictEngine` sở hữu model input semantics; orchestrator chỉ transport/materialize payload
  theo generated interface.
- Không có Historian/exchange/broker/database client, polling, scheduler hoặc archive-path reader.
- Không có global fixed feature/source list. Feature/provider mới cần implementation registry và
  contract version mới; unknown implementation fail bằng stable reason.
- Một horizon có ba task `direction`, `forward_return`, `realized_risk`; từng task/role có thể dùng
  pipeline, predictors, freshness và coverage policy khác nhau.
- Horizon requirements là deterministic union của task/anomaly contracts.
- Primary chỉ chạy khi mọi primary task contract pass.
- Fallback chỉ chạy khi primary fail vì contracted degradation, mọi fallback task contract pass,
  condition thuộc validated horizon intersection và bundle không phải `PRIMARY_ONLY_VALIDATED`.
- Primary inference/artifact/schema/programming failure không bao giờ kích hoạt fallback.
- Global Phase 2 `quality_tier/gap_profile` chỉ được ghi diagnostics; không chọn model role.
- Runtime lỏng với request đến muộn theo config, nhưng không cho record sau effective `as_of` lọt
  vào feature. Future clock-skew tolerance phải clamp cutoff về `received_at`.
- Raw data không bắt buộc. Contract có thể yêu cầu raw observation, statistics từ observation thật
  hoặc kết hợp cả hai.
- Output phải finite. Direction probability theo thứ tự `DOWN/FLAT/UP`, mỗi giá trị thuộc `[0,1]`
  và tổng bằng `1` trong tolerance.
- Một horizon lỗi không làm mất kết quả horizon khác.
- Audit local là best-effort; audit lỗi chỉ thêm warning và không đổi prediction hợp lệ.
- Output không chứa quantity, leverage, order type hoặc broker instruction.
- Runtime cá nhân: không thêm auth, tenancy, distributed lock, service discovery, idempotency
  cache, hot reload hoặc production web server.
- CPU là canonical inference path; CUDA không là dependency runtime.

## File Structure

```text
predictEngine/
├── src/predict_engine/
│   ├── models/bundles.py              # Phase 5 loader/adapter public boundary
│   └── runtime/
│       ├── __init__.py                # Public in-process API
│       ├── contracts.py               # Request/result + canonical contract types
│       ├── config.py                  # Lateness, clock-skew, health and audit policies
│       ├── bundles.py                 # Task-aware bundle catalog/protocol
│       ├── requirements.py            # Contract publication and deterministic union
│       ├── features.py                # Pipeline, projection and contract assessment
│       ├── health.py                  # Request-time/advisory-health gates
│       ├── routing.py                 # Pure role router
│       ├── service.py                 # Per-horizon orchestration and task fusion
│       ├── audit.py                   # Optional canonical JSONL audit
│       └── cli.py                     # Thin local JSON adapter
└── tests/
    ├── support/runtime.py
    ├── unit/runtime/
    │   ├── test_contracts.py
    │   ├── test_bundles_requirements.py
    │   ├── test_features.py
    │   ├── test_health_routing.py
    │   ├── test_service.py
    │   ├── test_audit.py
    │   └── test_cli.py
    └── integration/test_phase_seven_runtime.py
```

## Review Focus

1. Ba task dùng ba contract/pipeline khác nhau: planner union đủ nhưng service project ba vectors.
2. Một primary task degradation trong khi hai task pass: chỉ route cả horizon sang fallback khi
   cả ba fallback contracts pass và condition đã validate.
3. `PRIMARY_ONLY_VALIDATED` không có fallback artifact: degradation trả `NO_PREDICTION`, không
   `KeyError` và không load fallback.
4. Future `as_of` trong clock-skew tolerance: effective cutoff clamp về `received_at`.
5. Một horizon input/bundle/model lỗi: horizon đó fail closed, horizon khác vẫn chạy; primary error
   không gọi fallback.
6. CORE14/21 primary and ROBUST8 fallback use independent processing/fitted state; invalid
   role swaps fail closed. Reusing pure market_v1 builders does not merge model pipelines.
7. Known negative/NaN/Inf ages, invalid/null masks or nonfinite/out-of-range coverage are
   INVALID, not degradation; no fallback activation to hide structural corruption.

## r2 task deltas — mandatory additions to the implementation steps below

- Task 1/2: bind each role processing manifest/checksum to contract/task/horizon/role;
  validate input/output projection and transform-or-identity references. Publish full typed
  input union without making primary-only diagnostic admission count as paired completion.
- Task 3: test and implement distinct primary/fallback projections/configs (14/21 vs 32 is
  a proposed fixture, not fixed allowlist). Cache only identical pure derivations keyed by
  complete PipelineSpec; preserve original health through numerical transforms.
- Task 3 Step 5: before freshness/coverage comparison, validate masks/value consistency,
  finite observed values, finite/nonnegative known ages, finite [0,1] coverage and observed
  age presence. Missing map keys are INVALID, not coverage=0 degradation. The evaluator
  example below predates r2; these guards must be added with failing tests before reuse.
- Task 4/5: primary→fallback only for validated data degradation; primary/fallback→primary
  recovery at next eligible decision. Execute only selected role models/transforms/calibrators;
  malformed/incompatible artifacts or model errors remain errors, never cross-role recovery.
- Final integration/acceptance: demonstrate both pipelines, supported window-gap and bounded
  delay cases, role recovery, output/replay parity and restricted primary-only admission.
  Primary-only tests below are negative/partial-mode coverage, not full V1 completion tests.

---

### Task 1: Định nghĩa task-aware runtime contracts và policy

**Files:**

- Create: `predictEngine/src/predict_engine/runtime/contracts.py`
- Create: `predictEngine/src/predict_engine/runtime/config.py`
- Test: `predictEngine/tests/unit/runtime/test_contracts.py`

**Interfaces:**

- Consumes: `InstrumentKey`, `MarketDataBatch`, `FeatureFamily`, `FeatureQualityTier`, `GapProfile`,
  `FrozenJsonObject`, `UtcDateTime`.
- Produces: `TaskName`, `ModelRole`, `ModelInputContract`, `PredictionRequest`,
  `TaskPredictions`, `HorizonPredictionResult`, `PredictionEnvelope`, `RuntimePolicy`.

- [ ] **Step 1: Viết failing contract tests**

```python
def model_contract(*, task, horizon, role) -> ModelInputContract:
    return ModelInputContract(
        contract_id=f"{task}:{horizon}:{role}",
        schema_version="model_input_contract_v1",
        checksum="0" * 64,
        task=task,
        horizon_minutes=horizon,
        role=role,
        pipeline=PipelineSpec(
            implementation_id="market",
            version="market_v1",
            config={"version": "market_v1"},
        ),
        predictor_columns=(
            PredictorColumnSpec(
                name="f__return_1m",
                dtype="float64",
                nullable=False,
            ),
        ),
        input_requirements=(),
        feature_rules=(
            FeatureRule(
                name="return_1m",
                family=FeatureFamily.RETURN,
                violation_condition="partial_core_window",
            ),
        ),
        anchor_maximum_age_seconds=300,
        anchor_violation_condition="partial_core_window",
    )


def test_model_contract_identity_is_task_horizon_role_specific() -> None:
    contract = model_contract(
        task=TaskName.DIRECTION,
        horizon=15,
        role=ModelRole.PRIMARY,
    )
    assert (contract.task, contract.horizon_minutes, contract.role) == (
        TaskName.DIRECTION,
        15,
        ModelRole.PRIMARY,
    )


def test_prediction_request_rejects_duplicate_or_unsorted_horizons() -> None:
    with pytest.raises(ValidationError, match="horizons_must_be_positive_sorted_unique"):
        prediction_request(horizons_minutes=(15, 5, 15))


def test_task_predictions_reject_invalid_probabilities() -> None:
    with pytest.raises(ValidationError):
        TaskPredictions(
            direction_probabilities=(0.7, float("nan"), 0.3),
            expected_forward_return=0.01,
            predicted_realized_risk=0.02,
            fused_score=0.2,
        )
    with pytest.raises(ValidationError):
        TaskPredictions(
            direction_probabilities=(0.8, 0.4, 0.1),
            expected_forward_return=0.01,
            predicted_realized_risk=0.02,
            fused_score=0.2,
        )


def test_runtime_default_allows_late_request_but_not_future_cutoff() -> None:
    policy = RuntimePolicy()
    assert policy.maximum_request_delay_seconds is None
    assert policy.late_request_action is LateRequestAction.WARN
    assert policy.maximum_future_skew_seconds == 0
```

- [ ] **Step 2: Chạy test để xác nhận RED**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_contracts.py -v
```

Expected: FAIL vì package runtime chưa tồn tại.

- [ ] **Step 3: Implement canonical contract identity, requirements và rules**

Create `runtime/contracts.py` với các types sau:

```python
from __future__ import annotations

from enum import StrEnum
from math import isclose, isfinite

from pydantic import Field, field_validator, model_validator

from predict_engine.data import InstrumentKey, MarketDataBatch
from predict_engine.data.contracts import FrozenJsonObject, FrozenModel, UtcDateTime
from predict_engine.features import FeatureFamily, FeatureQualityTier, GapProfile


class TaskName(StrEnum):
    DIRECTION = "direction"
    FORWARD_RETURN = "forward_return"
    REALIZED_RISK = "realized_risk"


class ModelRole(StrEnum):
    PRIMARY = "primary"
    FALLBACK = "fallback"


class ValidationStatus(StrEnum):
    OOS_VALIDATED_CANDIDATE = "oos_validated_candidate"
    PRIMARY_ONLY_VALIDATED = "primary_only_validated"


class PredictionStatus(StrEnum):
    PREDICTED = "predicted"
    NO_PREDICTION = "no_prediction"
    FAILED = "failed"


class HealthState(StrEnum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNKNOWN = "unknown"
    UNSAFE = "unsafe"


class AnomalyState(StrEnum):
    NORMAL = "normal"
    SUSPICIOUS = "suspicious"
    UNSAFE = "unsafe"


class PipelineSpec(FrozenModel):
    implementation_id: str = Field(min_length=1)
    version: str = Field(min_length=1)
    config: FrozenJsonObject


class InputRequirementSpec(FrozenModel):
    requirement_id: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    schema_version: str = Field(min_length=1)
    parameters: FrozenJsonObject


class PredictorColumnSpec(FrozenModel):
    name: str = Field(min_length=1)
    dtype: str = Field(pattern="^float64$")
    shape: tuple[int, ...] = ()
    nullable: bool


class FeatureRule(FrozenModel):
    name: str = Field(min_length=1)
    family: FeatureFamily
    allow_missing: bool = False
    maximum_age_seconds: float | None = Field(default=None, ge=0)
    minimum_coverage: float = Field(default=0.0, ge=0, le=1)
    violation_condition: str = Field(min_length=1)


class ModelInputContract(FrozenModel):
    contract_id: str = Field(min_length=1)
    schema_version: str = Field(min_length=1)
    checksum: str = Field(pattern="^[0-9a-f]{64}$")
    task: TaskName
    horizon_minutes: int = Field(gt=0)
    role: ModelRole
    pipeline: PipelineSpec
    predictor_columns: tuple[PredictorColumnSpec, ...]
    input_requirements: tuple[InputRequirementSpec, ...]
    feature_rules: tuple[FeatureRule, ...]
    anchor_maximum_age_seconds: float = Field(gt=0)
    anchor_violation_condition: str = Field(min_length=1)
    supported_conditions: frozenset[str] = frozenset()
    multiple_degradation_condition: str | None = None

    @model_validator(mode="after")
    def validate_unique_content(self) -> "ModelInputContract":
        columns = tuple(item.name for item in self.predictor_columns)
        rules = tuple(item.name for item in self.feature_rules)
        requirements = tuple(item.requirement_id for item in self.input_requirements)
        if not columns or len(columns) != len(set(columns)):
            raise ValueError("predictor_columns_invalid")
        if len(rules) != len(set(rules)):
            raise ValueError("feature_rules_duplicate")
        if len(requirements) != len(set(requirements)):
            raise ValueError("input_requirements_duplicate")
        return self
```

- [ ] **Step 4: Implement request and finite output contracts**

Append to `runtime/contracts.py`:

```python
class OpaqueSourceRef(FrozenModel):
    artifact_id: str = Field(min_length=1)
    schema_version: str = Field(min_length=1)
    checksum: str = Field(pattern="^[0-9a-f]{64}$")


class PredictionRequest(FrozenModel):
    request_id: str | None = None
    instrument: InstrumentKey
    as_of: UtcDateTime
    horizons_minutes: tuple[int, ...]
    batches: tuple[MarketDataBatch, ...]
    source_refs: tuple[OpaqueSourceRef, ...] = ()
    health_state: HealthState = HealthState.UNKNOWN
    expected_bundle_ids: dict[int, str] = Field(default_factory=dict)

    @field_validator("horizons_minutes")
    @classmethod
    def validate_horizons(cls, value: tuple[int, ...]) -> tuple[int, ...]:
        if not value or value != tuple(sorted(set(value))) or any(item <= 0 for item in value):
            raise ValueError("horizons_must_be_positive_sorted_unique")
        return value


class DirectionTaskOutput(FrozenModel):
    probabilities: tuple[float, float, float]

    @model_validator(mode="after")
    def validate_probabilities(self) -> "DirectionTaskOutput":
        if not all(isfinite(item) and 0 <= item <= 1 for item in self.probabilities):
            raise ValueError("direction_probability_invalid")
        if not isclose(sum(self.probabilities), 1.0, abs_tol=1e-6):
            raise ValueError("direction_probability_sum_invalid")
        return self


class ReturnTaskOutput(FrozenModel):
    expected_forward_return: float

    @field_validator("expected_forward_return")
    @classmethod
    def validate_return(cls, value: float) -> float:
        if not isfinite(value):
            raise ValueError("return_prediction_non_finite")
        return value


class RiskTaskOutput(FrozenModel):
    predicted_realized_risk: float = Field(ge=0)

    @field_validator("predicted_realized_risk")
    @classmethod
    def validate_risk(cls, value: float) -> float:
        if not isfinite(value):
            raise ValueError("risk_prediction_non_finite")
        return value


TaskOutput = DirectionTaskOutput | ReturnTaskOutput | RiskTaskOutput


class TaskPredictions(FrozenModel):
    direction_class_order: tuple[str, str, str] = ("DOWN", "FLAT", "UP")
    direction_probabilities: tuple[float, float, float]
    expected_forward_return: float
    predicted_realized_risk: float = Field(ge=0)
    fused_score: float = Field(ge=-1, le=1)

    @model_validator(mode="after")
    def validate_finite_outputs(self) -> "TaskPredictions":
        if self.direction_class_order != ("DOWN", "FLAT", "UP"):
            raise ValueError("direction_class_order_invalid")
        values = (
            *self.direction_probabilities,
            self.expected_forward_return,
            self.predicted_realized_risk,
            self.fused_score,
        )
        if not all(isfinite(item) for item in values):
            raise ValueError("prediction_output_non_finite")
        if any(item < 0 or item > 1 for item in self.direction_probabilities):
            raise ValueError("direction_probability_out_of_range")
        if not isclose(sum(self.direction_probabilities), 1.0, abs_tol=1e-6):
            raise ValueError("direction_probability_sum_invalid")
        return self


class TaskModelLineage(FrozenModel):
    task: TaskName
    role: ModelRole
    model_version: str
    contract_id: str
    contract_checksum: str
    pipeline_implementation_id: str
    pipeline_version: str


class FeatureDiagnostics(FrozenModel):
    pipeline_implementation_id: str
    pipeline_version: str
    quality_tier: FeatureQualityTier
    gap_profile: GapProfile


class HorizonPredictionResult(FrozenModel):
    horizon_minutes: int = Field(gt=0)
    status: PredictionStatus
    bundle_id: str | None = None
    latency_ms: float = Field(ge=0)
    reason: str | None = None
    selected_model_role: ModelRole | None = None
    selected_condition: str | None = None
    task_lineage: tuple[TaskModelLineage, ...] = ()
    feature_diagnostics: tuple[FeatureDiagnostics, ...] = ()
    anomaly_state: AnomalyState | None = None
    anomaly_version: str | None = None
    fusion_version: str | None = None
    predictions: TaskPredictions | None = None
    warnings: tuple[str, ...] = ()


class PredictionEnvelope(FrozenModel):
    request_id: str
    instrument: InstrumentKey
    requested_as_of: UtcDateTime
    effective_as_of: UtcDateTime
    generated_at: UtcDateTime
    input_fingerprint: str = Field(pattern="^[0-9a-f]{64}$")
    source_refs: tuple[OpaqueSourceRef, ...]
    results: tuple[HorizonPredictionResult, ...]
    audit_status: str
    warnings: tuple[str, ...] = ()
```

- [ ] **Step 5: Implement availability-oriented config**

Create `runtime/config.py`:

```python
from enum import StrEnum

from pydantic import Field

from predict_engine.data.contracts import FrozenModel


class LateRequestAction(StrEnum):
    WARN = "warn"
    BLOCK = "block"


class RuntimePolicy(FrozenModel):
    maximum_request_delay_seconds: int | None = Field(default=None, ge=0)
    late_request_action: LateRequestAction = LateRequestAction.WARN
    maximum_future_skew_seconds: int = Field(default=0, ge=0)
    block_unknown_health: bool = False
    audit_enabled: bool = True
```

- [ ] **Step 6: Chạy tests và commit**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_contracts.py -v
uv run ruff check src tests
uv run mypy src
git add src/predict_engine/runtime/contracts.py src/predict_engine/runtime/config.py tests/unit/runtime/test_contracts.py
git commit -m "feat(predict-engine): define task-aware runtime contracts"
```

Expected: tests/static checks PASS.

### Task 2: Load task-aware bundles và publish extensible requirements

**Files:**

- Modify: `predictEngine/src/predict_engine/models/bundles.py`
- Create: `predictEngine/src/predict_engine/runtime/bundles.py`
- Create: `predictEngine/src/predict_engine/runtime/requirements.py`
- Create: `predictEngine/tests/support/runtime.py`
- Test: `predictEngine/tests/unit/runtime/test_bundles_requirements.py`

**Interfaces:**

- Consumes: Phase 5 bundle, Phase 6 status, `ModelInputContract`.
- Produces: `LoadedHorizonBundle`, `HorizonBundleCapabilities`, `BundleCatalog`,
  `RequirementRequest`, `InputRequirementManifest`, `RequirementPlanner.describe()`.

- [ ] **Step 1: Viết failing bundle/requirement tests**

```python
def test_bundle_preserves_contract_per_task_and_role() -> None:
    bundle = fake_bundle(direction_pipeline="market_v1", return_pipeline="market_v2")
    contracts = bundle.capabilities.contracts
    assert contracts[TaskName.DIRECTION][ModelRole.PRIMARY].pipeline.version == "market_v1"
    assert contracts[TaskName.FORWARD_RETURN][ModelRole.PRIMARY].pipeline.version == "market_v2"


def test_requirement_union_binds_request_instrument_and_deduplicates() -> None:
    manifest = RequirementPlanner(catalog_with_5m_bundle()).describe(
        RequirementRequest(instrument=BTC, horizons_minutes=(5,))
    )
    ids = tuple(item.resolved_requirement_id for item in manifest.materialization_union)
    assert len(ids) == len(set(ids))
    assert all(item.instrument == BTC for item in manifest.materialization_union)


def test_primary_only_bundle_does_not_require_fallback_contracts() -> None:
    bundle = fake_bundle(
        status=ValidationStatus.PRIMARY_ONLY_VALIDATED,
        include_fallback=False,
    )
    assert BundleCatalog.from_loaded((bundle,)).get_optional(5) is bundle


def test_unknown_requirement_kind_rejects_bundle_before_activation() -> None:
    with pytest.raises(ValueError, match="MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE"):
        BundleCatalog.from_loaded((fake_bundle(requirement_kind="unknown_v9"),))
```

- [ ] **Step 2: Chạy test để xác nhận RED**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_bundles_requirements.py -v
```

Expected: FAIL vì catalog/requirement planner chưa tồn tại.

- [ ] **Step 3: Implement bundle topology và loader boundary**

Create `runtime/bundles.py`:

```python
from typing import Protocol

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenModel
from predict_engine.runtime.contracts import (
    AnomalyState,
    ModelInputContract,
    ModelRole,
    PipelineSpec,
    PredictorColumnSpec,
    InputRequirementSpec,
    TaskOutput,
    TaskName,
    ValidationStatus,
)

REQUIRED_TASKS = frozenset(TaskName)
SUPPORTED_REQUIREMENT_KINDS = frozenset({"market_series_v1"})


class AnomalyInputContract(FrozenModel):
    contract_id: str = Field(min_length=1)
    checksum: str = Field(pattern="^[0-9a-f]{64}$")
    role: ModelRole
    pipeline: PipelineSpec
    predictor_columns: tuple[PredictorColumnSpec, ...]
    input_requirements: tuple[InputRequirementSpec, ...]
    detector_version: str = Field(min_length=1)


class AnomalyDecision(FrozenModel):
    state: AnomalyState
    score: float | None = None
    reasons: tuple[str, ...] = ()


class HorizonBundleCapabilities(FrozenModel):
    bundle_id: str = Field(min_length=1)
    horizon_minutes: int = Field(gt=0)
    validation_status: ValidationStatus
    contracts: dict[TaskName, dict[ModelRole, ModelInputContract]]
    model_versions: dict[TaskName, dict[ModelRole, str]]
    anomaly_contracts: dict[ModelRole, AnomalyInputContract]
    supported_fallback_conditions: frozenset[str] = frozenset()
    multiple_degradation_condition: str | None = None
    fusion_version: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_topology(self) -> "HorizonBundleCapabilities":
        if set(self.contracts) != REQUIRED_TASKS:
            raise ValueError("required_task_contracts_missing")
        for task, roles in self.contracts.items():
            primary = roles.get(ModelRole.PRIMARY)
            if primary is None:
                raise ValueError("primary_task_contract_missing")
            if primary.task is not task or primary.horizon_minutes != self.horizon_minutes:
                raise ValueError("task_contract_identity_mismatch")
            for contract in roles.values():
                if any(column.shape != () for column in contract.predictor_columns):
                    raise ValueError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")
                columns = {column.name: column for column in contract.predictor_columns}
                for rule in contract.feature_rules:
                    if rule.allow_missing:
                        value = columns.get(f"f__{rule.name}")
                        if f"m__{rule.name}" not in columns or value is None or not value.nullable:
                            raise ValueError("fallback_missing_mask_contract_invalid")
            if task not in self.model_versions or not set(roles) <= set(self.model_versions[task]):
                raise ValueError("task_model_version_missing")
        if ModelRole.PRIMARY not in self.anomaly_contracts:
            raise ValueError("primary_anomaly_contract_missing")
        if self.validation_status is ValidationStatus.OOS_VALIDATED_CANDIDATE:
            condition_sets = []
            for task in TaskName:
                fallback = self.contracts[task].get(ModelRole.FALLBACK)
                if fallback is None:
                    raise ValueError("validated_fallback_task_contract_missing")
                condition_sets.append(fallback.supported_conditions)
            if ModelRole.FALLBACK not in self.anomaly_contracts:
                raise ValueError("fallback_anomaly_contract_missing")
            if not self.supported_fallback_conditions <= frozenset.intersection(*condition_sets):
                raise ValueError("fallback_condition_intersection_invalid")
        elif self.supported_fallback_conditions:
            raise ValueError("primary_only_bundle_declares_fallback")
        return self


class LoadedHorizonBundle(Protocol):
    @property
    def capabilities(self) -> HorizonBundleCapabilities:
        raise NotImplementedError

    def predict_task(
        self, task: TaskName, role: ModelRole, predictors: tuple[float, ...]
    ) -> TaskOutput:
        raise NotImplementedError

    def score_anomaly(
        self, role: ModelRole, predictors: tuple[float, ...]
    ) -> AnomalyDecision:
        raise NotImplementedError

    def fuse(self, role: ModelRole, task_outputs: dict[TaskName, TaskOutput]) -> float:
        raise NotImplementedError


class BundleCatalog:
    def __init__(self, bundles: dict[int, LoadedHorizonBundle]) -> None:
        self._bundles = dict(bundles)

    @classmethod
    def from_loaded(cls, values: tuple[LoadedHorizonBundle, ...]) -> "BundleCatalog":
        bundles = {}
        for bundle in values:
            capabilities = bundle.capabilities
            if capabilities.horizon_minutes in bundles:
                raise ValueError("duplicate_active_horizon")
            for roles in capabilities.contracts.values():
                for contract in roles.values():
                    kinds = {item.kind for item in contract.input_requirements}
                    if not kinds <= SUPPORTED_REQUIREMENT_KINDS:
                        raise ValueError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")
            for anomaly in capabilities.anomaly_contracts.values():
                kinds = {item.kind for item in anomaly.input_requirements}
                if not kinds <= SUPPORTED_REQUIREMENT_KINDS:
                    raise ValueError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")
            bundles[capabilities.horizon_minutes] = bundle
        return cls(bundles)

    def get_optional(self, horizon_minutes: int) -> LoadedHorizonBundle | None:
        return self._bundles.get(horizon_minutes)
```

`models.bundles.load_horizon_bundle(path)` phải verify bundle/contract/model/anomaly/fusion
checksums trước khi trả `LoadedHorizonBundle`; loader không query network hoặc tự thay artifact.

- [ ] **Step 4: Implement requirement publication và union**

Create `runtime/requirements.py` với exact public types/functions:

```python
class RequirementRequest(FrozenModel):
    instrument: InstrumentKey
    horizons_minutes: tuple[int, ...]


class ResolvedInputRequirement(FrozenModel):
    resolved_requirement_id: str
    kind: str
    schema_version: str
    instrument: InstrumentKey
    parameters: FrozenJsonObject


class InputRequirementManifest(FrozenModel):
    request: RequirementRequest
    bundle_ids: dict[int, str]
    contracts: dict[int, dict[TaskName, dict[ModelRole, ModelInputContract]]]
    materialization_union: tuple[ResolvedInputRequirement, ...]
```

`RequirementRequest.horizons_minutes` dùng cùng validator positive/sorted/unique của
`PredictionRequest`. Implement resolver:

```python
def resolve_requirement(requirement, instrument):
    parameters = dict(requirement.parameters)
    binding = parameters.pop("instrument_binding", "request")
    if binding == "request":
        resolved_instrument = instrument
    elif binding == "explicit":
        resolved_instrument = InstrumentKey.model_validate(parameters.pop("instrument"))
    else:
        raise ValueError("input_requirement_instrument_binding_invalid")
    identity = {
        "kind": requirement.kind,
        "schema_version": requirement.schema_version,
        "instrument": resolved_instrument.model_dump(mode="json"),
        "parameters": parameters,
    }
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"))
    return ResolvedInputRequirement(
        resolved_requirement_id=hashlib.sha256(encoded.encode()).hexdigest(),
        kind=requirement.kind,
        schema_version=requirement.schema_version,
        instrument=resolved_instrument,
        parameters=parameters,
    )
```

`RequirementPlanner.describe()` phải resolve requirements của mọi task/role và anomaly contract,
deduplicate theo `resolved_requirement_id`, sort ID trước khi tạo tuple và giữ nguyên nested
contract map trong manifest.

- [ ] **Step 5: Chạy tests và commit**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_bundles_requirements.py -v
uv run ruff check src tests
uv run mypy src
git add src/predict_engine/models/bundles.py src/predict_engine/runtime/bundles.py src/predict_engine/runtime/requirements.py tests/support/runtime.py tests/unit/runtime/test_bundles_requirements.py
git commit -m "feat(predict-engine): publish task-aware bundle requirements"
```

Expected: PASS; manifest không chứa Historian endpoint/query/cursor/retry.

### Task 3: Build features, project per-task vectors và assess contracts

**Files:**

- Create: `predictEngine/src/predict_engine/runtime/features.py`
- Test: `predictEngine/tests/unit/runtime/test_features.py`

**Interfaces:**

- Consumes: request batches, `PipelineSpec`, `ModelInputContract`, `HorizonBundleCapabilities`.
- Produces: `FeaturePipelineRegistry`, `RuntimeFeatureAssembler`, `PredictorProjector`,
  `ContractEvaluator`, `HorizonInputAssessor`, `HorizonInputAssessment`.

- [ ] **Step 1: Viết failing tests cho task-specific pipelines và model-relative assessment**

```python
def test_three_tasks_can_build_and_project_different_vectors() -> None:
    rows = assembler().build_required(
        batches=full_batches(),
        instrument=BTC,
        as_of=AS_OF,
        pipelines=(market_v1_spec(), market_v2_spec()),
    )
    vectors = project_primary_tasks(rows, mixed_pipeline_capabilities())
    assert set(vectors) == set(TaskName)
    assert len(vectors[TaskName.DIRECTION]) != len(vectors[TaskName.FORWARD_RETURN])


def test_missing_unused_global_feature_keeps_all_primary_contracts_passed() -> None:
    result = HorizonInputAssessor().assess(
        rows_with_missing_funding(),
        capabilities_without_funding_predictor(),
    )
    assert result.all_primary_passed is True
    assert result.selected_condition is None


def test_one_primary_task_degradation_requires_all_fallback_tasks_to_pass() -> None:
    result = HorizonInputAssessor().assess(
        rows_with_missing_funding(),
        capabilities_with_funding_direction_only(),
    )
    assert result.all_primary_passed is False
    assert result.primary_failure_kind is ContractFailureKind.DEGRADATION
    assert result.selected_condition == "missing_funding"
    assert result.all_fallback_passed is True


def test_primary_only_bundle_never_reads_missing_fallback_contract() -> None:
    result = HorizonInputAssessor().assess(
        rows_with_missing_funding(),
        primary_only_capabilities(),
    )
    assert result.all_primary_passed is False
    assert result.all_fallback_passed is False
    assert result.reasons[-1] == "fallback_not_present"


def test_global_tier_does_not_override_contract_result() -> None:
    result = HorizonInputAssessor().assess(
        globally_degraded_rows_with_complete_contracted_inputs(),
        minimal_feature_capabilities(),
    )
    assert result.all_primary_passed is True
```

- [ ] **Step 2: Chạy tests để xác nhận RED**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_features.py -v
```

Expected: FAIL vì `runtime.features` chưa tồn tại.

Các unit test dùng registry inject hai deterministic factories `market_v1` và
`test_market_v2`; không yêu cầu implement production `market_v2` trong Phase 7.

- [ ] **Step 3: Implement pipeline registry và request-local feature cache**

Create `runtime/features.py`:

```python
from collections.abc import Callable
from enum import StrEnum
from math import isfinite

from predict_engine.data import InstrumentKey, MarketDataBatch
from predict_engine.data.contracts import FrozenModel
from predict_engine.features import FeaturePipeline, FeatureRow, FeatureSetConfig, PointInTimeView
from predict_engine.runtime.contracts import (
    ModelInputContract,
    ModelRole,
    PipelineSpec,
    PredictorColumnSpec,
    TaskName,
)


type PipelineFactory = Callable[[dict[str, object]], FeaturePipeline]


class FeaturePipelineRegistry:
    def __init__(self, factories: dict[tuple[str, str], PipelineFactory]) -> None:
        self._factories = dict(factories)

    @classmethod
    def default(cls) -> "FeaturePipelineRegistry":
        return cls(
            {
                ("market", "market_v1"): lambda config: FeaturePipeline(
                    FeatureSetConfig.model_validate(config)
                )
            }
        )

    def create(self, spec: PipelineSpec) -> FeaturePipeline:
        try:
            factory = self._factories[(spec.implementation_id, spec.version)]
        except KeyError:
            raise ValueError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE") from None
        return factory(dict(spec.config))


def pipeline_key(spec: PipelineSpec) -> tuple[str, str, str]:
    config = json.dumps(dict(spec.config), sort_keys=True, separators=(",", ":"))
    return (spec.implementation_id, spec.version, config)


class RuntimeFeatureAssembler:
    def __init__(self, registry: FeaturePipelineRegistry) -> None:
        self._registry = registry

    def build_required(
        self,
        *,
        batches: tuple[MarketDataBatch, ...],
        instrument: InstrumentKey,
        as_of: datetime,
        pipelines: tuple[PipelineSpec, ...],
    ) -> dict[tuple[str, str, str], FeatureRow]:
        view = PointInTimeView()
        for batch in batches:
            view.ingest(batch)
        rows = {}
        unique = {pipeline_key(item): item for item in pipelines}
        for key in sorted(unique):
            spec = unique[key]
            row = self._registry.create(spec).build(view, instrument, as_of)
            if row.feature_set_version != spec.version:
                raise ValueError("feature_set_version_mismatch")
            rows[key] = row
        return rows
```

Imports thực tế phải gồm `json` và `datetime`. Registry hiện chỉ đăng ký `market_v1`; thêm pipeline
sau này là thêm factory + tests, không sửa contract envelope hoặc router.

- [ ] **Step 4: Implement exact predictor projection**

```python
class PredictorProjector:
    def project(
        self,
        row: FeatureRow,
        columns: tuple[PredictorColumnSpec, ...],
    ) -> tuple[float, ...]:
        available = {
            **{f"f__{key}": value for key, value in row.values.items()},
            **{f"m__{key}": float(value) for key, value in row.missing.items()},
            **{
                f"a__{key}": float("nan") if value is None else value
                for key, value in row.ages_seconds.items()
            },
            **{f"c__{key}": value for key, value in row.feature_coverage.items()},
            **{
                f"fc__{key.value}": value
                for key, value in row.family_coverage.items()
            },
        }
        output = []
        for column in columns:
            if column.name not in available:
                raise ValueError(f"MODEL_INPUT_CONTRACT_MISMATCH:{column.name}")
            value = available[column.name]
            if not column.nullable and not isfinite(value):
                raise ValueError(f"MODEL_INPUT_CONTRACT_MISMATCH:{column.name}")
            output.append(value)
        return tuple(output)
```

- [ ] **Step 5: Implement contract evaluator with degradation/invalid separation**

```python
class ContractFailureKind(StrEnum):
    NONE = "none"
    DEGRADATION = "degradation"
    INVALID = "invalid"


class ContractAssessment(FrozenModel):
    passed: bool
    failure_kind: ContractFailureKind
    conditions: frozenset[str] = frozenset()
    reasons: tuple[str, ...] = ()


class ContractEvaluator:
    def evaluate(
        self,
        row: FeatureRow,
        contract: ModelInputContract,
    ) -> ContractAssessment:
        if row.anchor_time is None:
            return ContractAssessment(
                passed=False,
                failure_kind=ContractFailureKind.INVALID,
                reasons=("price_time_anchor_missing",),
            )
        anchor_age = (row.as_of - row.anchor_time).total_seconds()
        if anchor_age < 0:
            return ContractAssessment(
                passed=False,
                failure_kind=ContractFailureKind.INVALID,
                reasons=("price_time_anchor_in_future",),
            )
        conditions = set()
        reasons = []
        if anchor_age > contract.anchor_maximum_age_seconds:
            conditions.add(contract.anchor_violation_condition)
            reasons.append("anchor_stale")
        for rule in contract.feature_rules:
            if rule.name not in row.missing:
                return ContractAssessment(
                    passed=False,
                    failure_kind=ContractFailureKind.INVALID,
                    reasons=(f"contract_feature_unknown:{rule.name}",),
                )
            missing = row.missing[rule.name]
            age = row.ages_seconds.get(rule.name)
            coverage = row.feature_coverage.get(rule.name, 0.0)
            if not missing and rule.maximum_age_seconds is not None and age is None:
                return ContractAssessment(
                    passed=False,
                    failure_kind=ContractFailureKind.INVALID,
                    reasons=(f"contracted_age_missing:{rule.name}",),
                )
            violated = (
                (missing and not rule.allow_missing)
                or (
                    rule.maximum_age_seconds is not None
                    and age is not None
                    and age > rule.maximum_age_seconds
                )
                or coverage < rule.minimum_coverage
            )
            if violated:
                conditions.add(rule.violation_condition)
                reasons.append(f"contracted_input_degraded:{rule.name}")
        if not conditions:
            return ContractAssessment(
                passed=True,
                failure_kind=ContractFailureKind.NONE,
                reasons=("contract_pass",),
            )
        if len(conditions) > 1:
            if contract.multiple_degradation_condition is None:
                return ContractAssessment(
                    passed=False,
                    failure_kind=ContractFailureKind.DEGRADATION,
                    conditions=frozenset(conditions),
                    reasons=tuple(reasons),
                )
            conditions = {contract.multiple_degradation_condition}
        return ContractAssessment(
            passed=False,
            failure_kind=ContractFailureKind.DEGRADATION,
            conditions=frozenset(conditions),
            reasons=tuple(reasons),
        )
```

`allow_missing=True` chỉ hợp lệ khi corresponding mask/value columns đã có trong fallback
predictor contract; bundle validation ở Task 2 phải reject contract vi phạm invariant này.

- [ ] **Step 6: Implement horizon assessor**

```python
class HorizonInputAssessment(FrozenModel):
    primary_by_task: dict[TaskName, ContractAssessment]
    fallback_by_task: dict[TaskName, ContractAssessment]
    all_primary_passed: bool
    all_fallback_passed: bool
    primary_failure_kind: ContractFailureKind
    selected_condition: str | None = None
    reasons: tuple[str, ...] = ()


class HorizonInputAssessor:
    def __init__(self, evaluator: ContractEvaluator) -> None:
        self._evaluator = evaluator

    def assess(self, rows, capabilities) -> HorizonInputAssessment:
        primary = {
            task: self._evaluator.evaluate(
                rows[pipeline_key(roles[ModelRole.PRIMARY].pipeline)],
                roles[ModelRole.PRIMARY],
            )
            for task, roles in capabilities.contracts.items()
        }
        if all(item.passed for item in primary.values()):
            return HorizonInputAssessment(
                primary_by_task=primary,
                fallback_by_task={},
                all_primary_passed=True,
                all_fallback_passed=False,
                primary_failure_kind=ContractFailureKind.NONE,
                reasons=("all_primary_task_contracts_pass",),
            )
        failures = [item for item in primary.values() if not item.passed]
        if any(item.failure_kind is ContractFailureKind.INVALID for item in failures):
            return HorizonInputAssessment(
                primary_by_task=primary,
                fallback_by_task={},
                all_primary_passed=False,
                all_fallback_passed=False,
                primary_failure_kind=ContractFailureKind.INVALID,
                reasons=tuple(reason for item in failures for reason in item.reasons),
            )
        condition_ids = set().union(*(item.conditions for item in failures))
        selected = (
            next(iter(condition_ids))
            if len(condition_ids) == 1
            else capabilities.multiple_degradation_condition
        )
        fallback_contracts = {
            task: roles.get(ModelRole.FALLBACK)
            for task, roles in capabilities.contracts.items()
        }
        if any(item is None for item in fallback_contracts.values()):
            return HorizonInputAssessment(
                primary_by_task=primary,
                fallback_by_task={},
                all_primary_passed=False,
                all_fallback_passed=False,
                primary_failure_kind=ContractFailureKind.DEGRADATION,
                selected_condition=selected,
                reasons=("fallback_not_present",),
            )
        fallback = {
            task: self._evaluator.evaluate(rows[pipeline_key(contract.pipeline)], contract)
            for task, contract in fallback_contracts.items()
            if contract is not None
        }
        return HorizonInputAssessment(
            primary_by_task=primary,
            fallback_by_task=fallback,
            all_primary_passed=False,
            all_fallback_passed=all(item.passed for item in fallback.values()),
            primary_failure_kind=ContractFailureKind.DEGRADATION,
            selected_condition=selected,
            reasons=tuple(reason for item in failures for reason in item.reasons),
        )
```

- [ ] **Step 7: Chạy tests và commit**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_features.py -v
uv run pytest tests/integration/test_feature_source_parity.py -v
uv run ruff check src tests
uv run mypy src
git add src/predict_engine/runtime/features.py tests/unit/runtime/test_features.py
git commit -m "feat(predict-engine): assess task-specific model input contracts"
```

Expected: PASS; global tier/profile không xuất hiện trong eligibility logic.

### Task 4: Implement bounded time/health gates và pure horizon router

**Files:**

- Create: `predictEngine/src/predict_engine/runtime/health.py`
- Create: `predictEngine/src/predict_engine/runtime/routing.py`
- Test: `predictEngine/tests/unit/runtime/test_health_routing.py`

**Interfaces:**

- Consumes: `RuntimePolicy`, requested/received time, advisory `HealthState`,
  `HorizonInputAssessment`, `HorizonBundleCapabilities`.
- Produces: `RequestTimeDecision`, `GateDecision`, `RouteDecision`, `evaluate_request_time()`,
  `evaluate_advisory_health()`, `route_model()`.

- [ ] **Step 1: Viết failing time/health tests**

```python
def test_late_request_warns_without_changing_as_of() -> None:
    decision = evaluate_request_time(
        as_of=NOW - timedelta(minutes=30),
        received_at=NOW,
        policy=RuntimePolicy(maximum_request_delay_seconds=60),
    )
    assert decision.allowed is True
    assert decision.effective_as_of == NOW - timedelta(minutes=30)
    assert decision.warnings == ("REQUEST_LATE",)


def test_future_as_of_within_tolerance_is_clamped_to_received_at() -> None:
    decision = evaluate_request_time(
        as_of=NOW + timedelta(seconds=2),
        received_at=NOW,
        policy=RuntimePolicy(maximum_future_skew_seconds=5),
    )
    assert decision.allowed is True
    assert decision.effective_as_of == NOW
    assert decision.warnings == ("AS_OF_CLOCK_SKEW_CLAMPED",)


def test_future_as_of_beyond_tolerance_is_blocked() -> None:
    decision = evaluate_request_time(
        as_of=NOW + timedelta(seconds=6),
        received_at=NOW,
        policy=RuntimePolicy(maximum_future_skew_seconds=5),
    )
    assert decision.allowed is False
    assert decision.reason == "AS_OF_IN_FUTURE"


def test_unknown_health_warns_but_unsafe_blocks() -> None:
    assert evaluate_advisory_health(HealthState.UNKNOWN, RuntimePolicy()).allowed is True
    assert evaluate_advisory_health(HealthState.UNSAFE, RuntimePolicy()).allowed is False
```

- [ ] **Step 2: Viết failing routing matrix tests**

```python
def test_all_primary_contracts_pass_routes_primary() -> None:
    decision = route_model(primary_pass_assessment(), validated_capabilities())
    assert (decision.status, decision.role) == (
        PredictionStatus.PREDICTED,
        ModelRole.PRIMARY,
    )


def test_supported_degradation_routes_fallback_only_when_all_fallback_pass() -> None:
    decision = route_model(
        fallback_pass_assessment(condition="missing_funding"),
        validated_capabilities(supported={"missing_funding"}),
    )
    assert (decision.status, decision.role) == (
        PredictionStatus.PREDICTED,
        ModelRole.FALLBACK,
    )


def test_invalid_primary_contract_never_routes_fallback() -> None:
    decision = route_model(invalid_primary_assessment(), validated_capabilities())
    assert decision.status is PredictionStatus.FAILED
    assert decision.reason == "MODEL_INPUT_CONTRACT_MISMATCH"


def test_primary_only_degradation_abstains_without_fallback_lookup() -> None:
    decision = route_model(
        fallback_absent_assessment(condition="missing_funding"),
        primary_only_capabilities(),
    )
    assert decision.status is PredictionStatus.NO_PREDICTION
    assert decision.reason == "FALLBACK_NOT_VALIDATED"


def test_unsupported_or_fallback_failed_condition_abstains() -> None:
    unsupported = route_model(
        fallback_pass_assessment(condition="missing_oi"),
        validated_capabilities(supported={"missing_funding"}),
    )
    failed = route_model(fallback_failed_assessment(), validated_capabilities())
    assert unsupported.reason == "UNSUPPORTED_INPUT_CONDITION"
    assert failed.reason == "FALLBACK_CONTRACT_FAILED"
```

- [ ] **Step 3: Chạy tests để xác nhận RED**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_health_routing.py -v
```

Expected: FAIL vì gates/router chưa tồn tại.

- [ ] **Step 4: Implement request-time and advisory-health gates**

Create `runtime/health.py`:

```python
from datetime import datetime

from predict_engine.data.contracts import FrozenModel
from predict_engine.runtime.config import LateRequestAction, RuntimePolicy
from predict_engine.runtime.contracts import HealthState


class RequestTimeDecision(FrozenModel):
    allowed: bool
    effective_as_of: datetime
    reason: str | None = None
    warnings: tuple[str, ...] = ()


class GateDecision(FrozenModel):
    allowed: bool
    reason: str | None = None
    warnings: tuple[str, ...] = ()


def evaluate_request_time(*, as_of, received_at, policy):
    future_seconds = (as_of - received_at).total_seconds()
    if future_seconds > policy.maximum_future_skew_seconds:
        return RequestTimeDecision(
            allowed=False,
            effective_as_of=received_at,
            reason="AS_OF_IN_FUTURE",
        )
    if future_seconds > 0:
        return RequestTimeDecision(
            allowed=True,
            effective_as_of=received_at,
            warnings=("AS_OF_CLOCK_SKEW_CLAMPED",),
        )
    delay = (received_at - as_of).total_seconds()
    limit = policy.maximum_request_delay_seconds
    if limit is not None and delay > limit:
        if policy.late_request_action is LateRequestAction.BLOCK:
            return RequestTimeDecision(
                allowed=False,
                effective_as_of=as_of,
                reason="REQUEST_DELAY_EXCEEDED",
            )
        return RequestTimeDecision(
            allowed=True,
            effective_as_of=as_of,
            warnings=("REQUEST_LATE",),
        )
    return RequestTimeDecision(allowed=True, effective_as_of=as_of)


def evaluate_advisory_health(state, policy):
    if state is HealthState.UNSAFE:
        return GateDecision(allowed=False, reason="DATA_HEALTH_UNSAFE")
    if state is HealthState.UNKNOWN:
        if policy.block_unknown_health:
            return GateDecision(allowed=False, reason="DATA_HEALTH_UNKNOWN")
        return GateDecision(allowed=True, warnings=("HEALTH_UNKNOWN",))
    if state is HealthState.DEGRADED:
        return GateDecision(allowed=True, warnings=("HEALTH_DEGRADED",))
    return GateDecision(allowed=True)
```

Advisory health không thay `ModelInputContract` assessment. Hard-invalid anchor nằm trong
`ContractEvaluator`; global tier/profile không được đọc trong file này.

- [ ] **Step 5: Implement pure router**

Create `runtime/routing.py`:

```python
from predict_engine.data.contracts import FrozenModel
from predict_engine.runtime.contracts import (
    ModelRole,
    PredictionStatus,
    ValidationStatus,
)
from predict_engine.runtime.features import ContractFailureKind, HorizonInputAssessment


class RouteDecision(FrozenModel):
    status: PredictionStatus
    role: ModelRole | None = None
    reason: str | None = None


def route_model(assessment, capabilities):
    if assessment.all_primary_passed:
        return RouteDecision(status=PredictionStatus.PREDICTED, role=ModelRole.PRIMARY)
    if assessment.primary_failure_kind is ContractFailureKind.INVALID:
        return RouteDecision(
            status=PredictionStatus.FAILED,
            reason="MODEL_INPUT_CONTRACT_MISMATCH",
        )
    if capabilities.validation_status is ValidationStatus.PRIMARY_ONLY_VALIDATED:
        return RouteDecision(
            status=PredictionStatus.NO_PREDICTION,
            reason="FALLBACK_NOT_VALIDATED",
        )
    if not assessment.all_fallback_passed:
        return RouteDecision(
            status=PredictionStatus.NO_PREDICTION,
            reason="FALLBACK_CONTRACT_FAILED",
        )
    if assessment.selected_condition not in capabilities.supported_fallback_conditions:
        return RouteDecision(
            status=PredictionStatus.NO_PREDICTION,
            reason="UNSUPPORTED_INPUT_CONDITION",
        )
    return RouteDecision(
        status=PredictionStatus.PREDICTED,
        role=ModelRole.FALLBACK,
        reason=f"CONTRACTED_DEGRADATION:{assessment.selected_condition}",
    )
```

- [ ] **Step 6: Chạy tests và commit**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_health_routing.py -v
uv run ruff check src tests
uv run mypy src
git add src/predict_engine/runtime/health.py src/predict_engine/runtime/routing.py tests/unit/runtime/test_health_routing.py
git commit -m "feat(predict-engine): add bounded gates and contract router"
```

Expected: PASS; future tolerance không mở future-data window.

### Task 5: Orchestrate task-aware inference, anomaly và fusion

**Files:**

- Modify: `predictEngine/src/predict_engine/runtime/contracts.py`
- Modify: `predictEngine/src/predict_engine/runtime/bundles.py`
- Create: `predictEngine/src/predict_engine/runtime/service.py`
- Test: `predictEngine/tests/unit/runtime/test_service.py`

**Interfaces:**

- Consumes: catalog, feature assembler/evaluator/projector, gates, router, loaded bundle adapters.
- Produces: `InferenceRuntime.describe_requirements()`,
  `InferenceRuntime.predict_without_audit()`, typed per-task outputs and fused
  `HorizonPredictionResult`.

- [ ] **Step 1: Add adapter-specific runtime errors**

`LoadedHorizonBundle.predict_task()` đã dùng `TaskOutput` từ Task 1. Add adapter-specific
exceptions trong `runtime/bundles.py`:

```python
class BundleRuntimeError(RuntimeError):
    pass


class ModelInferenceError(BundleRuntimeError):
    pass


class ArtifactRuntimeError(BundleRuntimeError):
    pass
```

Runtime chỉ catch các errors trên cùng `ValueError` từ output validation; không catch broad
`Exception` để che programming bug.

- [ ] **Step 2: Viết failing service tests**

```python
def test_service_projects_and_calls_each_task_separately_before_fusion() -> None:
    runtime, calls = runtime_with_task_spies()
    envelope = runtime.predict_without_audit(full_request(), received_at=NOW)
    assert [item[0] for item in calls] == list(TaskName)
    assert calls[0][2] != calls[1][2]
    assert envelope.results[0].predictions is not None
    assert len(envelope.results[0].task_lineage) == 3


def test_supported_degradation_calls_only_fallback_task_models() -> None:
    runtime, primary_calls, fallback_calls = runtime_with_role_spies()
    result = runtime.predict_without_audit(degraded_request(), received_at=NOW).results[0]
    assert result.selected_model_role is ModelRole.FALLBACK
    assert primary_calls == []
    assert {item.task for item in fallback_calls} == set(TaskName)


def test_primary_inference_error_never_calls_fallback() -> None:
    runtime, fallback_calls = runtime_with_primary_failure()
    result = runtime.predict_without_audit(full_request(), received_at=NOW).results[0]
    assert result.status is PredictionStatus.FAILED
    assert result.reason == "PRIMARY_INFERENCE_ERROR"
    assert fallback_calls == []


def test_anomaly_uses_its_own_projection_contract() -> None:
    runtime, anomaly_vectors = runtime_with_anomaly_spy()
    runtime.predict_without_audit(full_request(), received_at=NOW)
    assert anomaly_vectors == [expected_anomaly_vector()]


def test_missing_active_horizon_does_not_drop_valid_horizon() -> None:
    results = runtime_with_only_5m().predict_without_audit(
        request_for_horizons((5, 60)),
        received_at=NOW,
    ).results
    assert results[0].status is PredictionStatus.PREDICTED
    assert results[1].reason == "HORIZON_BUNDLE_NOT_ACTIVE"


def test_future_record_between_received_at_and_requested_as_of_is_not_used() -> None:
    envelope = runtime_with_future_record().predict_without_audit(
        future_skew_request(seconds=2),
        received_at=NOW,
    )
    assert envelope.effective_as_of == NOW
    assert replay_value(envelope) == replay_value(without_future_record_envelope())


def test_input_fingerprint_changes_when_normalized_batch_content_changes() -> None:
    first = runtime().predict_without_audit(full_request(), received_at=NOW)
    second = runtime().predict_without_audit(mutated_batch_request(), received_at=NOW)
    assert first.input_fingerprint != second.input_fingerprint
```

- [ ] **Step 3: Chạy tests để xác nhận RED**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_service.py -v
```

Expected: FAIL vì service chưa tồn tại.

- [ ] **Step 4: Implement canonical input fingerprint và result helpers**

Create `runtime/service.py` với fingerprint loại transport-only `next_cursor` nhưng giữ toàn bộ
normalized records, gaps, coverage, source cutoff và opaque source refs:

```python
def input_fingerprint(request: PredictionRequest) -> str:
    batches = []
    for batch in request.batches:
        payload = batch.model_dump(mode="json")
        payload.pop("next_cursor", None)
        batches.append(payload)
    canonical = {
        "instrument": request.instrument.model_dump(mode="json"),
        "requested_as_of": request.as_of.isoformat(),
        "batches": batches,
        "source_refs": [item.model_dump(mode="json") for item in request.source_refs],
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
```

Implement helpers với exact signatures; mọi helper phải populate đủ required output fields:

```python
def failed_result(
    *,
    horizon: int,
    bundle_id: str | None,
    reason: str,
    latency_ms: float,
    warnings: tuple[str, ...] = (),
) -> HorizonPredictionResult:
    return HorizonPredictionResult(
        horizon_minutes=horizon,
        status=PredictionStatus.FAILED,
        bundle_id=bundle_id,
        reason=reason,
        latency_ms=latency_ms,
        warnings=warnings,
    )


def no_prediction_result(
    *,
    horizon: int,
    bundle_id: str,
    reason: str,
    latency_ms: float,
    assessment: HorizonInputAssessment | None = None,
    diagnostics: tuple[FeatureDiagnostics, ...] = (),
    warnings: tuple[str, ...] = (),
) -> HorizonPredictionResult:
    return HorizonPredictionResult(
        horizon_minutes=horizon,
        status=PredictionStatus.NO_PREDICTION,
        bundle_id=bundle_id,
        reason=reason,
        selected_condition=(
            None if assessment is None else assessment.selected_condition
        ),
        feature_diagnostics=diagnostics,
        latency_ms=latency_ms,
        warnings=warnings,
    )
```

`HorizonPredictionResult.bundle_id` là `str | None` từ Task 1 để horizon chưa active có stable
result mà không tạo bundle ID giả.

- [ ] **Step 5: Implement per-horizon orchestration in this exact order**

`InferenceRuntime.predict_without_audit()` phải thực hiện:

```text
1. evaluate request time -> requested/effective as_of
2. evaluate advisory health
3. for each requested horizon, resolve bundle inside the horizon error boundary
4. verify expected_bundle_ids
5. build all unique task-role/anomaly pipeline rows at effective_as_of
6. assess primary/fallback contracts by task
7. route the whole horizon once
8. project selected role's anomaly contract and run anomaly gate
9. project and call direction, return and risk task models separately
10. validate typed task outputs
11. call frozen fusion adapter once
12. construct task lineage + diagnostics + finite TaskPredictions
13. preserve sorted per-horizon results regardless of another horizon failure
```

Core task loop:

```python
task_outputs = {}
task_lineage = []
for task in TaskName:
    contract = capabilities.contracts[task][role]
    row = rows[pipeline_key(contract.pipeline)]
    predictors = projector.project(row, contract.predictor_columns)
    output = bundle.predict_task(task, role, predictors)
    validate_task_output_matches_task(task, output)
    task_outputs[task] = output
    task_lineage.append(
        TaskModelLineage(
            task=task,
            role=role,
            model_version=capabilities.model_versions[task][role],
            contract_id=contract.contract_id,
            contract_checksum=contract.checksum,
            pipeline_implementation_id=contract.pipeline.implementation_id,
            pipeline_version=contract.pipeline.version,
        )
    )
fused_score = bundle.fuse(role, task_outputs)
predictions = TaskPredictions(
    direction_probabilities=task_outputs[TaskName.DIRECTION].probabilities,
    expected_forward_return=(
        task_outputs[TaskName.FORWARD_RETURN].expected_forward_return
    ),
    predicted_realized_risk=(
        task_outputs[TaskName.REALIZED_RISK].predicted_realized_risk
    ),
    fused_score=fused_score,
)
```

`validate_task_output_matches_task()` dùng exact mapping:

```python
EXPECTED_OUTPUT = {
    TaskName.DIRECTION: DirectionTaskOutput,
    TaskName.FORWARD_RETURN: ReturnTaskOutput,
    TaskName.REALIZED_RISK: RiskTaskOutput,
}


def validate_task_output_matches_task(task, output):
    if not isinstance(output, EXPECTED_OUTPUT[task]):
        raise ValueError("TASK_OUTPUT_CONTRACT_MISMATCH")
```

Anomaly projection dùng `AnomalyInputContract.pipeline` và
`AnomalyInputContract.predictor_columns`, không tái sử dụng tùy tiện vector của một task. State
`SUSPICIOUS` giữ prediction + warning; `UNSAFE` trả `NO_PREDICTION` trước model calls.

Exception mapping:

| Failure | Result |
|---|---|
| horizon không active | `FAILED/HORIZON_BUNDLE_NOT_ACTIVE` |
| expected bundle mismatch | `FAILED/BUNDLE_VERSION_MISMATCH` |
| pipeline implementation thiếu | `FAILED/MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE` |
| contract/projection mismatch | `FAILED/MODEL_INPUT_CONTRACT_MISMATCH` |
| primary adapter error | `FAILED/PRIMARY_INFERENCE_ERROR`, không fallback |
| fallback adapter error | `FAILED/FALLBACK_INFERENCE_ERROR`, không primary |
| task output/fusion invalid | `FAILED/FUSION_UNAVAILABLE` |
| anomaly unsafe | `NO_PREDICTION/ANOMALY_GATE_BLOCKED` |

- [ ] **Step 6: Chạy service/model-adapter tests và commit**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_service.py -v
uv run pytest -k "bundle or native" -v
uv run ruff check src tests
uv run mypy src
git add src/predict_engine/runtime/contracts.py src/predict_engine/runtime/bundles.py src/predict_engine/runtime/service.py tests/unit/runtime/test_service.py
git commit -m "feat(predict-engine): run task-aware passive inference"
```

Expected: PASS; spies chứng minh không có cross-role fallback sau inference error.

### Task 6: Add best-effort canonical audit without changing prediction

**Files:**

- Create: `predictEngine/src/predict_engine/runtime/audit.py`
- Modify: `predictEngine/src/predict_engine/runtime/service.py`
- Test: `predictEngine/tests/unit/runtime/test_audit.py`

**Interfaces:**

- Consumes: completed `PredictionEnvelope`.
- Produces: `AuditSink`, `NullAuditSink`, `JsonlAuditSink`, `BestEffortAuditRecorder`,
  `InferenceRuntime.predict()`.

- [ ] **Step 1: Viết failing audit tests**

```python
def test_jsonl_record_contains_final_written_status_and_input_lineage(tmp_path) -> None:
    path = tmp_path / "predictions.jsonl"
    recorder = BestEffortAuditRecorder(JsonlAuditSink(path), enabled=True)
    result = recorder.record(prediction_envelope())
    persisted = json.loads(path.read_text(encoding="utf-8").splitlines()[0])
    assert result.audit_status == "written"
    assert persisted["audit_status"] == "written"
    assert persisted["input_fingerprint"] == result.input_fingerprint
    assert persisted["results"][0]["task_lineage"]


def test_audit_failure_preserves_prediction_and_adds_warning() -> None:
    result = BestEffortAuditRecorder(ThrowingAuditSink(), enabled=True).record(
        prediction_envelope()
    )
    assert result.results[0].status is PredictionStatus.PREDICTED
    assert result.audit_status == "failed"
    assert "AUDIT_WRITE_FAILED" in result.warnings


def test_disabled_audit_does_not_touch_sink() -> None:
    sink = CountingSink()
    result = BestEffortAuditRecorder(sink, enabled=False).record(prediction_envelope())
    assert result.audit_status == "disabled"
    assert sink.calls == 0
```

- [ ] **Step 2: Chạy tests để xác nhận RED**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_audit.py -v
```

Expected: FAIL vì audit module chưa tồn tại.

- [ ] **Step 3: Implement sink and recorder**

Create `runtime/audit.py`:

```python
import json
from pathlib import Path
from typing import Protocol

from predict_engine.runtime.contracts import PredictionEnvelope


class AuditSink(Protocol):
    def write(self, envelope: PredictionEnvelope) -> None:
        raise NotImplementedError


class NullAuditSink:
    def write(self, envelope: PredictionEnvelope) -> None:
        return None


class JsonlAuditSink:
    def __init__(self, path: Path) -> None:
        self._path = path

    def write(self, envelope: PredictionEnvelope) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(
            envelope.model_dump(mode="json"),
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        with self._path.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(line)
            stream.write("\n")


class BestEffortAuditRecorder:
    def __init__(self, sink: AuditSink, *, enabled: bool) -> None:
        self._sink = sink
        self._enabled = enabled

    def record(self, envelope: PredictionEnvelope) -> PredictionEnvelope:
        if not self._enabled:
            return envelope.model_copy(update={"audit_status": "disabled"})
        written = envelope.model_copy(update={"audit_status": "written"})
        try:
            self._sink.write(written)
        except Exception:
            return envelope.model_copy(
                update={
                    "audit_status": "failed",
                    "warnings": (*envelope.warnings, "AUDIT_WRITE_FAILED"),
                }
            )
        return written
```

`InferenceRuntime.predict()` gọi `predict_without_audit()` đúng một lần rồi đưa kết quả vào
recorder; audit failure không rerun model. Không thêm retry, WAL, SQLite hoặc background queue.

- [ ] **Step 4: Chạy tests và commit**

```bash
cd predictEngine
uv run pytest tests/unit/runtime/test_audit.py tests/unit/runtime/test_service.py -v
uv run ruff check src tests
uv run mypy src
git add src/predict_engine/runtime/audit.py src/predict_engine/runtime/service.py tests/unit/runtime/test_audit.py
git commit -m "feat(predict-engine): add task-lineage prediction audit"
```

Expected: PASS; persisted success record có `audit_status=written`, không còn trạng thái `pending`.

### Task 7: Publish in-process API, thin CLI và end-to-end evidence

**Files:**

- Create: `predictEngine/src/predict_engine/runtime/__init__.py`
- Create: `predictEngine/src/predict_engine/runtime/cli.py`
- Modify: `predictEngine/pyproject.toml`
- Modify: `predictEngine/README.md`
- Test: `predictEngine/tests/unit/runtime/test_cli.py`
- Test: `predictEngine/tests/integration/test_phase_seven_runtime.py`

**Interfaces:**

- Consumes: all Phase 7 components and local immutable bundle paths.
- Produces: stable Python imports, `predict-engine-runtime describe`,
  `predict-engine-runtime predict`, replay/partial-horizon evidence.

- [ ] **Step 1: Viết public API and CLI tests**

```python
def test_phase_seven_public_api_is_importable() -> None:
    from predict_engine.runtime import (
        InferenceRuntime,
        InputRequirementManifest,
        ModelInputContract,
        PredictionEnvelope,
        PredictionRequest,
        RequirementRequest,
        RuntimePolicy,
    )
    assert InferenceRuntime.__name__ == "InferenceRuntime"
    assert ModelInputContract.__name__ == "ModelInputContract"


def test_cli_describe_prints_task_contracts_and_union(tmp_path, capsys) -> None:
    exit_code = main(
        [
            "describe",
            "--runtime-config",
            str(runtime_config_path(tmp_path)),
            "--instrument",
            "binance:usd_m_perpetual:BTCUSDT",
            "--horizons",
            "5,60",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert set(payload["contracts"]["5"]) == {
        "direction",
        "forward_return",
        "realized_risk",
    }
    assert payload["materialization_union"]
```

- [ ] **Step 2: Implement explicit local runtime configuration and CLI**

Runtime config JSON:

```json
{
  "bundle_paths": {
    "5": "artifacts/bundles/horizon-5",
    "60": "artifacts/bundles/horizon-60"
  },
  "policy": {
    "maximum_request_delay_seconds": null,
    "late_request_action": "warn",
    "maximum_future_skew_seconds": 0,
    "block_unknown_health": false,
    "audit_enabled": true
  },
  "audit_jsonl_path": "artifacts/runtime/predictions.jsonl"
}
```

CLI commands:

```text
predict-engine-runtime describe --runtime-config CONFIG --instrument KEY --horizons 5,60
predict-engine-runtime predict --runtime-config CONFIG --request REQUEST.json
```

`describe` chỉ đọc verified bundle manifests. `predict` chỉ đọc payload đã được orchestrator
cung cấp. CLI không nhận Historian URL, DB DSN, cursor/retry config hoặc broker credential.

Add package entrypoint:

```toml
[project.scripts]
predict-engine-runtime = "predict_engine.runtime.cli:entrypoint"
```

- [ ] **Step 3: Add end-to-end integration matrix**

`test_phase_seven_runtime.py` phải chạy trong một deterministic fixture:

1. `describe_requirements()` trả task/role contracts và union đúng cho 5m/60m;
2. direction/return/risk dùng khác pipelines/ordered columns nhưng fusion đúng;
3. equivalent archive/Historian-normalized observations tạo cùng features/prediction;
4. global degraded nhưng contracted inputs đủ vẫn route primary;
5. supported funding/OI degradation route dedicated fallback khi cả ba fallback contracts pass;
6. primary-only bundle degradation trả `NO_PREDICTION`;
7. request late tạo warning; future skew clamp và không đọc record sau effective cutoff;
8. 60m contract/schema failure không làm mất 5m result;
9. primary inference throw không gọi fallback;
10. anomaly dùng own projection, suspicious giữ prediction, unsafe block;
11. audit failure không làm mất prediction;
12. đổi một normalized input record làm đổi `input_fingerprint`;
13. same request/bundle/clock tạo cùng replay projection ngoài operational latency/audit state.

Replay projection:

```python
def replay_projection(envelope: PredictionEnvelope) -> dict[str, object]:
    payload = envelope.model_dump(mode="json")
    payload.pop("generated_at")
    payload.pop("audit_status")
    for result in payload["results"]:
        result.pop("latency_ms")
    return payload
```

- [ ] **Step 4: Update README ownership and semantics**

README phải nói rõ:

```markdown
## Passive inference runtime

Active bundle publishes immutable input contracts for each
`task × horizon × role`. External orchestration obtains the deterministic union, materializes
upstream observations and passes canonical `MarketDataBatch` payloads into `predict()`.

Runtime never calls Historian or a broker. Global feature tier/profile is diagnostic only.
Primary runs when every primary task contract passes. Dedicated fallback runs only for a
validated model-relative degradation condition when every fallback task contract passes.
Primary inference, artifact or schema failure never activates fallback.

Late arrival policy is configurable for personal availability. Point-in-time cutoff is never
relaxed: future clock skew is either rejected or clamped to `received_at`. Audit JSONL is
best-effort and includes input fingerprint plus per-task model/contract lineage.
```

- [ ] **Step 5: Run complete Phase 7 verification**

```bash
cd predictEngine
uv run pytest -v
uv run ruff check src tests
uv run mypy src
uv build
uv run predict-engine-runtime --help
```

Expected: all commands exit `0`; no routing/replay/audit tests skipped; CLI help chỉ có `describe`
và `predict`, không có network/source-service operations.

- [ ] **Step 6: Commit Task 7**

```bash
git add src/predict_engine/runtime/__init__.py src/predict_engine/runtime/cli.py pyproject.toml README.md tests/unit/runtime/test_cli.py tests/integration/test_phase_seven_runtime.py
git commit -m "feat(predict-engine): publish task-aware passive runtime"
```

## Phase 7 Acceptance Checklist

- [ ] Bundle giữ canonical contract riêng cho từng `task × horizon × role`.
- [ ] Requirement manifest giữ nested task contracts và deterministic union của task/anomaly
  inputs; không chứa Historian/exchange transport internals.
- [ ] Contract/provider/pipeline mới mở rộng qua versioned registry, không qua global fixed list.
- [ ] Request instrument được bind lúc `describe()`; explicit context instrument vẫn giữ nguyên.
- [ ] Runtime build/cache theo unique pipeline spec và project exact ordered vector cho từng task.
- [ ] Eligibility kiểm tra values/masks/ages/coverage/freshness/anchor theo model contract.
- [ ] Global tier/profile chỉ xuất diagnostics và không chọn role.
- [ ] Primary cần tất cả primary task contracts pass.
- [ ] Fallback cần contracted degradation, validated condition intersection và tất cả fallback task
  contracts pass.
- [ ] `PRIMARY_ONLY_VALIDATED` hoạt động khi hoàn toàn không có fallback artifact.
- [ ] Full V1 acceptance requires both validated role pipelines; the primary-only case above
  is restricted diagnostic coverage only, not complete gap-resilient serving readiness.
- [ ] Primary error/artifact/schema mismatch không gọi fallback; fallback error không gọi primary.
- [ ] Anomaly có projection contract/version riêng; `SUSPICIOUS` warning, `UNSAFE` block.
- [ ] Direction probabilities, return, risk và fused score đều finite/validated.
- [ ] Request late configurable; future skew bị reject hoặc clamp, không tạo future leakage.
- [ ] Một horizon fail không làm mất horizon khác.
- [ ] Envelope có input fingerprint, opaque source refs, per-task contract/model/pipeline lineage,
  anomaly/fusion versions và không có order semantics.
- [ ] Audit success persist final `written` status; audit disabled/failure không chặn prediction.
- [ ] CLI/in-process API không có Historian/exchange/broker/network path.
- [ ] Full pytest, Ruff, mypy, package build và CLI smoke test pass.
