# predictEngine Phase 3.5 Historian Export Dataset Materialization Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Biến một completed Historian `training_full_v1` export thật thành immutable Phase-3 dataset thật, có point-in-time features, strict 5m/15m/60m labels, variants, coverage evidence và tổng kích thước không vượt 25 GiB.

**Architecture:** Một manifest verifier fail-closed tạo `VerifiedHistorianExport`; file-backed source stream Parquet thành canonical `MarketDataBatch`. Monthly decision shards tái sử dụng `PointInTimeView`, `FeaturePipeline` và `DatasetBuilder`; một streaming artifact session ghi Parquet/omissions/coverage atomically, enforce size/disk checks mà không giữ nhiều năm rows trong RAM.

**Tech Stack:** Python 3.13, Pydantic 2, PyArrow/Parquet Zstandard, pathlib, hashlib, pytest, Ruff, mypy strict.

**Spec:** [`../specs/2026-09-29-phase-03-5-historian-export-dataset-materialization-design.md`](../specs/2026-09-29-phase-03-5-historian-export-dataset-materialization-design.md)

## Global Constraints

- Historian Phase 11 `training_full_v1` export là prerequisite cho real-data acceptance, nhưng unit/integration implementation không gọi Historian.
- predictEngine không có HTTP/MCP/PostgreSQL/Binance client; source là một local completed export directory.
- Canonical target là Binance USD-M perpetual BTCUSDT; ETHUSDT/SOLUSDT chỉ là context.
- Decision cadence 1 phút; horizons `(5,15,60)`; maximum feature lookback 60 phút; effective lookahead 61 phút.
- Input bắt buộc: candle60 và PT1M statistics/schema1; funding/OI60/OI300 được giữ như sparse/optional enriched inputs.
- Không cần candle5m/15m hoặc PT5M/PT15M; feature windows và labels được tính từ 1m.
- Phase 3.5 không chọn primary/fallback, không freeze `ModelInputContract`, không tạo folds/locked OOS.
- Mọi source path phải resolve dưới supplied export root; symlink/path traversal/checksum/schema mismatch fail closed.
- Multi-year materialization phải bounded-memory và deterministic qua physical shard/batch sizes.
- Toàn final dataset directory có hard cap `26_843_545_600` bytes (25 GiB).
- Không có fixed post-publish free-space reserve. Thiếu disk phải báo exact required/available/shortfall và không publish partial dataset.
- Không silent-truncate history, horizon, scenario/variant hoặc precision để fit budget.
- Output root mặc định deployment là `D:\AIproject\predict-engine\datasets`, nhưng Python chỉ nhận path qua CLI/config.
- Dataset binary nằm ngoài Git; Git chỉ giữ code, docs và small acceptance evidence.

## Review Focus

1. Manifest hợp lệ nhưng artifact bị thay/symlink/path traversal phải fail trước logical read; pin tại Task 1.
2. Monthly shard boundary phải giữ last-known funding/OI và không duplicate/mất decision; pin tại Tasks 2–4.
3. Projected size dưới cap nhưng available disk thiếu, hoặc actual compression xấu hơn estimate, phải báo shortfall/abort sạch; pin tại Task 5.
4. Đổi shard/batch size phải giữ logical row order/digests/dataset ID; pin tại Tasks 3, 5 và 8.
5. Funding/OI/context thiếu hoặc pre-onboard không được fail core dataset hay biến thành model routing; pin tại Tasks 4, 6 và 8.

---

### Task 1: Historian export contracts và fail-closed verifier

**Files:**
- Create: `predictEngine/src/predict_engine/data/historian_export/__init__.py`
- Create: `predictEngine/src/predict_engine/data/historian_export/contracts.py`
- Create: `predictEngine/src/predict_engine/data/historian_export/verification.py`
- Modify: `predictEngine/src/predict_engine/data/contracts.py`
- Modify: `predictEngine/src/predict_engine/data/errors.py`
- Create: `predictEngine/tests/support/historian_export.py`
- Create: `predictEngine/tests/unit/data/test_historian_export_verification.py`

**Interfaces:**
- Consumes: Historian manifest v2/file tree from Phase 11.
- Produces: immutable `VerifiedHistorianExport` and `InputSource.HISTORIAN_EXPORT` for later tasks.

- [ ] **Step 1: Write failing verifier tests**

Create a minimal valid export fixture with candle, funding, OI and PT1M statistics artifacts. Assert:

```python
verified = HistorianExportVerifier().verify(HistorianExportSpec(root=export_root))
assert verified.export_id == export_id
assert verified.manifest_sha256 == sha256(manifest_path.read_bytes()).hexdigest()
assert verified.source_snapshot_id == f"historian-export:{export_id}:{verified.manifest_sha256}"
assert verified.artifacts[0].path.is_relative_to(export_root.resolve())
```

Add separate failures for noncanonical/unsupported manifest, missing artifact, byte-size/checksum mismatch,
absolute/`..` path, symlink, duplicate path/selection, wrong Arrow schema metadata and raw aggTrade or
candle300 selection.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/data/test_historian_export_verification.py -v`

Expected: FAIL because manifest contracts/verifier and source enum do not exist.

- [ ] **Step 3: Implement exact verifier contracts**

Create focused Pydantic/domain types:

```python
class HistorianExportSpec(FrozenModel):
    root: Path

class VerifiedArtifact(FrozenModel):
    artifact_id: UUID
    data_type: DataKind
    path: Path
    byte_size: int
    row_count: int
    sha256: str
    selection_key: str
    min_event_time: UtcDateTime | None
    max_event_time: UtcDateTime | None

class VerifiedHistorianExport(FrozenModel):
    export_id: UUID
    root: Path
    manifest_path: Path
    manifest_sha256: str
    source_snapshot_id: str
    request_start: UtcDateTime
    request_end: UtcDateTime
    source_cutoff: UtcDateTime
    artifacts: tuple[VerifiedArtifact, ...]
    manifest: HistorianExportManifest

class HistorianExportVerifier:
    def verify(self, spec: HistorianExportSpec) -> VerifiedHistorianExport: ...
```

Use streaming SHA-256, `lstat`, resolve-beneath-root checks and exact Arrow schema metadata. Copy only
required Historian manifest fields into predictEngine contracts; keep unknown version/field behavior
fail-closed rather than loosely accepting JSON.

- [ ] **Step 4: Run verifier tests**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/data/test_historian_export_verification.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add predictEngine/src/predict_engine/data/historian_export predictEngine/src/predict_engine/data/contracts.py predictEngine/src/predict_engine/data/errors.py predictEngine/tests/support/historian_export.py predictEngine/tests/unit/data/test_historian_export_verification.py
git commit -m "feat(predict-engine): verify historian export packages"
```

### Task 2: Parquet-backed `HistorianExportSource`

**Files:**
- Create: `predictEngine/src/predict_engine/data/sources/historian_export.py`
- Modify: `predictEngine/src/predict_engine/data/sources/__init__.py`
- Modify: `predictEngine/src/predict_engine/data/__init__.py`
- Create: `predictEngine/tests/unit/data/test_historian_export_source.py`

**Interfaces:**
- Consumes: `VerifiedHistorianExport` from Task 1 and a bounded `SourceWindow`.
- Produces: ordered `MarketDataBatch` streams accepted unchanged by `PointInTimeView`.

- [ ] **Step 1: Write failing mapping/order/coverage tests**

Assert exact Decimal/UTC/source mapping for all four datasets, bounded batch rows, gaps clipped to the
source window, and batch coverage:

```python
batches = tuple(source.iter_batches(verified, window, batch_rows=2))
assert all(batch.input_source is InputSource.HISTORIAN_EXPORT for batch in batches)
assert dense_clean.coverage is CoverageState.COMPLETE
assert dense_with_gap.coverage is CoverageState.PARTIAL
assert funding.coverage is CoverageState.SPARSE
assert empty_optional.coverage is CoverageState.MISSING
```

Add tests for deterministic order, duplicate identity, out-of-order Parquet rows, statistics native
coverage preservation, and sparse seed behavior: the latest funding/OI observation before
`window.start` is included once when `include_sparse_seed=True`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/data/test_historian_export_source.py -v`

Expected: FAIL because source/window types do not exist.

- [ ] **Step 3: Implement streaming source**

Create:

```python
class SourceWindow(FrozenModel):
    start: UtcDateTime
    end: UtcDateTime
    include_sparse_seed: bool = True

class HistorianExportSource:
    def iter_batches(
        self,
        export: VerifiedHistorianExport,
        window: SourceWindow,
        *,
        batch_rows: int = 50_000,
    ) -> Iterator[MarketDataBatch]: ...
```

Select artifact files by manifest time bounds, iterate Arrow record batches, filter exact half-open
membership time, map with per-schema functions and call existing `ensure_strict_order`. Do not load a
whole artifact/table. Derive dense/sparse coverage from selection semantics and known gaps; checksum
verification remains Task 1 ownership.

- [ ] **Step 4: Run source tests**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/data/test_historian_export_source.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add predictEngine/src/predict_engine/data/sources/historian_export.py predictEngine/src/predict_engine/data/sources/__init__.py predictEngine/src/predict_engine/data/__init__.py predictEngine/tests/unit/data/test_historian_export_source.py
git commit -m "feat(predict-engine): stream historian parquet batches"
```

### Task 3: Canonical preparation config và monthly shard planner

**Files:**
- Create: `predictEngine/src/predict_engine/datasets/preparation_contracts.py`
- Create: `predictEngine/src/predict_engine/datasets/shards.py`
- Create: `predictEngine/tests/unit/datasets/test_preparation_shards.py`

**Interfaces:**
- Consumes: verified source bounds, `FeatureSetConfig`, `LabelConfig`.
- Produces: deterministic `DatasetPreparationConfig` and `DecisionShard` sequence used by Tasks 4/7.

- [ ] **Step 1: Write failing config/shard tests**

Assert canonical defaults and exact overlap:

```python
config = DatasetPreparationConfig.canonical()
assert config.target_symbols == ("BTCUSDT",)
assert config.context_symbols == ("ETHUSDT", "SOLUSDT")
assert config.labels.horizons_minutes == (5, 15, 60)
assert config.maximum_feature_lookback_minutes == 60
assert config.effective_lookahead_minutes == 61
assert config.max_dataset_bytes == 26_843_545_600

shards = plan_decision_shards(config, source_start, source_end)
assert shards[0].load_start == shards[0].decision_start - timedelta(minutes=60)
assert shards[0].load_end == shards[0].decision_end + timedelta(minutes=61)
```

Test UTC month boundaries, partial first/last month, minute alignment, no decision overlap, source
range too short, explicit decision bounds and stable plan when physical `batch_rows` changes.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_preparation_shards.py -v`

Expected: FAIL because config/shard planner do not exist.

- [ ] **Step 3: Implement config and planner**

Create exact types:

```python
class DatasetPreparationConfig(FrozenModel):
    target_instruments: tuple[InstrumentKey, ...]
    context_instruments: tuple[InstrumentKey, ...]
    decision_start: UtcDateTime | None = None
    decision_end: UtcDateTime | None = None
    feature_config: FeatureSetConfig = FeatureSetConfig()
    labels: LabelConfig = LabelConfig()
    costs: CostModelConfig = CostModelConfig()
    scenarios: tuple[MissingnessScenario, ...] = ()
    scenario_set_version: str = "gap_scenarios_v1"
    shard_kind: Literal["calendar_month"] = "calendar_month"
    source_batch_rows: int = 50_000
    max_dataset_bytes: int = 26_843_545_600

    @classmethod
    def canonical(cls) -> "DatasetPreparationConfig": ...

@dataclass(frozen=True, slots=True)
class DecisionShard:
    decision_start: datetime
    decision_end: datetime
    load_start: datetime
    load_end: datetime

def plan_decision_shards(
    config: DatasetPreparationConfig,
    source_start: datetime,
    source_end: datetime,
) -> tuple[DecisionShard, ...]: ...
```

Derive overlap from configs, never duplicate the numeric 60/61 in planner logic.

- [ ] **Step 4: Run shard tests**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_preparation_shards.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add predictEngine/src/predict_engine/datasets/preparation_contracts.py predictEngine/src/predict_engine/datasets/shards.py predictEngine/tests/unit/datasets/test_preparation_shards.py
git commit -m "feat(predict-engine): plan bounded dataset shards"
```

### Task 4: Shard feature, variant và outcome materializer

**Files:**
- Create: `predictEngine/src/predict_engine/datasets/materialization.py`
- Modify: `predictEngine/src/predict_engine/datasets/__init__.py`
- Create: `predictEngine/tests/unit/datasets/test_shard_materialization.py`

**Interfaces:**
- Consumes: one `DecisionShard`, canonical batches, existing `PointInTimeView`, `FeaturePipeline`, `DatasetBuilder`.
- Produces: one bounded `MaterializedShard` containing existing `DatasetBuildResult` plus decision/source counts.

- [ ] **Step 1: Write failing point-in-time/variant/outcome tests**

Build 1m-only inputs and assert 5m/15m/60m feature columns and targets are produced without candle
300/900. Test future mutation invariance, strict `h+1` omissions, optional funding/OI/context missing,
pre-onboard SOL context, observed/natural kind selection, and stable simulated IDs/common targets:

```python
assert {row.targets.horizon_minutes for row in result.examples} == {5, 15, 60}
assert not any(batch_record.interval_seconds in {300, 900} for batch_record in all_candles)
assert len({row.targets for row in variants_of_same_base}) == 1
```

Run the same logical shard with different input batch partitions and assert identical examples,
omissions and IDs.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_shard_materialization.py -v`

Expected: FAIL because shard materializer/stable variant factory do not exist.

- [ ] **Step 3: Implement materializer**

Create:

```python
class MaterializedShard(FrozenModel):
    decision_start: UtcDateTime
    decision_end: UtcDateTime
    candidate_decision_count: int
    result: DatasetBuildResult

class ShardMaterializer:
    def materialize(
        self,
        batches: tuple[MarketDataBatch, ...],
        shard: DecisionShard,
        config: DatasetPreparationConfig,
    ) -> MaterializedShard: ...

def make_observed_variant(feature: FeatureRow) -> FeatureVariant: ...
def make_simulated_variant(
    feature: FeatureRow,
    scenario: MissingnessScenario,
    scenario_set_version: str,
) -> FeatureVariant: ...
```

Build one base view and one scenario view per configured simulation for the shard. Generate decisions
only for targets and only inside `[decision_start,decision_end)`. Build outcome bars from target candle
1m through existing `MinuteBarBuilder`; reuse existing label/cost logic. Stable IDs hash logical input,
never shard/batch positions. Release views after return is consumed by Task-5 writer.

- [ ] **Step 4: Run materializer and existing Phase-2/3 regression tests**

Run:

```powershell
cd predictEngine
.\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_shard_materialization.py tests/integration/test_phase_three_dataset.py -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add predictEngine/src/predict_engine/datasets/materialization.py predictEngine/src/predict_engine/datasets/__init__.py predictEngine/tests/unit/datasets/test_shard_materialization.py
git commit -m "feat(predict-engine): materialize dataset decision shards"
```

### Task 5: Streaming artifact writer và 25-GiB enforcement

**Files:**
- Create: `predictEngine/src/predict_engine/datasets/streaming_artifacts.py`
- Modify: `predictEngine/src/predict_engine/datasets/artifacts.py`
- Modify: `predictEngine/src/predict_engine/datasets/__init__.py`
- Create: `predictEngine/tests/unit/datasets/test_streaming_artifacts.py`

**Interfaces:**
- Consumes: ordered `MaterializedShard` values and source/config lineage.
- Produces: atomic `DatasetArtifact` v4 plus size projection/shortfall diagnostics; existing small in-memory writer remains compatible.

- [ ] **Step 1: Write failing streaming/determinism/budget tests**

Test row-group append, streaming omissions, logical digest order, atomic rename, existing target refusal,
cleanup on exception and final directory byte accounting. Inject disk usage and tiny budgets:

```python
with pytest.raises(DatasetArtifactError, match="dataset_size_budget_exceeded"):
    session.append(shard)

with pytest.raises(DatasetDiskSpaceError) as error:
    session.preflight(projected_bytes=1_000)
assert error.value.shortfall_bytes == 400
```

Make compression actual exceed projection mid-write and assert no final directory. Write identical
logical shards with different shard/batch grouping and assert equal logical digests/dataset ID.
Assert a first-shard sample projects fixed files plus remaining decisions deterministically and the
projection never claims fewer bytes than the bytes already written.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_streaming_artifacts.py -v`

Expected: FAIL because streaming session/budget errors do not exist.

- [ ] **Step 3: Implement streaming publication**

Add exact interfaces:

```python
class DatasetSizeBudget(FrozenModel):
    max_dataset_bytes: int = 26_843_545_600

class DatasetSizeProjection(FrozenModel):
    sampled_decisions: int
    total_decisions: int
    bytes_written: int
    projected_total_bytes: int

class DatasetSizeEstimator:
    def project(
        self,
        *,
        sampled_decisions: int,
        total_decisions: int,
        bytes_written: int,
        fixed_bytes: int,
    ) -> DatasetSizeProjection: ...

class DatasetDiskSpaceError(DatasetArtifactError):
    required_bytes: int
    available_bytes: int
    shortfall_bytes: int

class StreamingDatasetWriter:
    def start(
        self,
        output_root: Path,
        labels: LabelConfig,
        costs: CostModelConfig,
        lineage: DatasetLineage,
        budget: DatasetSizeBudget,
    ) -> "DatasetWriteSession": ...

class DatasetWriteSession:
    def preflight(self, projected_bytes: int) -> None: ...
    def append(self, shard: MaterializedShard) -> None: ...
    def finalize(
        self,
        *,
        coverage: CoverageReport,
        source_manifest_path: Path,
    ) -> DatasetArtifact: ...
    def abort(self) -> None: ...
```

Use one `ParquetWriter(compression="zstd")`, bounded row groups, incremental canonical hashes and a
streamed omissions file. Count every staging component toward cap and inspect actual volume free
space; no fixed reserve. Finalize manifest schema v4 with source export/checksums, sizes, compression,
decision bounds and coverage/source-manifest checksums, then `os.replace` within the output volume.

- [ ] **Step 4: Run streaming and old artifact tests**

Run:

```powershell
cd predictEngine
.\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_streaming_artifacts.py tests/unit/datasets/test_artifacts.py -v
```

Expected: PASS; old `DatasetWriter` behavior remains stable.

- [ ] **Step 5: Commit**

```powershell
git add predictEngine/src/predict_engine/datasets/streaming_artifacts.py predictEngine/src/predict_engine/datasets/artifacts.py predictEngine/src/predict_engine/datasets/__init__.py predictEngine/tests/unit/datasets/test_streaming_artifacts.py
git commit -m "feat(predict-engine): stream datasets within size budget"
```

### Task 6: Coverage evidence accumulator

**Files:**
- Create: `predictEngine/src/predict_engine/datasets/coverage.py`
- Modify: `predictEngine/src/predict_engine/datasets/streaming_artifacts.py`
- Create: `predictEngine/tests/unit/datasets/test_coverage_evidence.py`

**Interfaces:**
- Consumes: verified selection metadata, each source batch, feature row and shard result.
- Produces: deterministic bounded-memory `CoverageReport` serialized as `coverage.json` and referenced by manifest v4.

- [ ] **Step 1: Write failing dense/sparse/anomaly/distribution tests**

Assert candle/PT1M expected versus observed minutes, known gap totals/longest gap/anomaly segments
`>=5m`, but funding/OI are reported as sparse observations and never dense-minute failures. Assert
fixed-bin feature missing/coverage/age distributions, context pre-onboard periods, decisions/examples/
variants/omissions by horizon and source-boundary truncation.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_coverage_evidence.py -v`

Expected: FAIL because coverage accumulator/report do not exist.

- [ ] **Step 3: Implement bounded deterministic evidence**

Create:

```python
class CoverageAccumulator:
    def observe_verified_export(self, export: VerifiedHistorianExport) -> None: ...
    def observe_batch(self, batch: MarketDataBatch) -> None: ...
    def observe_feature(self, feature: FeatureRow) -> None: ...
    def observe_shard(self, shard: MaterializedShard) -> None: ...
    def finalize(self) -> "CoverageReport": ...
```

Use counters and fixed versioned bins, not unbounded raw value arrays or a new quantile dependency.
Sort all report mappings/lists canonically. Report facts only; do not emit model-ready/primary/fallback
decisions.

- [ ] **Step 4: Run coverage/writer tests**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_coverage_evidence.py tests/unit/datasets/test_streaming_artifacts.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add predictEngine/src/predict_engine/datasets/coverage.py predictEngine/src/predict_engine/datasets/streaming_artifacts.py predictEngine/tests/unit/datasets/test_coverage_evidence.py
git commit -m "feat(predict-engine): publish dataset coverage evidence"
```

### Task 7: Dataset preparation application service và CLI

**Files:**
- Create: `predictEngine/src/predict_engine/datasets/preparation.py`
- Create: `predictEngine/src/predict_engine/cli.py`
- Create: `predictEngine/src/predict_engine/__main__.py`
- Modify: `predictEngine/pyproject.toml`
- Modify: `predictEngine/src/predict_engine/datasets/__init__.py`
- Create: `predictEngine/tests/unit/datasets/test_preparation_service.py`
- Create: `predictEngine/tests/unit/test_cli.py`

**Interfaces:**
- Consumes: Tasks 1–6.
- Produces: one local `prepare-dataset` command that owns the complete real-data preparation flow and returns a concise receipt.

- [ ] **Step 1: Write failing service/CLI orchestration tests**

With fakes/spies, assert order: verify → plan → read/materialize/append first shard → project/preflight
full size → process remaining shards → finalize. On any error assert `abort()` and no source
delete/network call. CLI must parse a JSON config,
accept source/output paths and print stable JSON receipt with dataset path/ID, size, source checksum,
counts, coverage checksum and free bytes.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_preparation_service.py tests/unit/test_cli.py -v`

Expected: FAIL because application service/CLI do not exist.

- [ ] **Step 3: Implement complete preparation entrypoint**

Add:

```python
class DatasetPreparationReceipt(FrozenModel):
    dataset_id: str
    dataset_path: Path
    dataset_byte_size: int
    source_export_id: UUID
    source_manifest_sha256: str
    row_count: int
    omitted_count: int
    coverage_sha256: str
    available_bytes_after_publish: int

class DatasetPreparationService:
    def prepare(
        self,
        source_root: Path,
        output_root: Path,
        config: DatasetPreparationConfig,
        *,
        code_revision: str,
    ) -> DatasetPreparationReceipt: ...
```

Register console script `predict-engine-prepare-dataset = "predict_engine.cli:main"`. CLI accepts
`--source-export`, `--output-root`, `--config`, `--code-revision`; defaults do not include Historian
URL/API key. Emit stable error JSON including disk `required_bytes`, `available_bytes` and
`shortfall_bytes`.

- [ ] **Step 4: Run service/CLI and full static checks**

Run:

```powershell
cd predictEngine
.\.venv\Scripts\python.exe -m pytest tests/unit/datasets/test_preparation_service.py tests/unit/test_cli.py -v
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m mypy src
```

Expected: all exit `0`.

- [ ] **Step 5: Commit**

```powershell
git add predictEngine/src/predict_engine/datasets/preparation.py predictEngine/src/predict_engine/cli.py predictEngine/src/predict_engine/__main__.py predictEngine/src/predict_engine/datasets/__init__.py predictEngine/pyproject.toml predictEngine/tests/unit/datasets/test_preparation_service.py predictEngine/tests/unit/test_cli.py
git commit -m "feat(predict-engine): add phase 3.5 preparation command"
```

### Task 8: End-to-end deterministic Phase-3.5 integration

**Files:**
- Create: `predictEngine/tests/integration/test_phase_three_five_materialization.py`
- Modify: `predictEngine/README.md`
- Modify: `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`

**Interfaces:**
- Consumes: public preparation service/CLI and a synthetic complete Historian v2 export fixture.
- Produces: regression evidence for full pipeline and documented Phase-3.5/Phase-4 handoff.

- [ ] **Step 1: Write full integration test**

Generate a source package crossing a UTC month boundary with BTC target, ETH context, SOL pre-onboard,
one natural 5-minute core gap, sparse funding/OI and one simulated scenario. Run service twice with
different `source_batch_rows` and equivalent separate output roots. Assert:

- same dataset ID/logical digests/counts;
- dataset contains horizons 5/15/60 and no 5m/15m input candle field;
- strict outcome omissions and shared variant targets;
- `coverage.json` dense/sparse/anomaly facts;
- source-manifest/checksum lineage;
- total directory size under configured test cap;
- no primary/fallback/model contract fields.

- [ ] **Step 2: Run test to verify it fails before final wiring**

Run: `cd predictEngine; .\.venv\Scripts\python.exe -m pytest tests/integration/test_phase_three_five_materialization.py -v`

Expected: FAIL until all public exports/wiring are complete.

- [ ] **Step 3: Complete public exports/docs only as required by test**

Document the local file boundary, canonical config, 25-GiB cap, disk-shortfall behavior, output files,
source cleanup receipt and downstream Phase-4 defaults. Do not add model selection or network clients.

- [ ] **Step 4: Run full predictEngine verification**

Run:

```powershell
cd predictEngine
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m mypy src
```

Expected: all exit `0`.

- [ ] **Step 5: Commit**

```powershell
git add predictEngine/tests/integration/test_phase_three_five_materialization.py predictEngine/README.md predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md
git commit -m "test(predict-engine): complete phase 3.5 materialization"
```

### Task 9: Canonical real-data materialization and acceptance evidence

**Files:**
- Create: `predictEngine/config/training_full_v1.json`
- Create: `predictEngine/docs/acceptance/2026-09-29-phase-03-5-real-data.md`

**Interfaces:**
- Consumes: latest atomically-published Historian `training_full_v1` export under `D:\AIproject\historian\exports` and the Task-7 CLI.
- Produces: actual dataset outside Git plus a small checked-in acceptance record containing IDs/checksums/counts/coverage/size.

- [ ] **Step 1: Add canonical config and validate it without reading data**

Config pins target/context, 1m cadence, horizons 5/15/60, default full source range,
`market_v1`, `research_cost_v1`, scenario-set version, calendar-month shards and 25-GiB cap.

Run: `cd predictEngine; .\.venv\Scripts\predict-engine-prepare-dataset.exe --help`

Expected: exit `0` and no network-related option.

- [ ] **Step 2: Resolve the latest completed export and run preflight/materialization**

```powershell
$exportRoot = Get-ChildItem -LiteralPath 'D:\AIproject\historian\exports' -Directory |
  Where-Object { Test-Path -LiteralPath (Join-Path $_.FullName 'manifest.json') } |
  Sort-Object LastWriteTimeUtc -Descending |
  Select-Object -First 1 -ExpandProperty FullName
if (-not $exportRoot) { throw 'no_completed_training_export' }
cd predictEngine
.\.venv\Scripts\predict-engine-prepare-dataset.exe `
  --source-export $exportRoot `
  --output-root 'D:\AIproject\predict-engine\datasets' `
  --config 'config\training_full_v1.json' `
  --code-revision (git rev-parse HEAD)
```

Expected: either a completed JSON receipt under 25 GiB, or a stable disk-shortfall error containing
exact `required_bytes`, `available_bytes`, `shortfall_bytes`. On shortfall, stop the plan, report those
values to the user and wait for them to clean `D:`; do not reduce data scope automatically.

- [ ] **Step 3: Verify the real artifact**

Read the emitted receipt/manifest and assert source/artifact checksums, all five output files, target
and context identities, horizons `(5,15,60)`, byte size `<=26_843_545_600`, no partial staging sibling,
and coverage/omission counts are non-empty and internally consistent.

- [ ] **Step 4: Record acceptance evidence without committing data**

Write the exact dataset ID/path, source export ID/manifest SHA, code revision, total/component bytes,
row/base/variant/omission counts, decision range, gap/coverage summary and verification commands to
`docs/acceptance/2026-09-29-phase-03-5-real-data.md`. Do not copy market rows or secrets into Git.

- [ ] **Step 5: Commit config and evidence**

```powershell
git add predictEngine/config/training_full_v1.json predictEngine/docs/acceptance/2026-09-29-phase-03-5-real-data.md
git commit -m "docs(predict-engine): record phase 3.5 real data acceptance"
```

## Final handoff

The real dataset manifest is the consumption receipt. Only after Task 9 passes may the operator invoke
Historian explicit export cleanup. Phase 4 reads the immutable dataset/coverage artifacts, freezes
candidate `ModelInputContract` values and creates folds; Phase 3.5 must not be reopened to encode a
model-specific population.
