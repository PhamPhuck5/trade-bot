# Historian Phase 11 Training Data Lifecycle Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Cung cấp training runtime không lưu raw realtime aggTrade, versioned full-export profile với static cutoff reproducible, và REST/MCP candle 5m/15m derive từ authoritative candle 1m.

**Architecture:** Phase 11 thêm một runtime policy độc lập với provider/archive capability, một lifecycle/static-cutoff service dùng clock được inject, và một profile expander tạo exact Phase-9 export request/manifest v2. Candle query 5m/15m được aggregate tại repository từ stored 1m; training export capability vẫn khóa ở 60 giây.

**Tech Stack:** Python 3.13, asyncio, Pydantic 2, FastAPI, MCP Python SDK, asyncpg, PostgreSQL 17/TimescaleDB, Docker Compose, pytest/pytest-asyncio.

**Spec:** [`11_TRAINING_DATA_LIFECYCLE_DESIGN.md`](./11_TRAINING_DATA_LIFECYCLE_DESIGN.md)

## Global Constraints

- Không sửa applied migrations 001–010; chỉ thêm migration mới nếu implementation thật sự cần persistence mới.
- Normal runtime giữ raw aggTrade retention mặc định 3 ngày và validator 1–7 ngày.
- `training_v1` không subscribe/persist live aggTrade nhưng vẫn plan/process Binance aggTrades archive thành final statistics.
- Authoritative stored candle vẫn chỉ có interval 60; query 300/900 là derived và export chỉ nhận 60.
- `STATIC` là derived lifecycle predicate; không thêm một state column chung vào mọi time-series table.
- Static delay defaults: candle/funding/OI/statistics `0s`, daily archive grace `72h`, monthly archive grace `10d`.
- Gap/coverage/workflow/retention state không được nhập thành lifecycle state.
- Profile mặc định: BTCUSDT target; ETHUSDT/SOLUSDT context; USD-M perpetual; start `2020-01-01T00:00:00Z`.
- Một profile request expand thành exact selections và một Phase-9 repeatable-read job; không wildcard/silent-drop.
- Completed export chỉ explicit cleanup; predictEngine không được Historian callback để cleanup.
- REST/MCP phải dùng chung domain/service/repository logic và stable errors.
- Python không hard-code `D:\AIproject`; Compose nhận `AI_PROJECT_DATA_ROOT` và dùng bind mounts.
- Tests mặc định offline; integration DB dùng `TEST_DATABASE_URL`; không test nào gọi Binance.

## Review Focus

1. Sparse funding/OI không có row ở cutoff vẫn không được kéo common static end lùi về last observation; pin tại Task 3.
2. `training_v1` phải tắt live aggTrade/raw-retention nhưng vẫn giữ aggTrades archive/statistics; pin tại Task 2.
3. Query intervals `{60,300,900}` và export intervals `{60}` không được dùng chung capability; pin tại Tasks 1, 4 và 7.
4. Derived bucket thiếu/null child không được giả closed/complete hoặc cộng nullable value sai; pin tại Task 6.
5. Export request/manifest v1 đang durable trong DB phải decode/recover được sau khi thêm lifecycle v2; pin tại Task 4.

---

### Task 1: Runtime, static-policy và deployment settings

**Files:**
- Create: `historian/src/historian/domain/lifecycle.py`
- Modify: `historian/src/historian/config.py`
- Modify: `historian/compose.yaml`
- Modify: `historian/.env.example`
- Test: `historian/tests/unit/test_settings.py`
- Test: `historian/tests/unit/test_config.py`

**Interfaces:**
- Consumes: existing `Settings`, `DurationCode`, Compose paths.
- Produces: `RuntimeProfile`, `StaticPolicy`, split query/export candle capabilities and canonical profile configuration used by Tasks 2–5.

- [ ] **Step 1: Write failing settings/domain tests**

Add tests asserting:

```python
assert Settings(...).runtime_profile is RuntimeProfile.NORMAL
assert Settings(...).query_candle_intervals_seconds == frozenset({60, 300, 900})
assert Settings(...).export_candle_intervals_seconds == frozenset({60})
assert settings.static_policy.candle_delay == timedelta(0)
assert settings.static_policy.daily_archive_grace == timedelta(hours=72)
assert settings.training_export_start == datetime(2020, 1, 1, tzinfo=UTC)
assert settings.training_export_instruments == (
    "binance:usd_m_perpetual:BTCUSDT",
    "binance:usd_m_perpetual:ETHUSDT",
    "binance:usd_m_perpetual:SOLUSDT",
)
```

Also reject negative static delays, query intervals outside `{60,300,900}`, export intervals other
than `{60}`, malformed profile instruments and a naive training start.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/unit/test_settings.py tests/unit/test_config.py -v`

Expected: FAIL because lifecycle types/settings and split capabilities do not exist.

- [ ] **Step 3: Implement settings and deployment contract**

Create exact public domain types:

```python
class RuntimeProfile(StrEnum):
    NORMAL = "normal"
    TRAINING_V1 = "training_v1"

@dataclass(frozen=True, slots=True)
class StaticPolicy:
    candle_delay: timedelta
    funding_delay: timedelta
    open_interest_delay: timedelta
    statistics_delay: timedelta
    daily_archive_grace: timedelta
    monthly_archive_grace: timedelta

```

Add settings with exact defaults: four `*_static_delay_seconds=0`, `runtime_profile=normal`,
`training_export_start=2020-01-01 UTC`, the three canonical instruments,
`query_candle_intervals_seconds={60,300,900}`, `export_candle_intervals_seconds={60}`. Keep
`MATERIALIZED_CANDLE_INTERVALS_SECONDS={60}`. Add `Settings.static_policy -> StaticPolicy` in
`config.py`; the domain module must not import `Settings`.

Use Compose long bind-mount syntax from `${AI_PROJECT_DATA_ROOT}` to
`historian/postgres`, `historian/archive-tmp`, `historian/exports`; document
`AI_PROJECT_DATA_ROOT=D:/AIproject` in `.env.example`.

- [ ] **Step 4: Run settings tests and Compose render**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/unit/test_settings.py tests/unit/test_config.py -v`

Expected: PASS.

Run: `cd historian; $env:AI_PROJECT_DATA_ROOT='D:/AIproject'; docker compose config --quiet`

Expected: exit `0`; rendered mounts are bind mounts beneath `D:/AIproject/historian`.

- [ ] **Step 5: Commit**

```powershell
git add historian/src/historian/domain/lifecycle.py historian/src/historian/config.py historian/compose.yaml historian/.env.example historian/tests/unit/test_settings.py historian/tests/unit/test_config.py
git commit -m "feat(historian): configure phase 11 lifecycle profiles"
```

### Task 2: Training runtime policy without raw live trades

**Files:**
- Create: `historian/src/historian/runtime/policy.py`
- Modify: `historian/src/historian/runtime/trade_runtime.py`
- Modify: `historian/src/historian/app.py`
- Test: `historian/tests/unit/test_phase11_runtime_profile.py`
- Test: `historian/tests/integration/test_phase11_runtime_profile.py`

**Interfaces:**
- Consumes: `RuntimeProfile`, original `ProviderConfiguration` and `Phase6TradeRuntime` composition.
- Produces: `RuntimePolicy.for_profile()`, `project_live_provider_configuration()` and background jobs whose live/archive behavior is independently selectable.

- [ ] **Step 1: Write failing runtime-policy tests**

Test exact invariants:

```python
policy = RuntimePolicy.for_profile(RuntimeProfile.TRAINING_V1)
assert not policy.collect_live_agg_trade
assert not policy.run_raw_trade_retention
assert policy.process_agg_trade_archive
assert policy.collect_candles and policy.collect_funding and policy.collect_open_interest
```

Build a provider config with every feed enabled and assert projected live bindings omit only
`agg_trade`, while `Phase6TradeRuntime._archive_data_types()` still contains `aggTrades` and
`klines`. Assert `background_jobs()` omits `raw-retention` only in training mode.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/unit/test_phase11_runtime_profile.py tests/integration/test_phase11_runtime_profile.py -v`

Expected: FAIL because runtime policy/projection do not exist.

- [ ] **Step 3: Implement independent live/archive policy**

Create:

```python
@dataclass(frozen=True, slots=True)
class RuntimePolicy:
    collect_live_agg_trade: bool
    run_raw_trade_retention: bool
    process_agg_trade_archive: bool
    collect_candles: bool
    collect_funding: bool
    collect_open_interest: bool

    @classmethod
    def for_profile(cls, profile: RuntimeProfile) -> "RuntimePolicy": ...

def project_live_provider_configuration(
    configuration: ProviderConfiguration,
    policy: RuntimePolicy,
) -> ProviderConfiguration: ...
```

Use projected configuration only for provider subscription/readiness. Keep the original configuration
for archive planning, enabled statistics namespaces and metadata. Do not register/start raw trade
retention in training mode. Expose the resolved policy on app state for health projection.

- [ ] **Step 4: Run runtime tests**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/unit/test_phase11_runtime_profile.py tests/integration/test_phase11_runtime_profile.py -v`

Expected: PASS; normal-profile assertions remain unchanged.

- [ ] **Step 5: Commit**

```powershell
git add historian/src/historian/runtime/policy.py historian/src/historian/runtime/trade_runtime.py historian/src/historian/app.py historian/tests/unit/test_phase11_runtime_profile.py historian/tests/integration/test_phase11_runtime_profile.py
git commit -m "feat(historian): add rawless training runtime profile"
```

### Task 3: Static-cutoff resolver

**Files:**
- Modify: `historian/src/historian/domain/lifecycle.py`
- Create: `historian/src/historian/repositories/static_cutoffs.py`
- Create: `historian/src/historian/services/static_cutoffs.py`
- Modify: `historian/src/historian/domain/errors.py`
- Test: `historian/tests/unit/test_static_cutoffs.py`
- Test: `historian/tests/integration/test_static_cutoffs.py`

**Interfaces:**
- Consumes: explicit export selections, `StaticPolicy`, injected `clock: Callable[[], datetime]`.
- Produces: one frozen `StaticCutoffSnapshot` for Task 4 profile expansion and health in Task 8.

- [ ] **Step 1: Write failing domain/repository tests**

Cover 0-second delays, archive-final statistics lag, UTC minute alignment, no-final-statistics error,
and the sparse-feed Review Focus case:

```python
snapshot = await resolver.resolve(selections, evaluation_time=None)
assert snapshot.evaluation_time == frozen_now
assert snapshot.common_static_end == expected_final_statistics_end
assert snapshot.by_selection[funding_key].static_end == floor_minute(frozen_now)
assert snapshot.by_selection[oi_key].static_end == floor_minute(frozen_now)
```

Explicit `end > common_static_end` must raise `RangeNotFinalizedError` with stable details.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/unit/test_static_cutoffs.py tests/integration/test_static_cutoffs.py -v`

Expected: FAIL because resolver/repository do not exist.

- [ ] **Step 3: Implement lifecycle resolver**

Add exact types:

```python
class DataLifecycleState(StrEnum):
    PROVISIONAL = "provisional"
    STATIC = "static"

@dataclass(frozen=True, slots=True)
class SelectionStaticCutoff:
    selection_key: str
    static_end: datetime
    constrains_common_end: bool
    state: DataLifecycleState

@dataclass(frozen=True, slots=True)
class StaticCutoffSnapshot:
    evaluation_time: datetime
    common_static_end: datetime
    by_selection: tuple[SelectionStaticCutoff, ...]
```

`StaticCutoffRepository.latest_final_statistics_end(...)` and
`latest_closed_candle_end(...)` query terminal maxima without requiring gap-free density. Funding/OI
are non-constraining event/sparse selections and use policy time, not last observation. Resolver uses
one evaluation instant and returns sorted deterministic entries.

- [ ] **Step 4: Run static-cutoff tests**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/unit/test_static_cutoffs.py tests/integration/test_static_cutoffs.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add historian/src/historian/domain/lifecycle.py historian/src/historian/domain/errors.py historian/src/historian/repositories/static_cutoffs.py historian/src/historian/services/static_cutoffs.py historian/tests/unit/test_static_cutoffs.py historian/tests/integration/test_static_cutoffs.py
git commit -m "feat(historian): resolve reproducible static cutoffs"
```

### Task 4: Export request/manifest v2 and deterministic profile expansion

**Files:**
- Modify: `historian/src/historian/domain/exports.py`
- Create: `historian/src/historian/domain/export_profiles.py`
- Modify: `historian/src/historian/exports/manifest.py`
- Modify: `historian/src/historian/repositories/exports.py`
- Modify: `historian/src/historian/ingestion/tasks/exports.py`
- Test: `historian/tests/unit/test_export_domain.py`
- Test: `historian/tests/unit/test_export_manifest.py`
- Test: `historian/tests/integration/test_export_repository.py`

**Interfaces:**
- Consumes: canonical configured instruments and `StaticCutoffSnapshot` from Task 3.
- Produces: `TrainingExportRequest` v2 with exact selections and `ExportLifecycleManifest`; v1 decode/recovery remains supported.

- [ ] **Step 1: Write failing compatibility/profile tests**

Assert:

```python
expanded = expand_training_full_v1(profile_request, settings, cutoff_snapshot)
assert expanded.version == 2
assert expanded.end == cutoff_snapshot.common_static_end
assert {s.interval_seconds for s in expanded.selections if is_candle(s)} == {60}
assert len(expanded.selections) == 15  # 5 selections × 3 USD-M instruments
assert decode_export_request(encode_v1_fixture, capabilities).version == 1
assert decode_export_manifest(v1_manifest_fixture).version == 1
```

Also assert explicit end above cutoff, unsupported capability, duplicate instrument and selection
limit fail without creating a DB job.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/unit/test_export_domain.py tests/unit/test_export_manifest.py tests/integration/test_export_repository.py -v`

Expected: FAIL because v2 lifecycle/profile types do not exist.

- [ ] **Step 3: Implement v2 without breaking v1**

Extend the current dataclass instead of replacing durable identities:

```python
@dataclass(frozen=True, slots=True)
class StaticPolicySnapshot:
    candle_delay_seconds: int
    funding_delay_seconds: int
    open_interest_delay_seconds: int
    statistics_delay_seconds: int
    daily_archive_grace_seconds: int
    monthly_archive_grace_seconds: int

@dataclass(frozen=True, slots=True)
class ExportLifecycleRequest:
    profile_name: Literal["training_full_v1"]
    profile_version: Literal[1]
    evaluation_time: datetime
    common_static_end: datetime
    selection_static_cutoffs: tuple[SelectionStaticCutoff, ...]
    static_policy: StaticPolicySnapshot

@dataclass(frozen=True, slots=True)
class TrainingExportRequest:
    version: Literal[1, 2]
    start: datetime
    end: datetime
    selections: tuple[ExportSelection, ...]
    splits: tuple[TrainingSplit, ...] = ()
    lifecycle: ExportLifecycleRequest | None = None
```

Validation requires `version=1 ⇔ lifecycle is None` and `version=2 ⇔ lifecycle is present`.
`expand_training_full_v1(...)` emits candle60, PT1M/schema1, funding, OI60 and OI300 for each configured
USD-M instrument, sorted deterministically. Manifest v2 copies lifecycle metadata; manifest parsers and
stale-job recovery continue accepting v1. Serialize policy durations as integer seconds through
`StaticPolicySnapshot`; do not put Python `timedelta` values directly into durable JSON.

- [ ] **Step 4: Run export domain/repository tests**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/unit/test_export_domain.py tests/unit/test_export_manifest.py tests/integration/test_export_repository.py -v`

Expected: PASS for v1 fixtures and v2 profile cases.

- [ ] **Step 5: Commit**

```powershell
git add historian/src/historian/domain/exports.py historian/src/historian/domain/export_profiles.py historian/src/historian/exports/manifest.py historian/src/historian/repositories/exports.py historian/src/historian/ingestion/tasks/exports.py historian/tests/unit/test_export_domain.py historian/tests/unit/test_export_manifest.py historian/tests/integration/test_export_repository.py
git commit -m "feat(historian): add static training export profile"
```

### Task 5: REST/MCP profile request interfaces

**Files:**
- Modify: `historian/src/historian/services/exports.py`
- Modify: `historian/src/historian/api/schemas/exports.py`
- Modify: `historian/src/historian/api/routes/exports.py`
- Modify: `historian/src/historian/mcp/tools/exports.py`
- Modify: `historian/src/historian/mcp/server.py`
- Modify: `historian/src/historian/mcp/context.py`
- Modify: `historian/src/historian/app.py`
- Test: `historian/tests/integration/test_export_interfaces.py`

**Interfaces:**
- Consumes: `StaticCutoffService`, `expand_training_full_v1`, existing `TrainingExportService`.
- Produces: REST `POST /v1/datasets/exports/profiles/training-full-v1` and MCP `request_training_export_profile`, both returning existing `ExportStatusView`.

- [ ] **Step 1: Write failing REST/MCP parity tests**

Use a frozen clock and fake cutoff repository. Send omitted start/end and assert both transports create
the same v2 request. Send an end above common cutoff and assert the same error code/status details.
Assert the existing explicit Phase-9 endpoint/tool still creates version 1 requests.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/integration/test_export_interfaces.py -v`

Expected: FAIL because profile route/tool/service method do not exist.

- [ ] **Step 3: Implement shared service method and thin transports**

Add:

```python
@dataclass(frozen=True, slots=True)
class TrainingProfileExportRequest:
    profile_name: Literal["training_full_v1"] = "training_full_v1"
    start: datetime | None = None
    end: datetime | None = None
    evaluation_time: datetime | None = None

class TrainingExportService:
    async def request_profile_export(
        self, request: TrainingProfileExportRequest
    ) -> ExportStatusView: ...
```

Resolve defaults once, expand exact request, then call the existing create path. Transports contain no
cutoff queries/profile rules.

- [ ] **Step 4: Run interface tests**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/integration/test_export_interfaces.py -v`

Expected: PASS with REST/MCP parity.

- [ ] **Step 5: Commit**

```powershell
git add historian/src/historian/services/exports.py historian/src/historian/api/schemas/exports.py historian/src/historian/api/routes/exports.py historian/src/historian/mcp/tools/exports.py historian/src/historian/mcp/server.py historian/src/historian/mcp/context.py historian/src/historian/app.py historian/tests/integration/test_export_interfaces.py
git commit -m "feat(historian): expose full training export profile"
```

### Task 6: Derived candle aggregation repository

**Files:**
- Create: `historian/src/historian/repositories/derived_candles.py`
- Modify: `historian/src/historian/repositories/queries.py`
- Test: `historian/tests/integration/test_derived_candle_queries.py`
- Test: `historian/tests/integration/test_query_plans.py`

**Interfaces:**
- Consumes: stored closed/open 60-second `market_candles` and keyset query bounds.
- Produces: `QueryRepository.read_derived_candles(..., interval_seconds: Literal[300,900], ...) -> tuple[CandleRecord, ...]`.

- [ ] **Step 1: Write failing SQL behavior tests**

Seed exact 1m rows and assert OHLC first/max/min/last, volume/count/taker sums, UTC bucket alignment,
`source="derived_1m"`, and deterministic pagination. Add cases where one child is missing and where
one nullable child value is null:

```python
assert closed_bucket.quote_volume is None
assert incomplete_bucket_start not in {row.open_time for row in rows}
```

For `include_open=True`, assert only consecutive elapsed children form an `is_closed=False` current
bucket. Ensure query plan uses the candle series index and bounded range predicates.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/integration/test_derived_candle_queries.py tests/integration/test_query_plans.py -v`

Expected: FAIL because derived query path does not exist.

- [ ] **Step 3: Implement UTC-aligned aggregation**

Add a focused repository method using Timescale/PostgreSQL aggregation over exact interval-60 rows.
Closed buckets require `count(*) == interval_seconds / 60`, all children closed and full bucket end
within query end/cutoff. Nullable sums return null unless every child supplies the field. Do not insert
derived rows and do not call exchange adapters.

- [ ] **Step 4: Run repository/plan tests**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/integration/test_derived_candle_queries.py tests/integration/test_query_plans.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add historian/src/historian/repositories/derived_candles.py historian/src/historian/repositories/queries.py historian/tests/integration/test_derived_candle_queries.py historian/tests/integration/test_query_plans.py
git commit -m "feat(historian): derive five and fifteen minute candles"
```

### Task 7: Candle service, cursor and REST/MCP parity

**Files:**
- Modify: `historian/src/historian/services/queries.py`
- Modify: `historian/src/historian/services/serialization.py`
- Modify: `historian/src/historian/api/schemas/market.py`
- Modify: `historian/src/historian/mcp/tools/market.py`
- Modify: `historian/src/historian/app.py`
- Test: `historian/tests/integration/test_query_interfaces.py`
- Test: `historian/tests/integration/test_transport_parity.py`
- Test: `historian/tests/unit/test_cursor.py`
- Test: `historian/tests/unit/test_export_domain.py`

**Interfaces:**
- Consumes: Task-6 exact/derived repository paths and split capabilities from Task 1.
- Produces: public candle queries for 60/300/900 with unchanged keyset safety; export still rejects 300/900.

- [ ] **Step 1: Write failing service/transport/capability tests**

Assert REST and MCP responses match for 300/900, metadata declares `derived_1m`, cursor fingerprint
rejects reuse across intervals, range returns only full bucket starts, and open-bucket behavior matches
Task 6. Explicitly assert:

```python
with pytest.raises(UnsupportedIntervalError):
    validate_export_request(candle_export(interval_seconds=300), export_capabilities)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/integration/test_query_interfaces.py tests/integration/test_transport_parity.py tests/unit/test_cursor.py tests/unit/test_export_domain.py -v`

Expected: FAIL because service still queries exact interval and app shares query/export capabilities.

- [ ] **Step 3: Dispatch exact versus derived queries**

In `MarketQueryService.get_candles`, dispatch 60 to existing `read_candles` and 300/900 to
`read_derived_candles`. Keep `CandleQuery` public shape. Build `ExportCapabilities` from
`settings.export_candle_intervals_seconds`, never query intervals. Preserve interval in cursor
fingerprint/source semantics and do not expose SQL details through transports.

- [ ] **Step 4: Run query/export parity tests**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/integration/test_query_interfaces.py tests/integration/test_transport_parity.py tests/unit/test_cursor.py tests/unit/test_export_domain.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add historian/src/historian/services/queries.py historian/src/historian/services/serialization.py historian/src/historian/api/schemas/market.py historian/src/historian/mcp/tools/market.py historian/src/historian/app.py historian/tests/integration/test_query_interfaces.py historian/tests/integration/test_transport_parity.py historian/tests/unit/test_cursor.py historian/tests/unit/test_export_domain.py
git commit -m "feat(historian): serve derived candle intervals"
```

### Task 8: Health, end-to-end acceptance và operator documentation

**Files:**
- Modify: `historian/src/historian/runtime/models.py`
- Modify: `historian/src/historian/runtime/data_health.py`
- Modify: `historian/src/historian/runtime/trade_runtime.py`
- Modify: `historian/document/PUBLIC_CONTRACT.md`
- Modify: `historian/document/DATASET_CONTRACT.md`
- Modify: `historian/document/README.md`
- Modify: `historian/Taget.md`
- Test: `historian/tests/integration/test_phase11_data_health.py`
- Test: `historian/tests/integration/test_phase11_training_export.py`

**Interfaces:**
- Consumes: resolved runtime profile/static snapshot, v2 profile export and derived candle service.
- Produces: stable operational projection and Phase-11 acceptance evidence for predictEngine Phase 3.5.

- [ ] **Step 1: Write failing health/E2E acceptance tests**

Health must show active profile, common/per-selection static cutoff and intentionally-disabled raw
collector without a worker failure. E2E fake runtime must request one `training_full_v1` job, verify
15 exact selections under one snapshot, assert final-only rows and manifest lifecycle fields, then
query matching REST/MCP 5m/15m candles.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd historian; .\.venv\Scripts\python.exe -m pytest tests/integration/test_phase11_data_health.py tests/integration/test_phase11_training_export.py -v`

Expected: FAIL because health/acceptance wiring is incomplete.

- [ ] **Step 3: Implement health projection and update contracts**

Add aggregate-only public fields/codes; do not expose filesystem paths or provider secrets. Document
profile endpoint/tool, static semantics, query-derived candles, export-only-1m boundary, data-root
mounts and explicit cleanup handoff. Update `Taget.md` only for accepted Phase-11 contract; preserve
unrelated user edits.

- [ ] **Step 4: Run Phase-11 and full Historian verification**

Run:

```powershell
cd historian
.\.venv\Scripts\python.exe -m pytest tests/integration/test_phase11_data_health.py tests/integration/test_phase11_training_export.py -v
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit**

```powershell
git add historian/src/historian/runtime/models.py historian/src/historian/runtime/data_health.py historian/src/historian/runtime/trade_runtime.py historian/document/PUBLIC_CONTRACT.md historian/document/DATASET_CONTRACT.md historian/document/README.md historian/Taget.md historian/tests/integration/test_phase11_data_health.py historian/tests/integration/test_phase11_training_export.py
git commit -m "docs(historian): complete phase 11 training handoff"
```

## Final acceptance

From the configured Windows/Docker deployment:

```powershell
$env:AI_PROJECT_DATA_ROOT='D:/AIproject'
docker compose --profile app config --quiet
docker compose --profile app up -d --build
```

Request `training_full_v1`, wait for `completed`, download/read its manifest and verify the final
directory is available under `D:\AIproject\historian\exports\<export_id>`. Do not delete it until
predictEngine Phase 3.5 has published and verified its dataset receipt.
