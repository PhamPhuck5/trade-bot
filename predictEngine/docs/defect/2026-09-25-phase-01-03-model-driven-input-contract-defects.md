# Phase 1–3 Model-Driven Input Contract Defect and Remediation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** Sửa các diễn giải từ Phase 1–3 khiến global `market_v1` health bị dùng nhầm như
model-routing contract, đồng thời giữ nguyên boundary input-driven và strict label đã triển khai.

**Architecture:** Phase 1–3 tiếp tục chuẩn hóa dữ liệu thật, tạo feature cùng per-feature health
metadata và strict labels. Mỗi model/version ở Phase 4–5 mới khai báo `ModelInputContract` của
riêng nó; Phase 4–7 đánh giá input theo contract đó thay vì dùng trực tiếp global
`FeatureRow.quality_tier/gap_profile`. Orchestrator chỉ chuyển payload theo interface được công
bố; predictEngine không gọi, giám sát hoặc mô hình hóa Historian/exchange.

**Tech Stack:** Python 3.13, Pydantic 2, PyArrow/Parquet, pytest, Ruff, mypy strict, Markdown.

**Spec:**

- `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`
- `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md`
- `predictEngine/docs/specs/2026-09-25-phase-06-locked-oos-validation-backtest-design.md`

## Global Constraints

- Dữ liệu model dùng phải đến từ observation thật: raw records hoặc statistics được tính từ
  observation thật; không tạo synthetic market value, price, return hoặc outcome.
- Không có quy tắc bắt buộc ưu tiên raw. Mỗi pipeline/model được chọn raw, statistics thực tế hoặc
  kết hợp cả hai theo ablation/OOS evidence và mục tiêu tăng độ chính xác, miễn giữ đúng
  point-in-time semantics và lineage.
- Missingness augmentation chỉ tạo input-degradation variants bằng cách ẩn/làm stale input đã có;
  nó không mô phỏng Historian, exchange, network, retry hoặc ingestion implementation.
- `market_v1` là một versioned feature catalog/pipeline, không phải danh sách input bắt buộc cho
  mọi model hiện tại và tương lai.
- Mỗi model/version sở hữu một `ModelInputContract` cấu hình được. Model cần gì thì contract công
  bố đúng phần đó; feature mới được thêm cùng implementation và contract version mới.
- Contract envelope phải ổn định để orchestrator tích hợp, nhưng nội dung feature/requirement
  không bị đóng bằng một global allowlist cố định.
- Phase 1–3 không gọi Historian/exchange và không sở hữu endpoint, pagination, retry, connection
  state hoặc cách Historian thu thập dữ liệu. Phase 1 adapter được phép bảo toàn opaque transport
  metadata như `next_cursor` từ canonical payload để trả caller, nhưng không diễn giải hay sử dụng
  nó để tự query.
- Input/source lineage trong predictEngine chỉ là opaque snapshot/artifact ID hoặc checksum của
  dữ liệu thực sự đã dùng; không chứa Historian internals.
- Training/evaluation giữ strict point-in-time và strict outcome. Runtime lateness/freshness là
  policy cấu hình ở Phase 7, không làm nới leakage boundary offline.
- Primary inference failure, artifact corruption hoặc schema mismatch không bao giờ kích hoạt
  fallback model.

## Review Focus

1. Một row thiếu feature mà model không dùng vẫn phải eligible cho primary nếu mọi contracted
   input đều đạt policy; test thuộc Phase 4 population selector.
2. Một row global `FULL` nhưng contracted feature stale/missing phải bị model-relative assessment
   hạ xuống fallback hoặc unsupported; test thuộc Phase 4 contract evaluator.
3. Natural và simulated degradation phải giữ cùng strict outcome của base example; test Phase 3
   hiện có tiếp tục bắt invariant này.
4. Contract mới thêm feature chưa có implementation phải fail bằng stable reason, không âm thầm
   bỏ field hoặc giả giá trị; test thuộc Phase 5 bundle validation.
5. Orchestrator có thể đọc interface document mà không cần biết model internals, trong khi
   predictEngine không cần biết Historian internals; contract round-trip test thuộc Phase 5.

---

## 1. Kết quả audit code Phase 1–3

Baseline tại thời điểm ghi defect:

```text
pytest: 129 passed
ruff:   passed
mypy:   passed trên 27 source files
```

Code Phase 1–3 nhất quán với contract cũ. Defect nằm chủ yếu ở việc các tài liệu downstream dùng
global feature health làm model eligibility, không phải ở parser, label hoặc dataset writer.

### 1.0. Kết quả execution audit ngày 2026-09-26

Trên branch `fix/predict-engine-phases-01-03-hardening`, D-01 đến D-03 không yêu cầu thêm
architectural production-code delta:

- Phase 1 chỉ normalize archive/Historian payload và bảo toàn opaque transport metadata; không có
  network/query/retry implementation.
- Phase 2 chỉ tạo values, masks, ages, coverage, source quality và global diagnostics; không có
  model-role router.
- Phase 3 chỉ giữ observation/simulation lineage, strict targets và omissions; không có
  primary/fallback population selector.

Execution review vẫn tìm thấy ba defect hành vi cụ thể trong contract Phase 1–3 hiện hữu và đã khóa
bằng failing regression tests trước khi sửa: trade khác identity từ archive và Historian phải được
gộp thay vì chọn bỏ một nguồn; simulated gap không được nâng natural `PARTIAL` thành full; ongoing
simulated gap phải làm giảm coverage của minute đã đóng ngay từ thời điểm gap bắt đầu.

Các sửa đổi trên không đưa `ModelInputContract`, model-relative population selection hoặc runtime
routing vào Phase 1–3. Những implementation này vẫn bắt đầu từ Phase 4 đúng theo contract đích;
mọi thay đổi Phase 1–3 tiếp theo cũng phải có defect hành vi cụ thể và failing test, không tạo
abstraction chỉ để khớp câu chữ tài liệu.

### 1.1. Không phải defect: `source_cutoff` và `computed_at`

`MarketStatisticsRecord` chỉ visible khi `end_time <= as_of` và `source_cutoff <= as_of`.
`computed_at` là processing/lineage timestamp, không thay thế event-time cutoff. Statistics lịch
sử có thể được recompute sau này từ observation thật; dùng `computed_at` làm historical
availability sẽ loại sai các row hợp lệ.

Quy tắc này giữ nguyên. Nếu một model sau này cần mô phỏng operational availability “as-was”,
contract đó phải dùng một observation/publication timestamp có semantics riêng; không tái diễn
giải `computed_at`.

### 1.2. Defect D-01: ownership wording ở Phase 1

Một số câu hiện mô tả caller/orchestrator như bên tự chọn source/payload. Boundary đúng là:

```text
model/bundle contract định nghĩa input
        ↓
orchestrator thực thi transport/materialization
        ↓
Phase 1 adapter normalize payload được cung cấp
```

Phase 1 adapter không cần biết model và không cần thêm client. `next_cursor` hiện có chỉ là opaque
metadata do caller dùng cho pagination, không phải Historian operation do engine sở hữu.
Remediation chỉ sửa contract/docs, không thay `ArchiveFileSource` hoặc
`HistorianServiceSource`.

### 1.3. Defect D-02: global `market_v1` health bị dùng như model health

`FeatureRow` hiện cung cấp value, mask, age, coverage, source quality, family coverage và global
tier/profile. Đây là data/feature diagnostics hợp lệ. Sai lệch xuất hiện khi Phase 3–7 suy ra:

```text
global FULL       == primary eligible
global DEGRADED   == fallback eligible
```

Một model không dùng funding không được route fallback chỉ vì funding missing. Ngược lại, một
contract có age limit riêng có thể coi input không đạt dù global row vẫn usable.

Remediation: giữ global fields để audit; thêm model-relative assessment ở Phase 4–7, nhận
`FeatureRow + ModelInputContract` và trả eligibility/reasons riêng.

### 1.4. Defect D-03: Phase 3 nhận quyền chọn population quá sớm

Phase 3 hiện mô tả `primary` và `fallback` views dựa vào `variant_kind` cùng global tier/profile.
Phase 3 chưa biết model nào sẽ được train, nên không đủ thông tin để quyết định role.

Remediation: Phase 3 chỉ persist observation/simulation lineage, strict label và đầy đủ per-feature
health metadata. Phase 4–5 sở hữu population selection theo model contract. `UNAVAILABLE` do mất
price/time anchor và invalid outcome vẫn bị omit theo invariant hiện tại.

### 1.5. Không mở rộng scope sang Historian/exchange

predictEngine không kiểm tra dữ liệu được Historian lấy bằng WebSocket, REST hay archive, không
theo dõi reconnect và không tái tạo ingestion. Nó chỉ validate payload theo interface của model và
feature/data contracts đã công bố.

Missingness scenarios được phép thao tác input có thật để tạo variant phục vụ fallback research:

- ẩn contracted feature/family;
- giữ natural gaps đã quan sát;
- tạo stale contracted input nếu contract dùng age;
- tạo multi-feature degradation có scenario ID.

Chúng không được tạo giá, return, volume, funding, OI hoặc outcome giả.

## 2. Contract đích

### 2.1. Stable envelope, extensible content

Logical interface cho integration:

```text
describe_input_contract(bundle_id, horizons) -> PublishedModelInputContract
predict(request, supplied_input)              -> PredictionEnvelope
```

`PublishedModelInputContract` có schema version ổn định nhưng nội dung theo bundle/model version.
Ít nhất nó mô tả:

- contract/bundle/model role/task/horizon identity;
- ordered predictor columns;
- feature/pipeline implementation version;
- required input names và type/shape/time semantics;
- primary completeness/freshness policy;
- fallback-supported missing/stale conditions;
- opaque schema references cần để caller serialize đúng payload.

Model contract không chứa Historian URL, database table, pagination policy, retry policy hoặc
exchange connection details. Opaque `next_cursor` của một input batch không trở thành model
semantics hoặc evaluation lineage.

### 2.2. Model-relative assessment

```text
assess(feature_row, model_input_contract)
  -> role eligibility
  -> contracted missing/stale reasons
  -> supported/unsupported degradation condition
```

Global tier/profile vẫn được xuất để diagnostics nhưng không override assessment này.

### 2.3. Extensibility rule

- Chọn subset khác của feature đã implement: chỉ cần contract/config mới và retrain/evaluate.
- Thêm feature formula/provider mới: thêm implementation, tests và contract version mới.
- Thêm input data family mới: thêm canonical adapter/record semantics tương ứng; không nhét opaque
  value chưa hiểu vào model matrix.
- Không tạo global fixed mapping buộc mọi model dùng cùng feature/source requirements.

## 3. Remediation tasks cho Phase 1–3

### Task 1: Sửa Phase 1 ownership contract

**Files:**

- Modify: `predictEngine/README.md`
- Modify: `predictEngine/docs/plans/2026-09-20-phase-01-data-inputs-implementation.md`
- Modify: `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`

**Interfaces:**

- Consumes: `ArchiveFileSource`, `HistorianServiceSource`, `MarketDataBatch` hiện có.
- Produces: boundary text thống nhất rằng predictEngine định nghĩa input contract và orchestrator
  chỉ thực thi transport/materialization.

- [ ] Không thêm HTTP/MCP/database/exchange client vào predictEngine.
- [ ] Không đổi Phase 1 adapter signatures.
- [ ] Xóa mọi câu ngụ ý orchestrator tự quyết feature/schema/model input.
- [ ] Giữ payload source implementation-neutral.

### Task 2: Khóa semantics Phase 2 là feature diagnostics, không phải routing truth

**Files:**

- Modify: `predictEngine/docs/plans/2026-09-20-phase-02-point-in-time-features-implementation.md`
- Modify: `predictEngine/README.md`
- Modify: `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`

**Interfaces:**

- Consumes: `FeatureRow` cùng values/masks/ages/coverage/source quality/global tier/profile.
- Produces: documented handoff để Phase 4–7 derive model-relative assessment.

- [ ] Giữ `market_v1` formulas và hiện trạng code.
- [ ] Ghi rõ global tier/profile chỉ là diagnostics của feature-set version.
- [ ] Ghi rõ missing feature model không dùng không được tự kích hoạt fallback.
- [ ] Giữ strict `source_cutoff` semantics; không đổi sang `computed_at`.
- [ ] Giữ missingness augmentation ở model-input layer và cấm synthetic market/outcome values.

### Task 3: Chuyển quyền chọn model population khỏi Phase 3

**Files:**

- Modify: `predictEngine/docs/plans/2026-09-21-phase-03-multi-horizon-labels-dataset-implementation.md`
- Modify: `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`

**Interfaces:**

- Consumes: immutable Phase 3 dataset với per-feature health và strict labels.
- Produces: role-neutral dataset handoff cho Phase 4 model-contract selection.

- [ ] Không đổi strict outcome, label, split hoặc artifact immutability.
- [ ] Không dùng Phase 3 global view để tuyên bố primary/fallback eligibility cuối cùng.
- [ ] Giữ natural/simulated lineage tách biệt.
- [ ] Giữ opaque `source_snapshot_id`; không thêm Historian internals.

### Task 4: Đồng bộ Phase 4–6 với contract đích

**Files:**

- Modify: `predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md`
- Modify: `predictEngine/docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md`
- Modify: `predictEngine/docs/specs/2026-09-25-phase-05-5-research-strategy-simulation-design.md`
- Modify: `predictEngine/docs/specs/2026-09-25-phase-06-locked-oos-validation-backtest-design.md`

**Interfaces:**

- Consumes: role-neutral Phase 3 artifact và candidate/bundle-owned input contracts.
- Produces: consistent baseline populations, bundle manifests, OOS routing và interface document.

- [ ] Phase 4 freezes a candidate input contract before population materialization.
- [ ] Phase 5 bundles primary/fallback input contracts and publishes integration interface.
- [ ] Phase 6 replays frozen contracts and measures both accuracy and prediction availability.
- [ ] Phase 5.5 removes Historian-specific materialization/config ownership language.

## 4. Verification

Document consistency checks:

```powershell
rg -n "Primary population chỉ gồm original|variant_kind=original.*FULL|orchestrator sở hữu materialization|Historian connection/time|computed_at.*availability" predictEngine/docs predictEngine/README.md
```

Expected: không còn câu nào biến global Phase 2 health thành universal model-role selector; không
còn Historian-specific operational requirement trong predictEngine plans/specs; `computed_at`
chỉ xuất hiện với semantics lineage.

Code regression baseline sau khi remediation code được triển khai:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m mypy src
```

Expected: tất cả exit `0`. Các Phase 4–6 tests mới phải thêm model-contract cases trong Review
Focus; không sửa expected value của strict-label tests Phase 3.

## 5. Exit criteria

- Phase 1–3 vẫn xử lý dữ liệu thật và strict labels như hiện tại.
- Không component nào trong predictEngine sở hữu Historian/exchange operation.
- Global feature tier/profile không còn là universal routing truth.
- Mỗi Phase 4–6 candidate/bundle/evaluation truy vết được tới đúng model input contract.
- Bundle xuất interface document đủ để orchestrator cung cấp input mà không cần biết model
  internals.
- Dedicated fallback được train/evaluate trên degradation của contracted inputs, không trên mọi
  missing field trong feature catalog và không trên synthetic market data.
