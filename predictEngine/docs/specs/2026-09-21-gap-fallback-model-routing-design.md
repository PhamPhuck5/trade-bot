# Thiết kế Gap-Aware Fallback Model và Live Routing

**Trạng thái:** Đã duyệt; là nguồn quyết định cho các plan Phase 2–7 và Phase 9–10.

**Phạm vi:** predictEngine Phase 2–7 và Phase 9; Risk/OMS integration ở Phase 10 chỉ nhận
quyết định routing/safety đã audit, không được triển khai sớm trong tài liệu này.

**Quyết định chính:** Mỗi `task × horizon` có một primary model và một fallback model chuyên
xử lý feature gap. Không tạo model riêng cho từng gap pattern trong MVP.

**Revision 2026-10-04 / Phase 3.6 r2:** Primary và fallback là hai processing/model pipelines
riêng, không chỉ hai estimators trên một vector đã xử lý chung. Xem
[dual-pipeline design](../research/phase-03-6-model-input-contracts/dual-pipeline-design.md).
Mỗi role sở hữu input/projection, preprocessing, train population, fitted model,
calibration và uncertainty riêng; có thể dùng chung canonical source/PIT/pure feature builders.
Full V1 cần validated pair trên phạm vi material gap/stale đã khai báo trước; primary-only
là partial/restricted research state, không hoàn thiện yêu cầu gap-resilient V1.

## 1. Mục tiêu

- Vẫn tạo prediction có lineage rõ khi live input thiếu một phần feature nhưng còn đủ dữ liệu
  thiết yếu để định vị thị trường tại `as_of`.
- Huấn luyện fallback model trên natural gaps và feature-gap scenarios mô phỏng, trong khi
  label luôn lấy từ future outcome đầy đủ và không bị biến đổi.
- Tách ba quyết định độc lập: feature quality, model routing và execution safety.
- Giới hạn số artifact: đúng một fallback model cho mỗi `task × horizon`, không nhân model
  theo mọi tổ hợp missing feature.
- Đo riêng accuracy, calibration và kết quả sau cost của fallback theo quality tier và gap
  profile trước khi cho phép sử dụng ngoài shadow/paper flow.

## 2. Ngoài phạm vi

- Fallback model không sửa data gap, không forward-fill observation và không tạo synthetic
  market value.
- Fallback model không thay thế market-data reconciliation, WebSocket reconnect hoặc
  Historian gap repair.
- Fallback model không được dùng để che primary-model crash, artifact corruption hoặc schema
  mismatch.
- Prediction hợp lệ không tự động cho phép đặt order. Position sizing, exchange-side stop,
  cancel/flatten và quyền mở vị thế thuộc Risk/OMS.
- Không tạo một fallback model cho từng gap profile trong MVP.

## 3. Lý do domain

Gap live là trạng thái vận hành có thể dự đoán trước trong crypto market infrastructure, không
chỉ là lỗi hiếm. Binance USDⓈ-M WebSocket giới hạn lifetime connection, có ping/pong timeout
và yêu cầu resync state khi stream sequence không liên tục. REST cũng có thể tăng latency trong
thị trường biến động. Vì vậy missingness live có thể tương quan với volatility/regime và không
được giả định là random độc lập.

Nguồn tham chiếu:

- Binance USDⓈ-M WebSocket connection rules:
  <https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Connect>
- Binance USDⓈ-M local order-book resync rules:
  <https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly>

Hệ quả thiết kế:

- Random cell dropout đơn thuần không đủ để đại diện live gap.
- Gap scenarios phải mô tả degradation của contracted model inputs như contiguous missing,
  single-family và multi-family gaps. Chúng không mô phỏng Historian/exchange operation và không
  tạo synthetic market values.
- Current executable price và execution/account state phải được kiểm tra độc lập với feature
  vector trước khi signal có thể đi tiếp tới trading system.

## 4. Thuật ngữ và invariants

### 4.1. Global feature health và model-relative input assessment

- `FULL`: core feature coverage/freshness đạt policy đầy đủ và không có model-feature gap
  (`gap_profile=none`). Optional family gap được support cap tier ở `DEGRADED`, không biến row
  thành `UNAVAILABLE`.
- `DEGRADED`: có gap hoặc stale/partial family nhưng feature row còn đủ ý nghĩa.
- `MINIMAL`: chỉ còn tập thông tin tối thiểu và price/time anchor vẫn hợp lệ.
- `UNAVAILABLE`: thiếu hoặc stale price/time anchor, hoặc core observation không còn ý nghĩa.

Tier/profile trên `FeatureRow` mô tả toàn bộ feature-set version và được giữ để diagnostics. Nó
không phải universal routing truth. Mỗi candidate/bundle phải có versioned `ModelInputContract`;
assessment chiếu values/masks/ages/coverage lên contracted inputs rồi mới quyết định role
eligibility. Missing feature model không dùng không tự kích hoạt fallback.

### 4.2. Model role

- `PRIMARY`: nhận row pass primary input contract của model.
- `FALLBACK`: nhận row fail primary contract vì contracted input degradation nhưng pass fallback
  contract/capability của model.

Một “fallback model” nghĩa là một model role dùng chung cho các supported model-relative
degradation conditions. Do
predictEngine train riêng theo task và horizon, artifact vật lý vẫn là một fallback artifact
cho mỗi `task × horizon`.

### 4.3. Execution/data health

Data/anomaly health là gate độc lập, ít nhất phải biểu diễn:

- current price/time anchor còn trong freshness budget;
- supplied input khớp model contract và không chứa hard-invalid value;
- anomaly state không `UNSAFE`;
- request và artifact version tương thích.

predictEngine vẫn input-driven và không tự gọi hoặc xác minh exchange/Historian. Risk/OMS kiểm tra
execution/account/tradability và đưa ra quyết định order cuối ở boundary riêng.

### 4.4. Training outcome

Với horizon `h` và execution proxy `next_minute_*_v1`, label cần đúng `h+1` closed one-minute
bars tại start times `t, t+1, ..., t+h`. Entry price lấy từ bar `[t,t+1)`, exit price lấy từ
bar `[t+h,t+h+1)`, nên `label_end_time = t+h+1 minute`.

Mọi outcome bar phải liên tục, đạt outcome coverage policy và có price của proxy đã chọn. Nếu
thiếu ground truth, toàn bộ `base_example × horizon` bị omit với stable reason. Không forward-
fill, nội suy hoặc dùng last-known price để tạo label.

Quy tắc outcome chỉ áp dụng lúc tạo dataset. Live inference không có future outcome và không
được dùng outcome availability để quyết định có chạy fallback hay không.

## 5. Kiến trúc tổng thể

```text
MarketDataBatch -> shared PIT / structural guards
                         │
             ┌───────────┴───────────┐
             ▼                       ▼
     PRIMARY pipeline spec    FALLBACK pipeline spec
     own features/projection  own features/projection
     own transforms/model     own transforms/model
     own calibration          own calibration
             └───────────┬───────────┘
                         ▼
                  Contract-based router
                  primary pass -> PRIMARY
                  validated degradation + fallback pass -> FALLBACK
                  unsupported/unsafe -> NO_PREDICTION
```

Sơ đồ không yêu cầu gọi hai models: assess primary trước; chỉ khi input degradation hợp lệ
mới assess/chạy fallback. Offline dùng role-neutral Phase-3.5 rows và strict labels;
live dùng đúng processing specification/fitted state của role đã chọn. Không duplicate
fetch/store, không tự sửa gap và không làm stale values vượt limit thành observed mới.

Data-health gate phải chạy trước router. Router chỉ chọn model; nó không được nới lỏng health
gate vì fallback artifact tồn tại.

## 6. Gap profile contract

Mỗi feature-set row có một global `gap_profile` deterministic để diagnostics. Model-relative gap
condition được derive bằng cách chỉ xét inputs contract khai báo, cùng masks, coverage, ages và
source quality. Cả hai không được suy ra từ exception text.

MVP hỗ trợ các stable profile ID:

- `missing_trade_activity`
- `missing_funding`
- `missing_open_interest`
- `missing_market_context`
- `partial_core_window`
- `multi_family_gap`

Một row có nhiều optional-family gaps dùng `multi_family_gap`. Core gap luôn ưu tiên
`partial_core_window` nếu chỉ có core bị ảnh hưởng; nếu core và family khác cùng thiếu thì dùng
`multi_family_gap`. Chi tiết missing fields vẫn nằm trong mask/coverage maps, không bị mất khi
profile được rút gọn.

Invariant contract: `FULL` luôn đi với `none`; `DEGRADED/MINIMAL` luôn có profile khác `none`.
Anchor cũ hơn full-freshness budget nhưng vẫn usable được xếp `partial_core_window`, tránh tạo
một degraded row không route được.

Các ID trên là vocabulary `market_v1`, không phải global allowlist cho mọi model/version. Bundle
công bố conditions nó support trong `ModelInputContract`; model/feature implementation mới được
phép thêm condition ID có version. Contracted condition không được support phải tạo routing result
`UNSUPPORTED_INPUT_CONDITION`, không âm thầm chạy primary model.

## 7. Dataset cho fallback model

### 7.1. Base example và variants

Một base example được định danh bởi:

```text
exchange × market_type × symbol × decision_time × horizon × label_set_version
```

Feature variants của base example:

- `original`: feature row quan sát tự nhiên.
- `natural_gap`: row quan sát có gap thật nhưng outcome hoàn chỉnh.
- `simulated_gap:<scenario_id>`: row được tạo bằng deterministic missingness scenario chỉ trên
  input khả dụng tại hoặc trước `decision_time`.

Mỗi variant có:

- `base_example_id`
- `feature_variant_id`
- `missingness_scenario_id | None`
- `gap_profile`
- `quality_tier`
- toàn bộ values, masks, ages, coverage và source-quality maps.

Label được tính đúng một lần từ outcome nguyên vẹn rồi gắn cho mọi eligible variant của cùng
base example. Nếu outcome không hợp lệ ở một horizon, mọi variant của base example tại horizon
đó đều bị omit.

### 7.2. Split và leakage control

- Temporal split/purge/embargo áp dụng theo `base_example_id`, không theo từng variant độc lập.
- Mọi variants của cùng base example phải nằm trong cùng fold.
- Missingness augmentation chỉ chạy sau khi base fold assignment đã được chốt, hoặc builder
  phải enforce group assignment tương đương.
- Scenario generator không được đọc future outcome để quyết định mask nào sẽ áp dụng.
- Dataset manifest ghi count theo `horizon × quality_tier × gap_profile × variant_kind`.

### 7.3. Training populations

- Phase 3 artifact là role-neutral và giữ toàn bộ per-feature health metadata.
- Primary population: observed rows pass frozen primary contract của candidate, kể cả row có
  global gap ở feature candidate không dùng.
- Fallback population: natural/simulated variants fail primary vì contracted input degradation
  nhưng pass frozen fallback contract.
- `UNAVAILABLE` rows không thuộc training population của model nào.
- Missing value tiếp tục là `NaN` kèm mask; không tạo schema riêng cho từng gap condition.

## 8. Model bundle

Mỗi production candidate bundle theo `task × horizon` chứa:

- primary model artifact/version;
- fallback model artifact/version;
- primary/fallback processing manifests, projection/transform artifacts hoặc explicit
  identity/native-NaN policy, output orders và checksums riêng;
- primary và fallback calibration artifact riêng;
- `feature_set_version` và ordered feature columns;
- primary/fallback `ModelInputContract` IDs và canonical documents;
- required inputs, type/shape/time semantics và freshness policy cho từng role;
- supported fallback degradation conditions;
- generated integration interface cho orchestrator;
- training dataset/manifest/checksums;
- metric report theo tier/profile;
- rollback-compatible previous bundle reference.

Phase 4 freeze intended operating envelope, required material-gap/bounded-delay classes
và support gates trước model metrics. Phase 5 support discovery không được biến việc mất
mandatory class thành full V1 completion. Phase 6 PRIMARY_ONLY_VALIDATED ghi nhận partial
progress; deployment cho mục tiêu hai nhánh cần đủ paired validation, rồi shadow/paper gates.

Ví dụ logical bundle:

```text
direction_5m_bundle_v1
├── primary_model
├── primary_calibration
├── fallback_model
├── fallback_calibration
└── routing_manifest
```

Không dùng fallback cho row đã chọn primary khi primary inference throw exception. Trường hợp đó trả
`PRIMARY_INFERENCE_ERROR`; dùng fallback sẽ che lỗi artifact/runtime và tạo behavior không được
đánh giá trước.

## 9. Live routing contract

| Health/anomaly gate | Primary contract | Fallback contract/capability | Kết quả |
|---|---|---|---|
| Block | Bất kỳ | Bất kỳ | `NO_PREDICTION` |
| Pass | Pass | Bất kỳ | Chạy primary |
| Pass | Fail vì contracted degradation | Pass và condition supported | Chạy fallback |
| Pass | Fail | Fail hoặc condition unsupported | `NO_PREDICTION` |

Fallback artifact thiếu, checksum sai, không load được hoặc schema mismatch đều fail closed thành
`FALLBACK_UNAVAILABLE`; không chuyển sang primary.

Một fallback prediction ở tier `MINIMAL` có thể được ghi log/shadow/paper như prediction hợp lệ
nếu health gate pass. Nó không tự cấp quyền mở vị thế live; quyền đó được cấu hình và kiểm tra ở
Risk/OMS dựa trên evidence Phase 6/9/10.

Prediction envelope/audit log phải có:

- `selected_model_role`
- `selected_model_version`
- `model_bundle_version`
- global `quality_tier/gap_profile` để diagnostics
- `model_input_contract_id`
- model-relative eligibility/degradation reason
- `fallback_reason | None`
- `feature_set_version`
- `as_of`
- freshness/coverage summary
- data-health result/version
- routing result/reason
- trace/idempotency identifiers

## 10. Phase ownership

| Phase | Trách nhiệm cần bổ sung |
|---|---|
| Phase 2 | Sinh feature và global diagnostics; giữ per-feature masks/ages/coverage/source quality; tạo input-only missingness variants |
| Phase 3 | Sinh base IDs/variants; reuse strict labels; group variants trong temporal split; persist role-neutral health/scenario lineage |
| Phase 4 | Freeze candidate input contract; materialize primary/fallback populations; metrics theo model-relative condition |
| Phase 5 | Train/calibrate primary và fallback; đóng gói contract/interface/routing capabilities theo task × horizon |
| Phase 6 | Replay frozen contracts; so sánh primary-under-contracted-degradation, fallback, naive/no-prediction; đo accuracy và availability |
| Phase 7 | Công bố interface, đánh giá input theo bundle contract, anomaly gate và deterministic model router |
| Phase 9 | Thu gap distribution thật, calibration decay và routing evidence trong shadow; không auto-promote |
| Phase 10 | Risk/OMS quyết định quyền trade, size, stops và hành vi khi đang có position mà feed suy giảm |

## 11. Verification và promotion gates

### 11.1. Unit/integration invariants

- Feature gap không được thay đổi label của cùng base example.
- Outcome gap omit mọi variants tại horizon bị ảnh hưởng.
- Primary-contract pass route primary; fallback-contract pass route fallback; unsupported hoặc
  `UNAVAILABLE` không route.
- Global gap ở feature model không dùng không được làm thay đổi role.
- Unsupported profile và missing/corrupt fallback artifact fail closed.
- Primary exception không kích hoạt fallback.
- Full và degraded variants của cùng base example không được nằm khác fold.
- Dataset artifact giữ `feature_source_quality` dưới audit columns `sq__<feature>`; các cột này
  không tự động trở thành model feature.
- Replay cùng request, feature row và bundle tạo cùng routing/model output.

### 11.2. Fallback promotion evidence

Fallback chỉ được promote khỏi research/shadow khi:

- beat naive/no-prediction benchmark và primary-under-gap baseline trên walk-forward OOS;
- calibration chấp nhận được riêng cho `DEGRADED` và `MINIMAL`;
- không suy giảm nghiêm trọng ở từng supported model-relative degradation condition;
- stress test contracted contiguous/burst và multi-input gaps pass;
- latency/memory nằm trong runtime budget;
- shadow report cho thấy contracted degradation evidence không lệch nghiêm trọng khỏi live input;
- bundle có rollback target và audit/replay đầy đủ.

Không dùng một global metric để che profile tệ. Supported profile chỉ được ghi vào routing
manifest khi profile đó pass gate riêng.

## 12. Tác động lên tài liệu hiện có

Sau khi spec được duyệt:

- Cập nhật Phase 2 implementation plan: gap-profile contract và feature-only missingness.
- Cập nhật Phase 3 implementation plan: strict outcome giữ nguyên, thêm variants/group split,
  source-quality persistence và omission invariants.
- Cập nhật roadmap Phase 4–7/9 với primary/fallback lifecycle.
- Cập nhật `BL-003`: dedicated fallback per `task × horizon` đã được chọn; numeric routing và
  promotion thresholds vẫn cần benchmark.
- Khi viết implementation plan cho Phase 4–7, dùng spec này làm nguồn quyết định duy nhất về
  artifact roles và routing semantics.

## 13. Acceptance criteria của thiết kế

- Không có đường routing nào dùng primary khi contracted inputs fail primary contract.
- Global gap ở feature không nằm trong model contract không tự kích hoạt fallback.
- Không có đường routing nào dùng fallback để che primary runtime failure.
- Outcome-label strictness không bị nới vì nhu cầu fallback training.
- Natural và simulated feature gaps có lineage tách biệt.
- Một fallback model hỗ trợ nhiều gap profiles nhưng metrics/promotion vẫn được gate theo từng
  profile.
- `MINIMAL` có thể sinh prediction qua fallback khi data health pass, nhưng không tự động cấp
  quyền trade.
- Mọi phase có owner rõ; predictEngine không biến thành data collector hoặc OMS.
