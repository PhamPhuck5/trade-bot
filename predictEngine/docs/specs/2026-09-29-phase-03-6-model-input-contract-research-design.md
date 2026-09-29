# Thiết kế Phase 3.6 — Nghiên cứu thủ công ModelInputContract

**Ngày:** 2026-09-29

**Trạng thái:** Đã self-review; chờ người dùng phê duyệt trước khi viết implementation plan.

**Phạm vi:** predictEngine Phase 3.6. Phase này tạo một research dossier thủ công để đề xuất input
contract cho các candidate của Phase 4–5. Nó không thêm pipeline, production code, model training,
population selection hoặc runtime routing.

**Nguồn quyết định:**

- `predictEngine/docs/specs/2026-09-29-phase-03-5-historian-export-dataset-materialization-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md`
- `predictEngine/docs/specs/2026-09-25-phase-05-5-research-strategy-simulation-design.md`
- `predictEngine/docs/defect/2026-09-25-phase-01-03-model-driven-input-contract-defects.md`
- `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`

## 1. Mục tiêu

Phase 3.6 tách việc tìm hiểu input phù hợp khỏi Phase 3.5 và khỏi experiment implementation. Sau khi
Phase 3.5 có dataset/coverage evidence thật, người nghiên cứu phải xem từng feature family và từng
candidate model, ghi lại bằng chứng, rồi đề xuất các `ModelInputContract` để Phase 4 xem xét.

Thành công nghĩa là:

1. mọi candidate trong phạm vi có một disposition rõ: `PROPOSED`, `REJECTED` hoặc `DEFERRED`;
2. mỗi input được đề xuất hoặc loại bỏ đều truy vết được tới feature semantics, coverage evidence và
   nguồn kỹ thuật;
3. primary/fallback được nghiên cứu riêng theo model-relative input, không suy từ global quality tier;
4. Phase 4 có thể review, sửa và freeze contract mà không phải nghiên cứu lại từ đầu;
5. locked OOS, target values và model metrics chưa bị nhìn trước.

## 2. Phương án được chọn

Phase 3.6 là một phase tài liệu thủ công, không phải một executable analysis pipeline.

Research dossier được lưu tại:

```text
predictEngine/docs/research/phase-03-6-model-input-contracts/
├── README.md                         # phạm vi, phương pháp, kết luận và decision log
├── source-register.md                # nguồn, phiên bản/ngày truy cập và claim được hỗ trợ
├── feature-family-assessment.md      # đánh giá từng family/input
└── candidate-contract-proposals.md   # proposal matrix và contract đề xuất
```

Không tạo JSON/YAML có thể bị hiểu nhầm là frozen runtime contract. Proposal dùng Markdown có cấu
trúc và stable proposal ID. Phase 4 mới chuyển proposal đã được duyệt thành canonical contract có
content-derived ID.

### 2.1. Phương án không chọn

- Không thêm code tự động chọn feature/contract. Coverage là evidence, không phải quyết định model.
- Không nhét nghiên cứu vào Phase 3.5 vì Phase 3.5 chỉ materialize dataset trung lập với model.
- Không để Phase 4 vừa nghiên cứu từ đầu vừa implement experiment; việc đó làm contract dễ bị chọn
  sau khi đã nhìn metric.
- Không tạo một contract chung cho mọi task, horizon, role hoặc model family.

## 3. Boundary trách nhiệm

### 3.1. Phase 3.6 sở hữu

- đọc feature catalog/schema, availability semantics và lineage của Phase 2–3.5;
- đọc coverage evidence thật do Phase 3.5 xuất;
- nghiên cứu tài liệu chính thức và primary sources liên quan tới candidate model/input;
- đánh giá feature family, leakage risk, missing/null semantics và model compatibility;
- đề xuất ordered predictors, required companion columns và eligibility rules;
- ghi uncertainty, phản biện, evidence còn thiếu và acceptance checks cho Phase 4.

### 3.2. Phase 3.6 không sở hữu

- thêm/sửa feature implementation, label, scenario hoặc dataset;
- đọc target values, execution outcomes, model metrics hoặc locked-OOS rows;
- train/fit/score model, chạy ablation, HPO hoặc backtest;
- quyết định model winner, primary/fallback bundle hoặc supported production conditions;
- freeze `ModelInputContract`, sinh content-derived contract ID hoặc integration interface;
- sửa dữ liệu để đạt coverage mong muốn.

Phase 4 có quyền chấp nhận, sửa hoặc bác proposal trước khi freeze. Phase 5 chỉ dùng contract Phase 4
đã freeze; Phase 6 chỉ đánh giá bundle/contract đã khóa.

## 4. Input nghiên cứu

### 4.1. Repo evidence

- Phase-2 feature definitions, point-in-time/availability semantics và implementation version;
- Phase-3 label/horizon/cost contracts và forbidden leakage boundaries;
- Phase-3.5 dataset manifest, schema, coverage report, omission report và lineage checksums;
- Phase-4 baseline/anomaly candidate matrix;
- Phase-5 LightGBM/XGBoost task semantics và fallback lifecycle;
- Phase-6 evaluation requirements.

### 4.2. External evidence

Ưu tiên theo thứ tự:

1. official library documentation/versioned API references;
2. original papers hoặc peer-reviewed research;
3. exchange/source documentation cho market-data semantics;
4. high-quality secondary material chỉ khi primary source không trả lời câu hỏi.

Mỗi external claim phải có URL/identifier, title, publisher/authors, publication/version date, access
date và phạm vi claim. Không dùng search snippet, nội dung marketing hoặc một bài blog đơn lẻ làm cơ
sở duy nhất cho contract.

### 4.3. Data evidence được phép đọc

Phase 3.6 chỉ đọc schema, lineage và input-health evidence từ development period. Boundary nghiên cứu
mặc định chừa 180 ngày static cuối cùng làm locked OOS theo handoff Phase 3.5. Nếu coverage artifact
không tách được development khỏi locked OOS thì Phase 3.6 phải ghi `EVIDENCE_PARTITION_UNSAFE` và dừng
phần data-backed proposal; không được mở locked rows để làm thủ công.

Không được đọc target column, future outcome bar, execution price, target distribution hoặc metric
liên hệ feature-target. Predictive usefulness và ablation thuộc Phase 4.

## 5. Đơn vị nghiên cứu

Proposal được lập theo:

```text
task × horizon × role × model_family × feature_implementation_version
```

Phạm vi ban đầu:

- task: `direction`, `forward_return`, `realized_risk`;
- horizon: `5m`, `15m`, `60m`;
- role: `primary`, `fallback`;
- Phase-4 trainable baselines: multinomial Logistic Regression cho direction; Ridge và Elastic Net
  cho return/risk;
- Phase-5 core candidates: LightGBM và XGBoost cho ba task;
- Isolation Forest dùng anomaly input contract riêng của Phase 4, được đánh giá trong dossier nhưng
  không giả thành supervised `task × horizon` contract;
- naive/no-change baselines được ghi rõ là không cần learned-model input contract;
- CatBoost và deep learning ở trạng thái `DEFERRED` trừ khi một spec khác mở lại phạm vi.

Không copy toàn bộ contract giống nhau cho mọi cell. Dossier được phép định nghĩa một base proposal
và các delta theo task/horizon/role/model family, nhưng mỗi cell vẫn phải resolve ra đúng một
disposition và một ordered input set cụ thể.

## 6. Feature-family assessment

Ít nhất các family sau phải được đánh giá riêng:

- price/return và time anchor;
- volatility/range;
- liquidity/volume;
- trade activity/flow từ final PT1M statistics;
- funding;
- open interest 1m/5m và age semantics;
- BTC target so với ETH/SOL context;
- missing masks, ages, per-feature coverage và family coverage;
- source-quality audit fields và global diagnostics.

Mỗi family row phải ghi:

- exact implemented columns và feature implementation version;
- point-in-time availability, null/missing/age semantics;
- development coverage theo instrument/time segment và contiguous-gap evidence;
- expected model compatibility, scaling/shape concern và known failure mode;
- leakage/shortcut risk;
- external rationale và repo evidence references;
- proposal: required, optional challenger, fallback-only, diagnostic-only, forbidden hoặc deferred;
- evidence còn thiếu và Phase-4 check cần chạy.

Các cấm đoán hiện hành phải được giữ nguyên: target/outcome/execution-price columns, IDs/lineage,
`quality_tier`, `gap_profile` và `sq__*` không trở thành predictors. Instrument ID không được dùng làm
shortcut predictor. Một input không được model dùng không được làm row mất primary eligibility.

## 7. Candidate proposal contract

Mỗi proposal có ít nhất:

- stable `proposal_id` và trạng thái `PROPOSED|REJECTED|DEFERRED`;
- task, horizon, role, model family/version scope;
- source dataset/schema và feature implementation versions;
- ordered predictor columns với dtype, shape và null semantics;
- required `f__*`, `m__*`, `a__*`, `c__*`, `fc__*` companion inputs;
- primary completeness/freshness policy hoặc fallback-supported degradation conditions;
- price/time anchor invariants và unsupported reason codes;
- development coverage evidence references;
- external-source references và claim mapping;
- rejected alternatives và lý do;
- assumptions, confidence, unresolved questions và Phase-4 validation gates;
- explicit statement: proposal chưa phải frozen `ModelInputContract`.

Proposal không được tuyên bố một fallback condition là production-supported. Nó chỉ đề xuất condition
để Phase 4/5 kiểm tra support, performance và stability.

## 8. Phương pháp nghiên cứu

Thứ tự bắt buộc:

1. freeze source dataset/checksum, feature catalog và development/locked boundary dùng cho research;
2. lập inventory toàn bộ implemented feature/health columns và forbidden columns;
3. lập source register trước khi rút ra recommendation;
4. đánh giá từng feature family bằng repo semantics, development coverage và external evidence;
5. lập proposal matrix đầy đủ cho mọi research unit;
6. viết contract proposals theo base-plus-delta nhưng resolve được exact ordered columns;
7. thực hiện leakage/shortcut/null/freshness review chéo;
8. ghi decision log, rejected/deferred items và handoff gates cho Phase 4.

Không được chọn input dựa trên việc nhìn target correlation hoặc thử model trước rồi viết lý do sau.
Nếu hai nguồn mâu thuẫn, dossier ghi cả hai, đánh giá applicability và hạ confidence; không silent-pick.

## 9. Review và quality gates

Research dossier chỉ hoàn tất khi:

- mọi proposal-matrix cell có disposition;
- mọi predictor resolve tới một implemented Phase-3.5 column;
- mọi required input có companion health semantics phù hợp;
- mọi external claim có source-register entry;
- mọi recommendation phân biệt rõ evidence, inference và assumption;
- không có target/locked-OOS/model-metric evidence;
- primary/fallback rules là model-relative;
- proposal không dùng ngôn ngữ `frozen`, `approved`, `supported in production` hoặc `model-ready`;
- một reviewer có thể tái lập vì sao input được đề xuất mà không cần hỏi tác giả.

Review findings được phân loại `BLOCKING`, `IMPORTANT`, `MINOR`. `BLOCKING` gồm leakage, locked-OOS
access, predictor không tồn tại, thiếu source cho claim quyết định hoặc proposal tự nhận là frozen.

## 10. Error và uncertainty vocabulary

Dossier dùng stable research reason ít nhất:

- `EVIDENCE_PARTITION_UNSAFE`
- `FEATURE_IMPLEMENTATION_UNAVAILABLE`
- `FEATURE_SEMANTICS_AMBIGUOUS`
- `COVERAGE_EVIDENCE_INSUFFICIENT`
- `EXTERNAL_EVIDENCE_CONFLICT`
- `LEAKAGE_RISK_UNRESOLVED`
- `MODEL_FAMILY_SCOPE_DEFERRED`
- `PROPOSAL_REJECTED_BY_INVARIANT`

Reason code mô tả trạng thái nghiên cứu, không được reuse như runtime routing code nếu Phase 4 chưa
định nghĩa mapping rõ ràng.

## 11. Handoff sang Phase 4

Phase 4 nhận research dossier, source dataset/checksum và proposal IDs. Trước khi freeze contract,
Phase 4 phải:

1. xác minh proposal còn khớp schema/feature implementation;
2. chọn hoặc sửa proposal trước khi đọc predictive metrics;
3. persist review decision và exact changes so với proposal;
4. freeze canonical contract rồi mới materialize model-relative population/folds;
5. dùng development-only ablation/OOS evidence để accept/reject enriched inputs;
6. giữ locked OOS sealed tới Phase 6.

Không có auto-promotion từ proposal sang canonical contract.

## 12. Documentation integration

Khi thực hiện Phase 3.6 phải cập nhật roadmap để chèn Phase 3.5 và Phase 3.6 giữa Phase 3 và Phase 4,
và cập nhật Phase-4 design từ “tự nghiên cứu/freeze” thành “review proposal rồi freeze”. Những thay đổi
này không được làm Phase 4 phụ thuộc vào một proposal cụ thể; dossier là input có thể bị bác.

## 13. Exit criteria

- Research dossier thủ công tồn tại đủ bốn file và không chứa executable selection pipeline.
- Source register truy vết được mọi claim ảnh hưởng contract.
- Feature-family assessment bao phủ toàn bộ implemented market-v1 inputs và forbidden metadata.
- Proposal matrix bao phủ Phase-4 linear baselines, Phase-5 LightGBM/XGBoost, primary/fallback và ba
  horizon; naive/anomaly/deferred families có disposition rõ.
- Mỗi proposed cell resolve ra exact ordered columns và health/freshness semantics.
- Không đọc target, predictive metric hoặc locked OOS.
- Phase 4 có explicit review/freeze gate và không bị buộc chấp nhận proposal.
