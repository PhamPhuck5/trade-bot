# Thiết kế Phase 3.6 — Nghiên cứu thủ công ModelInputContract

**Ngày:** 2026-09-29

**Cập nhật thiết kế:** 2026-10-04, revision `p36-r2`: primary/fallback là hai pipeline xử lý/model riêng;
nghiên cứu vẫn độc lập tương đối với Phase 3.5.

**Trạng thái:** `RESEARCH_ACCEPTANCE_PASS` — gate research/design r2 đã review/audit riêng,
không kế thừa PASS r1 và không chứng nhận data/model/runtime readiness.
Xem [current receipt](../acceptance/2026-10-04-phase-03-6-dual-pipeline-design.md).
Candidate proposals vẫn `PROPOSED / PRE_COVERAGE`, không phải contract đã freeze.

**Phạm vi:** predictEngine Phase 3.6. Phase này tạo một research dossier thủ công để đề xuất input
contract và thiết kế hai processing/model pipelines cho Phase 4–7. Nó không implement pipeline,
production code, model training, population selection hoặc runtime routing.

**Nguồn quyết định:**

- `predictEngine/docs/specs/2026-09-29-phase-03-5-historian-export-dataset-materialization-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md`
- `predictEngine/docs/specs/2026-09-25-phase-05-5-research-strategy-simulation-design.md`
- `predictEngine/docs/defect/2026-09-25-phase-01-03-model-driven-input-contract-defects.md`
- `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`

## 1. Mục tiêu

Phase 3.6 tách việc quyết định thiết kế input khỏi Phase 3.5 và khỏi experiment implementation.
Nghiên cứu semantics/model compatibility có thể bắt đầu từ feature catalog và contracts Phase 1–3,
không cần đợi Phase 3.5 backfill/export xong. Nó có thể giao thêm nhiệm vụ cho các phase khác.
Phase 3.5 vẫn materialize dataset trung lập với model; Phase 4 kết hợp dossier với development
coverage thật trước khi freeze/train. Hoàn tất thiết kế không đồng nghĩa dữ liệu đã đủ để train.

Thành công nghĩa là:

1. mọi candidate trong phạm vi có một disposition rõ: `PROPOSED`, `REJECTED` hoặc `DEFERRED`;
2. mỗi input được đề xuất hoặc loại bỏ đều truy vết được tới feature semantics và nguồn kỹ thuật;
   coverage chưa có được ghi là thiếu evidence, không tự suy ra từ việc có schema/export;
3. primary/fallback có thiết kế xử lý/input/preprocessing/train/calibration riêng theo model-relative
   contract, không chỉ đổi estimator hoặc suy từ global quality tier;
4. Phase 4 có thể review, sửa và freeze contract mà không phải nghiên cứu lại từ đầu;
5. locked OOS, target values và model metrics chưa bị nhìn trước;
6. có đường V1 chỉ dùng feature hiện có; feature/source mới được đánh giá độ khó, vấn đề và đưa
   vào backlog V2 đúng owner, không biến thành dependency bắt buộc của V1.

## 2. Phương án được chọn

Phase 3.6 là một phase tài liệu thủ công, không phải một executable analysis pipeline.

Research dossier được lưu tại:

```text
predictEngine/docs/research/phase-03-6-model-input-contracts/
├── README.md                         # phạm vi, phương pháp, kết luận và decision log
├── source-register.md                # nguồn, phiên bản/ngày truy cập và claim được hỗ trợ
├── feature-family-assessment.md      # đánh giá từng family/input
├── candidate-contract-proposals.md   # proposal matrix và contract đề xuất
└── dual-pipeline-design.md           # role lifecycle, V1 feasibility và downstream obligations
```

Không tạo JSON/YAML có thể bị hiểu nhầm là frozen runtime contract. Proposal dùng Markdown có cấu
trúc và stable proposal ID. Phase 4 mới chuyển proposal đã được duyệt thành canonical contract có
content-derived ID.

### 2.1. Phương án không chọn

- Không thêm code tự động chọn feature/contract. Coverage là evidence, không phải quyết định model.
- Không nhét nghiên cứu vào Phase 3.5 vì Phase 3.5 chỉ materialize dataset trung lập với model.
- Không để Phase 4 vừa nghiên cứu từ đầu vừa implement experiment; việc đó làm contract dễ bị chọn
  sau khi đã nhìn metric.
- Không khóa một universal contract cho mọi task, horizon, role hoặc model family. Một bộ input
  khởi đầu dùng chung được phép nếu từng cell có ID, rationale và rule cụ thể; Phase 4 có quyền sửa.

## 3. Boundary trách nhiệm

### 3.1. Phase 3.6 sở hữu

- đọc feature catalog/schema, availability semantics và lineage của Phase 2–3.5;
- đọc development-only input-health evidence khi đã có và an toàn; thiếu nó không chặn semantic research;
- nghiên cứu tài liệu chính thức và primary sources liên quan tới candidate model/input;
- đánh giá feature family, leakage risk, missing/null semantics và model compatibility;
- đề xuất ordered predictors, required companion columns và eligibility rules;
- thiết kế role-specific pipeline manifests, projection/preprocessing/populations/calibration và
  paired V1 completion policy; không tuyên bố các artifact/runtime đó đã implement;
- ghi uncertainty, phản biện, evidence còn thiếu và acceptance checks cho Phase 4.
- lập yêu cầu bổ sung: derived/model feature thuộc predictEngine; observation/statistics/export
  upstream thuộc Historian. Yêu cầu chưa implement nằm trong backlog, không giả thành V1 column.

### 3.2. Phase 3.6 không sở hữu

- thêm/sửa feature implementation, label, scenario hoặc dataset;
- đọc target values, execution outcomes, model metrics hoặc locked-OOS rows;
- train/fit/score model, chạy ablation, HPO hoặc backtest;
- quyết định model winner, primary/fallback bundle hoặc supported production conditions;
- freeze `ModelInputContract`, sinh content-derived contract ID hoặc integration interface;
- sửa dữ liệu để đạt coverage mong muốn.

Phase 4 có quyền chấp nhận, sửa hoặc bác proposal trước khi freeze. Phase 5 chỉ dùng contract Phase 4
đã freeze; Phase 6 chỉ đánh giá bundle/contract đã khóa.

### 3.3. Hai gate khác nhau

- `DESIGN_REVIEW_READY`: dossier đầy đủ, proposals resolve được trên implemented catalog,
  sources/rationale/null/PIT rules rõ, future work có owner. Không đòi acceptance thật của 3.5.
- `RESEARCH_ACCEPTANCE_PASS`: final review/exit-criterion audit và document verification đã
  hoàn tất, không còn Critical/Important findings mở. Đóng phase nghiên cứu, không tự approve
  candidate contracts, dữ liệu hay production support; không cần chờ acceptance của 3.5.
- `DATA_CONFIRMED_FOR_FREEZE`: Phase 4 có dataset identity/checksums và development-only evidence
  cho eligibility/support/freshness của proposal đã review. Đây mới là gate trước freeze/train.

Disposition `PROPOSED|REJECTED|DEFERRED` tách khỏi evidence scope
`IMPLEMENTATION_CHECKED|PRE_COVERAGE`. Feature membership cũng có thể phải sửa sau coverage, không
chỉ sửa threshold. Không dùng chữ `CONFIRMED` để ngụ ý empirical predictive value.

## 4. Input nghiên cứu

### 4.1. Repo evidence

- Phase-2 feature definitions, point-in-time/availability semantics và implementation version;
- Phase-3 label/horizon/cost contracts và forbidden leakage boundaries;
- Phase-3.5 output contract và implemented schema; dataset manifest/coverage/omissions/checksums
  thật được bổ sung khi đã publish, không điền identity giả để hoàn thành dossier;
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

Phần semantic/source research vẫn tiếp tục. Full-range `coverage.json` không tự trở thành
development-only evidence. Chỉ yêu cầu evidence đủ cho quyết định contract: coverage hữu dụng,
eligible counts và các burst/segment lớn ảnh hưởng input, không điều tra mọi gap nhỏ của lịch sử.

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

Không copy một universal contract rồi coi như đã nghiên cứu từng cell. Dossier được phép dùng
starting input profile chung có rationale và policy khác theo role/model family, định nghĩa
base-plus-delta khi cần; mỗi cell vẫn phải resolve ra đúng một disposition và ordered input set.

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
- development coverage theo instrument/time segment và material-gap evidence khi có; nếu chưa có,
  ghi `COVERAGE_EVIDENCE_INSUFFICIENT` và chỉ rõ bước xác nhận trước freeze;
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
- required `f__*`, `m__*`, `a__*`, `c__*` companion inputs; `fc__*` chỉ khi proposal thật sự
  dùng nó và không gate unused members;
- primary completeness/freshness policy hoặc fallback-supported degradation conditions;
- role-specific feature/projection/processing manifest proposal và fitted-state ownership;
- paired primary reference, intended mandatory degradation classes và unsupported-state policy;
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

1. ghi repo revision, implemented feature catalog, nguồn draft và boundary dự kiến; chỉ ghi dataset
   identity/checksum thật khi có artifact an toàn, còn lại là `NOT_AVAILABLE_FOR_THIS_RESEARCH`;
2. lập inventory toàn bộ implemented feature/health columns và forbidden columns;
3. lập source register trước khi rút ra recommendation;
4. đánh giá từng feature family bằng repo semantics và external evidence; dùng development coverage
   nếu an toàn, còn không ghi uncertainty cụ thể;
5. lập proposal matrix đầy đủ cho mọi research unit;
6. viết contract proposals theo base-plus-delta nhưng resolve được exact ordered columns;
7. thực hiện leakage/shortcut/null/freshness review chéo;
8. ghi decision log, rejected/deferred items và handoff gates cho Phase 4.
9. tách future features/upstream additions vào backlog V2, ghi độ khó, nguồn, PIT/storage risks và
   điều kiện mở; không triển khai chúng trong phase nghiên cứu này.
10. tự review kiến trúc hai nhánh và cập nhật specs downstream/gap-routing/roadmap; primary-only
    chỉ là partial result. Full V1 phải có cả hai nhánh đạt gates cho operating envelope đã freeze.

Không được chọn input dựa trên việc nhìn target correlation hoặc thử model trước rồi viết lý do sau.
Nếu hai nguồn mâu thuẫn, dossier ghi cả hai, đánh giá applicability và hạ confidence; không silent-pick.

## 9. Review và quality gates

Research dossier chỉ hoàn tất khi:

- mọi proposal-matrix cell có disposition;
- mọi predictor của active V1 proposal resolve tới một implemented Phase-3.5 column;
  proposed new features chỉ tồn tại ở backlog V2 và không giả làm active contract;
- mọi required input có companion health semantics phù hợp;
- mọi external claim có source-register entry;
- mọi recommendation phân biệt rõ evidence, inference và assumption;
- không có target/locked-OOS/model-metric evidence;
- primary/fallback rules là model-relative;
- primary/fallback processing lifecycle riêng, có exact proposal cho current-catalog V1 và
  intended material-gap/stale scope; không copy một primary vector rồi chỉ đổi model;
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

Phase 4 nhận research dossier/proposal IDs và nhận dataset/checksum riêng từ Phase 3.5. Trước khi freeze contract,
Phase 4 phải:

1. xác minh proposal còn khớp schema/feature implementation;
2. xác nhận development-only coverage/eligible support, chọn hoặc sửa proposal trước khi đọc
   predictive metrics; thiếu evidence thì dừng freeze, không yêu cầu nghiên cứu semantics làm lại;
3. persist review decision và exact changes so với proposal;
4. freeze canonical contract rồi mới materialize model-relative population/folds;
5. dùng development-only ablation/outer-validation evidence để accept/reject enriched inputs trong
   một experiment protocol đã khai báo; không dùng locked OOS để chọn feature;
6. giữ locked OOS sealed tới Phase 6.

Không có auto-promotion từ proposal sang canonical contract.

## 12. Documentation integration

Khi thực hiện Phase 3.6 phải cập nhật roadmap để biểu diễn Phase 3.5 và Phase 3.6 là hai nhánh
data/design cùng bàn giao cho Phase 4,
và cập nhật Phase-4 design từ “tự nghiên cứu/freeze” thành “review proposal rồi freeze”. Những thay đổi
này không được làm Phase 4 phụ thuộc vào một proposal cụ thể; dossier là input có thể bị bác.

Revision r2 cập nhật cả Phase 4/5/5.5/6 và Phase-7 plan/shared routing contract: role-specific
processing artifacts, paired evaluation/handoff và full-V1 acceptance. Required degradation
classes được review/freeze trước model metrics; thiếu fallback evidence là pending/partial,
không được đổi nghĩa thành full V1 PASS. Phase 7 có thể nhận primary-only cho restricted
diagnostics, nhưng không quảng bá đó là hệ thống đã đạt mục tiêu chịu gap/stale.

CORE14/CORE21 primary và ROBUST8 fallback là starting designs, không khóa một universal
input list. Model processing mới phải implement/verify ở đúng phase thực thi; feature formula
hoặc source mới chưa có vào V2 backlog, không là prerequisite của current-catalog V1.

## 13. Exit criteria

- Research dossier có đủ bốn file nền cùng dual-pipeline design r2, không executable selector.
- Source register truy vết được mọi claim ảnh hưởng contract.
- Feature-family assessment bao phủ toàn bộ implemented market-v1 inputs và forbidden metadata.
- Proposal matrix bao phủ Phase-4 linear baselines, Phase-5 LightGBM/XGBoost, primary/fallback và ba
  horizon; naive/anomaly/deferred families có disposition rõ.
- Mỗi proposed cell resolve ra exact ordered columns và health/freshness semantics.
- Có thiết kế lifecycle riêng cho cả hai roles, bounded-gap/stale scope, artifact ownership
  và phân biệt full paired acceptance với primary-only partial progress.
- Không đọc target, predictive metric hoặc locked OOS.
- Phase 4 có explicit review/freeze gate và không bị buộc chấp nhận proposal.
- V1 không phụ thuộc feature/source mới; V2 requests được ghi vào
  `predictEngine/backlog/` và, chỉ nếu cần upstream change, `historian/backlog_document/`.
- Coverage/real-data acceptance còn thiếu được ghi rõ ở handoff, không bị trình bày là đã pass.
