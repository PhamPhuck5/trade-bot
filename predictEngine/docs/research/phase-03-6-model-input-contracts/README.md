# Phase 3.6 — Model-input design dossier

Research revision: `p36-r2`, 2026-10-04. Status: `RESEARCH_ACCEPTANCE_PASS`;
all empirical eligibility/support decisions remain `PRE_COVERAGE`.

[Current receipt/ledger](../../acceptance/2026-10-04-phase-03-6-dual-pipeline-design.md).
[r1 receipt](../../acceptance/2026-10-04-phase-03-6-research-design.md) chỉ là historical
acceptance cho revision trước; không tự chứng nhận r2 hoặc các docs đã sửa.

Đây là kết quả nghiên cứu thủ công, không phải implementation plan, runtime contract,
training run hay bằng chứng Phase 3.5 đã hoàn tất. Không thêm code, không chạy model,
không mở dataset rows/targets hoặc locked OOS trong lượt nghiên cứu này.

## 1. Kết luận cho V1

PredictEngine V1 có thể dùng catalog `market_v1` hiện có, không phải chờ datasetV2.
Đề xuất khởi đầu là **CORE14**: return, volatility, range, volume/VWAP và taker flow.
**CORE21** thêm bảy trade-activity inputs là alternative được khai báo trước, cần
development coverage đủ để justify sử dụng. Trade statistics do Historian tính từ
aggTrades; dataset/model không cần giữ raw aggTrade archives.

Mỗi proposal được resolve riêng theo task, horizon, role và model family. Hai profile
không phải universal fixed contract hoặc lời khẳng định predictive value. Cùng feature
set khởi đầu ở các horizon giúp giảm research scope; không chứng minh chúng tối ưu
hoặc buộc future candidates dùng giống nhau.

Primary/fallback chỉ nhìn contracted features. Missing OI/funding/context không làm
CORE14/CORE21 mất primary. **Fallback ROBUST8** là nhánh xử lý/model riêng: tám values
đã có + factual masks/ages/coverage =32 predictors, không copy primary feature vector.
Hai nhánh có projection, preprocessing, population, fitted model, calibration và uncertainty
riêng; có thể tái sử dụng normalized data/PIT/pure feature functions.
Full V1 phải có cả hai nhánh đạt gates trong phạm vi suy giảm được khai báo trước.
Primary-only chỉ là tiến độ nghiên cứu một phần, không hoàn thiện mục tiêu chịu gap/stale.
Phase 3.5 không phải tạo simulated-gap canonical dataset để dossier này hoàn tất.

Funding/OI/context/calendar đã có columns nhưng chưa được chọn vào default V1.
Đây không phải kết luận chúng vô ích. Trailing realized-risk, richer rolling features,
OI effective-interval companions, basis/order-book và metadata PIT chưa có đầy đủ
implementation/source contracts: đưa sang backlog, không ghi là inputs V1.

## 2. Hồ sơ và decision hierarchy

- [Source register](source-register.md): sources đã kiểm tra và giới hạn applicability.
- [Feature-family assessment](feature-family-assessment.md): đủ 38 values, 10 families,
  companion semantics, decisions và failure modes.
- [Candidate proposals](candidate-contract-proposals.md): 66 supervised base cells,
  CORE14-R08 và CORE21-R08 alternatives, anomaly và naive/deferred dispositions.
- [Dual-pipeline design](dual-pipeline-design.md): processing lifecycle riêng, ROBUST8
  rationale, intended degradation envelope, implementation difficulty và downstream gates.
- [Spec](../../specs/2026-09-29-phase-03-6-model-input-contract-research-design.md): boundary/gates.

Thứ tự ưu tiên: yêu cầu người dùng cập nhật về design/V1/V2; các later contracts/specs
về model-relative routing; implemented semantics/schema; handoff 3.5; external rationale.
Draft là evidence cần phản biện, không là instruction hoặc contract canonical.

Repo audit: main `5b534412cffd636c62aeb76fb222c0fa2eb77b2d` là baseline catalog/formulas;
**active implementation pin** là Phase-3.5 branch `de2e8dc494f15b74ba644e2b391e2a6e2672b706`,
không chỉ packaging. Branch đã tính candle VWAP từ quote/base volume và sửa Historian-export
gap/coverage semantics. Main còn `vwap=None` cho candle-only minute bars, nên không được
claim CORE14 primary candle-only chạy đầy đủ trên main revision đó. CORE14 không cần
trade statistics khi dùng active branch code và actual candle fields phù hợp; đây là
code đã implement, không phải chờ Phase-3.5 data acceptance hoặc làm feature V2 mới.
Không giả định code branch đã merge main; Phase 4 phải dùng/verify đúng implementation.
Các docs/dirty changes hiện có không được coi là committed snapshot của hai SHAs trên.

Draft reviewed: `2026-10-03-phase-03-6-model-input-contract-research.md`, supplied in
user Downloads; draft ghi main revision trùng audit trên. Không sửa file nguồn Downloads.
Dataset identity/checksums: `NOT_AVAILABLE_FOR_THIS_RESEARCH`; không dùng smoke receipt
để ngụ ý canonical full-history acceptance. Library doc versions không phải installed pins.

## 3. Review draft: giữ, sửa, không dùng cho V1

| Finding | Disposition trong dossier |
|---|---|
| PIT, forbidden predictors, contract-owned population; linear/tree missingness khác nhau | Giữ, đối chiếu implementation và official docs |
| Research không phải chờ export đầy đủ | Giữ; sửa spec cũ thành hai gate data/design |
| 21 values / 84 fallback predictors | CORE21 giữ như primary alternative; r2 thay fallback bằng ROBUST8/32 có pipeline riêng. CORE14 dùng active branch candle-VWAP implementation |
| Cùng inputs cho mọi model/horizon | Chỉ là starting proposal có IDs/rationale; Phase 4 có quyền sửa trước metrics |
| Chỉ numeric thresholds cần mở lại sau coverage | Bác: feature membership, fallback feasibility và profile lựa chọn cũng có thể thay đổi |
| Fallback chỉ có tên condition / cùng profile primary | Thay bằng explicit ROBUST8 processing/model lifecycle, essentials, health rules, calibration riêng và mandatory operating envelope |
| Funding + OI bundling | Tách; sparse funding không áp dense coverage 0.95; OI thiếu lịch sử/interval evidence là vấn đề riêng |
| `fc__*` dùng thay per-feature rules | Bác; family minimum có thể bằng 0 vì feature model không dùng bị missing |
| Isolation Forest dedup chỉ decision point | Sửa: giữ variant riêng, bỏ horizon duplication và normalize weight theo decision |
| `vol_h` dùng cho RiskPersistence | Không chấp nhận silent mapping; defer exact persistence, V1 giữ median-risk/linear/GBDT |
| Naive baseline đã covered nhưng không liệt kê | Liệt kê đầy đủ theo Phase-4 suite |
| Full-range coverage/age bins hiện tại đủ xác nhận mọi rule | Bác; chưa có development-only joint eligibility và bins không phân giải chính xác 120s |
| Paper có kết quả tốt => feature tương ứng hữu ích cho BTC futures 1m | Bác suy luận đó; external evidence chỉ hỗ trợ hypothesis, không thay repo experiment |

## 4. Hai gate và evidence còn thiếu

`DESIGN_REVIEW_READY` có nghĩa schema/semantics/proposals/backlog đã viết để review.
`RESEARCH_ACCEPTANCE_PASS` ghi nhận phase research đã review/verify xong; không tự approve
input contracts cụ thể hoặc thay thế empirical evidence.
`DATA_CONFIRMED_FOR_FREEZE` thuộc Phase 4, sau khi nhận artifact thật từ Phase 3.5.

Trước freeze cần: actual manifest/checksums/schema/config revision; development boundary
chừa locked static tail mặc định 180 ngày; counts theo contract/role/horizon; missing/age/
coverage của selected inputs; các đoạn thiếu kéo dài hoặc material segments có thể làm
population lệch đáng kể. Không đòi audit mọi gap nhỏ hoặc “hoàn hảo” hóa dữ liệu.

Full-range `coverage.json` hiện tại là audit metadata, không tự là safe research evidence.
Age bins 0–60/61–300 không xác nhận threshold 120. Marginal feature health không xác nhận
joint CORE14/CORE21 eligibility. Có selection OI/funding không chứng minh có records PIT.
Nếu không partition an toàn, ghi `EVIDENCE_PARTITION_UNSAFE`, dừng data-backed confirmation
nhưng vẫn tiếp tục thiết kế. Locked OOS rows/health/metrics không dùng chọn feature.

## 5. Nhiệm vụ bổ sung cho các phase, không triển khai trong 3.6

| ID / owner | Deliverable và gate | V1 hay V2 |
|---|---|---|
| D36-01 / Phase 3.5 handoff | Publish actual five-file package + preparation-config/code lineage; không chọn model role, không đổi catalog vì proposal | V1, acceptance riêng |
| D36-02 / Phase 4 | Tạo development-only projected health/eligible counts từ artifact có checksum; verify membership và thresholds trước freeze, không scan sealed tail | V1, bắt buộc trước freeze |
| D36-03 / Phase 4 | Review profile theo từng candidate, persist exact inputs/rules/rejected alternatives và train-only transform output order; freeze canonical ID | V1 |
| D36-04 / Phase 4 | Ghi RiskPersistence `DEFERRED` cho current catalog; median-risk/linear vẫn chạy; thiếu mapping khi cố request persistence phải error, không silent substitute | V1 design correction |
| D36-05 / Phase 4–5 | Fallback pipeline/population/support/performance/calibration riêng; augmentation nếu cần là artifact/config riêng, không sửa canonical 3.5 | V1 bắt buộc để complete; thiếu support là pending |
| D36-06 / Phase 5 | Đóng gói từng role processing manifest/transform/model/calibration; union inputs, intersection conditions qua ba tasks; không auto support proposals | V1 |
| D36-07 / Phase 5.5–6 | Funding để tính PnL là requirement độc lập với funding predictor; thiếu payment data phải báo/loại scenario theo protocol, không mặc định zero cost | V1 evaluation dependency |
| D36-08 / Phase 6–7 | Full V1 cần validated pair và required degradation classes; PRIMARY_ONLY_VALIDATED chỉ partial/restricted; structural guards và replay từng pipeline | V1 |
| D36-09 / Phase 9–10 | Đo live missingness/cost drift; thay rule/weights phải version/revalidate. Risk/OMS vẫn sở hữu trade permission | V1 vận hành sau này |
| D36-10 / PredictEngine + Historian backlogs | Mở feature/data packets mới dưới đây; dataset/feature version mới và budget trước implementation | V2, không prerequisite V1 |

Không mở rộng Phase 3.6 thành workflow fit/calibration/feature selection bằng metric.
Phase 0–3 giữ boundary data/PIT/labels; Phase 8 vẫn là quyết định opaque prediction
persistence; Phase 11 Risk-controlled limited-live và Phase 12 GPU/DL không bị thay scope.
Phase 5.5 dùng strategy research, không chuyển prediction thành order trong engine.

## 6. New-feature requests và chi phí

- [PredictEngine V2 feature packet](../../../backlog/2026-10-04-market-v2-model-input-candidates.md).
- [Historian datasetV2 upstream packet](../../../../historian/backlog_document/2026-10-04-dataset-v2-model-input-data.md).

Độ khó là relative design estimate, không phải số ngày đã benchmark: thấp = dùng source
có sẵn và formula nhỏ; vừa = temporal/window/version/parity work; cao = source lịch sử,
storage/recovery/PIT chưa có. Backlog IDs liên kết owner, không yêu cầu implement toàn bộ.

## 7. Self-review và giới hạn kết luận

Đã đối chiếu Phase 0–12 roadmap và các detailed plans/specs hiện có (Phase 1–3.5,
gap-fallback, model-driven defects, Phase 4/5/5.5/6/7); không có detailed plan riêng
cho mọi phase cuối, nên không bịa contract implementation cho Phase 8–12.
Rà namespace/order/count, mask/null/PIT, fallback support vs research và V1/V2 ownership.

Không còn proposal V1 trỏ tới unimplemented feature; điều chưa xác nhận là empirical
coverage, model performance, fallback support và Phase-4 review/freeze của contract proposals.
Không có claim frozen/model-ready/production-supported. Đây là handoff để Phase 4 review,
không phải bằng chứng đủ dữ liệu/train xong hay đảm bảo profitability.

## 8. Revision decisions — r1 → r2

- Re-review draft as hypotheses, retain implemented/PIT/strict-label compatibility; do not
  inherit universal 21/84 input selection or numerical limits as verified optimal policy.
- Replace primary-plus-health fallback with independent ROBUST8 projection/lifecycle;
  CORE14/CORE21 remain primary starting choices. All cells use new P36r2 IDs.
- U03/U05: fallback is required for full V1, though primary development can proceed first.
- U07: Phase 5.5 replay covers both roles and transitions, not primary-only final evidence.
- U08: PRIMARY_ONLY_VALIDATED stays a partial result; full V1 acceptance requires the pair.
- U11: shared routing contract, roadmap and Phase 7 distinguish diagnostic admission from
  complete V1 capability; no forced predictions/trades without essential usable inputs.
- Existing 38 catalog features suffice for these proposals on the pinned branch. No new
  Historian implementation requirement for ROBUST8; additions belong to V2 packets.
