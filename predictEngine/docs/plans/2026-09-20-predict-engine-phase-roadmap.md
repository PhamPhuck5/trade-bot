# Kế hoạch triển khai predictEngine theo phase

> **Dành cho agent triển khai:** Đây là roadmap cấp phase, chưa phải implementation plan
> theo task. Trước khi bắt đầu từng phase, phải viết một implementation plan riêng và dùng
> `superpowers:subagent-driven-development` hoặc `superpowers:executing-plans` để thực hiện.

**Mục tiêu:** Xây `predictEngine` có thể tiến tới live trading sau khi vượt qua đầy đủ các
gate về dữ liệu, backtest, shadow và paper trading; đồng thời tạo một sản phẩm kỹ thuật có
thể trình bày trung thực trong CV/portfolio.

**Kiến trúc:** `predictEngine` là một subsystem input-driven. Model/bundle công bố input contract;
orchestrator materialize dataset hoặc feature/data batch phù hợp rồi gọi engine. Engine không chủ
động gọi Historian, Risk, OMS hay broker. Mỗi `task × horizon` có model riêng; mỗi model/version
có input contract cấu hình được và cùng `PredictionEnvelope`. Primary/fallback là hai
processing/model pipelines riêng với projection, preprocessing, train population, model,
calibration và uncertainty riêng; dùng chung canonical inputs/PIT khi phù hợp.

**Tech stack dự kiến:** Python 3.13, PyArrow/Parquet, Pydantic, scikit-learn, LightGBM,
XGBoost, MLflow local, pytest. CPU là đường production mặc định; NVIDIA RTX 4050 Laptop
6 GB là accelerator tùy chọn cho benchmark/HPO hoặc nghiên cứu DL nhỏ.

**Nguồn thiết kế:** `design.md`, `prediction_system_design_vi.md`,
`algorithmic_trading_prediction_master_merged.md`, `historian/Taget.md`,
`historian/DATA_STRATEGY.md` và trạng thái code hiện tại của Historian.

## Các ràng buộc toàn cục

- Đích cuối là live trading, nhưng không được bỏ qua backtest, replay, shadow và paper.
- `prediction != signal != position != order`; engine không giữ broker credential và không
  gửi order.
- Horizon là danh sách cấu hình, không hard-code một mốc. Bộ khởi đầu để benchmark là
  `5m`, `15m`, `60m`, nhưng có thể thêm/bớt mà không đổi kiến trúc.
- Engine không polling hoặc chủ động gọi subsystem khác. Orchestrator bên ngoài cung cấp dataset,
  feature/data batch hoặc trigger inference theo interface do bundle công bố; orchestrator không
  chọn feature schema hoặc model role.
- Data gap không mặc định dẫn tới bỏ prediction. Model phải được train và đánh giá với
  missingness, coverage, age và quality flags tương ứng.
- Chỉ trả `UNAVAILABLE` khi không còn observation neo giá/thời gian hợp lệ hoặc input không
  đủ để tạo bất kỳ feature vector có nghĩa nào. Các trường hợp còn lại trả prediction kèm
  trạng thái `DEGRADED` và uncertainty/quality metadata.
- Wording trên mô tả feature availability, không hứa prediction cho mọi gap: model/router
  còn yêu cầu contract pass và validated condition. Unsupported degradation trả NO_PREDICTION;
  full V1 phải có cả hai validated pipelines cho operating envelope đã khai báo trước.
- Historian hiện không sở hữu model cadence, label hoặc strategy. Bất kỳ thay đổi nào để
  lưu prediction trong Historian phải là phase riêng và không được đưa model logic vào
  Historian.
- Cost model, feature set, label definition, dataset snapshot, model artifact và output
  contract đều phải có version.
- Mọi kết quả dùng trong CV phải truy vết được tới code revision, dataset checksum,
  validation folds và báo cáo OOS; không dùng kết quả in-sample làm thành tích.

## Phase 0 — Khóa boundary và contract nền

**Mục tiêu:** Biến các quyết định hiện tại thành contract ổn định trước khi viết model.

**Phạm vi:**

- Định nghĩa `DatasetManifest`, `FeatureBatch`, `PredictionRequest`, `PredictionEnvelope`.
- Định nghĩa stable envelope cho model-owned, versioned `ModelInputContract`; nội dung feature và
  requirement được mở rộng theo model/version thay vì một global fixed allowlist.
- Định nghĩa horizon/cadence là config; request mang `as_of`, instrument và danh sách horizon.
- Định nghĩa quality states `FULL`, `DEGRADED`, `MINIMAL`, `UNAVAILABLE`.
- Định nghĩa lineage fields: source snapshot, feature/label/cost/model version và trace ID.
- Giữ input port độc lập transport để sau này dùng in-process, REST hoặc event bus mà không
  sửa domain model.

**Exit gate:** Contract schema được test round-trip, không chứa order/position fields và
không tạo dependency chủ động từ predictEngine sang Historian.

## Phase 1 — Hai nguồn dữ liệu đầu vào

**Mục tiêu:** Chuẩn hóa dữ liệu từ đúng hai nguồn đầu vào: archive file và Historian service.

**Phạm vi:**

- `ArchiveFileSource` đọc archive file được truyền vào engine.
- `HistorianServiceSource` nhận payload đã được materialize theo interface predictEngine công bố.
- Cả hai adapter chuẩn hóa về cùng internal data contract trước khi vào feature pipeline.
- Giữ timestamp, instrument metadata, gaps, coverage và source semantics của từng nguồn.
- Không đọc thẳng PostgreSQL của Historian. predictEngine không tự polling; external orchestrator
  chịu trách nhiệm transport/scheduling và truyền file, payload hoặc trigger tương ứng.

**Exit gate:** Cùng một feature pipeline xử lý được cả archive file và dữ liệu từ Historian
service; source, gap và coverage metadata được bảo toàn đến layer feature.

## Phase 2 — Point-in-time feature pipeline chịu được data gap

**Mục tiêu:** Tạo feature nhất quán giữa training và live, đồng thời không giả định dữ liệu
luôn đầy đủ.

**Phạm vi:**

- Feature set `market_v1`: return, volatility, candle range, volume/VWAP, taker imbalance,
  Historian trade-activity statistics, funding, open interest, market context và calendar.
- Feature engineering giàu hơn và instrument metadata point-in-time thuộc `market_v2`
  (`BL-009`), không làm đổi schema `market_v1`.
- Mọi nhóm feature có value, missing mask, age, coverage ratio và source quality khi phù hợp.
- LightGBM/XGBoost được phép nhận `NaN`; zero-fill chỉ dùng khi zero có ý nghĩa domain rõ.
- Tạo các missingness scenarios từ gap thật và gap mô phỏng có kiểm soát.
- Gắn `gap_profile` deterministic (`none`, từng family gap, `partial_core_window`,
  `multi_family_gap`) bên cạnh quality tier; cùng input phải luôn ra cùng profile.
- Tier/profile này mô tả feature-set version để diagnostics. Model eligibility và routing về sau
  phải đánh giá theo contract của model; missing feature không được model dùng không tự hạ role.
- Chuẩn bị ba feature tier `FULL`, `DEGRADED` và `MINIMAL`; bất kỳ model-feature gap nào cũng
  làm row thấp nhất thành `DEGRADED`, còn `UNAVAILABLE` chỉ dành cho core anchor không an toàn.

**Exit gate:** Train/serve parity pass; không có feature dùng dữ liệu sau `as_of`; test chứng
minh engine vẫn tạo feature row có quality tier và deterministic gap profile khi mất từng nhóm
dữ liệu phụ; `FULL` không bao giờ đi cùng profile khác `none`.

## Phase 3 — Label, cost model và dataset multi-horizon

**Mục tiêu:** Sinh target đúng cho nhiều horizon mà không trộn future information.

**Phạm vi:**

- Sinh riêng direction, forward return và realized-risk target cho mỗi horizon cấu hình.
- Decision time và execution proxy phải được version hóa; không dùng giá chưa thể giao dịch
  tại thời điểm dự đoán.
- Direction giữ ba class `UP/FLAT/DOWN`; threshold lấy từ cost model + safety margin.
- Với mỗi base example, tạo original/natural-gap/simulated-gap feature variants chỉ từ dữ liệu
  tại hoặc trước decision time; mọi variant dùng lại đúng một strict label sạch.
- Persist đủ per-feature health để Phase 4–5 materialize population theo model contract; Phase 3
  không khóa universal primary/fallback view.
- Outcome window horizon `h` phải có đủ `h+1` closed minute bars liên tục và execution price;
  thiếu ground truth thì omit toàn bộ variants kèm reason, tuyệt đối không fill/tạo label giả.
- Base example ID và variant/scenario lineage phải ổn định; mọi variants của cùng base example
  luôn ở cùng temporal fold để tránh leakage.
- Purge/gap/embargo được tính từ horizon lớn nhất trong fold.
- Cost mặc định chỉ là giả định nghiên cứu; quyết định cost production nằm trong backlog.

**Exit gate:** Label leakage tests pass cho mọi horizon; feature gap không đổi strict label;
outcome gap loại mọi variants; variants cùng base không vượt fold; thay đổi horizon/cost/scenario
set tạo version và artifact mới thay vì ghi đè kết quả cũ.

## Phase 3.5 — Historian export dataset materialization

**Mục tiêu:** Nối completed Historian `training_full_v1` export với Phase-3 dataset artifact thật mà
không đưa transport, scheduling hoặc model-role selection vào predictEngine.

**Phạm vi:**

- Fail-closed verify manifest v2, artifact path/symlink, byte size, SHA-256 và exact Arrow schema.
- Stream candle60, PT1M statistics, funding và OI Parquet thành canonical `MarketDataBatch`.
- Materialize monthly decision shards với 60 phút feature overlap và 61 phút outcome overlap.
- Sinh observed/natural/simulated variants và strict targets 5/15/60 từ input 1 phút.
- Publish manifest v4, Parquet, omissions, bounded coverage evidence và copied source manifest bằng
  atomic rename; hard cap toàn directory là 25 GiB và disk shortfall phải báo exact bytes.
- Giữ target/context/source artifact lineage đủ để Historian source có thể explicit cleanup sau khi
  receipt đã verify.
- Không chọn primary/fallback, không freeze `ModelInputContract`, không tạo temporal folds/locked OOS.

**Trạng thái implementation:** Tasks 1–8 đã có code/unit/integration evidence trên nhánh
`feature/predict-engine-phase-3-5-dataset-materialization`. Task 9 real-data acceptance đã PASS
với dataset `0aa3e6db161885506c93509b`, 1,065,336 rows, 151,396,242 bytes.
[Acceptance record](../acceptance/2026-09-29-phase-03-5-real-data.md) giữ exact lineage/checksums,
verification và coverage limitations. Gate materialization không chứng minh model/fold readiness.

**Exit gate:** Cùng logical export/config tạo cùng dataset ID dù đổi physical batch size; artifact có
đủ 5 files, source lineage, coverage/omission evidence, không vượt 25 GiB và không chứa model routing.
Real-data acceptance là gate cuối trước Phase 4.

Snapshot limitations: source span 246.69 days, missing funding/OI features and
global-cutoff-delayed core returns remain explicit; materialization PASS does not
certify model/fold readiness.

## Phase 3.6 — Manual ModelInputContract research/design

**Mục tiêu:** Nghiên cứu semantics/model compatibility và đề xuất concrete candidate inputs
trước experiment, có thể giao thêm nhiệm vụ cho data/feature/downstream phases.

**Phạm vi:** [Research dossier](../research/phase-03-6-model-input-contracts/README.md)
và [spec](../specs/2026-09-29-phase-03-6-model-input-contract-research-design.md).
Design tương đối độc lập với 3.5: dùng implemented catalog để đề xuất V1 ngay; không
train/code/đọc targets hoặc locked OOS. Feature/source mới vào backlog V2 đúng owner,
ghi độ khó/vấn đề, không trở thành prerequisite V1.

Revision p36-r2 thiết kế primary CORE14/CORE21 và fallback ROBUST8 riêng từ catalog hiện
có, không chỉ đổi model. Starting profiles không là fixed allowlist. Pipeline execution
thuộc Phase 4/5/7; primary-only là partial/restricted progress, không hoàn thiện V1 hai nhánh.

**Exit gate:** DESIGN_REVIEW_READY: source register, đủ family assessment và candidate
dispositions/ordered inputs/health rules, V1 path và V2 backlogs. Thiếu coverage không
chặn semantic research; DATA_CONFIRMED_FOR_FREEZE là gate riêng của Phase 4 sau export thật.
RESEARCH_ACCEPTANCE_PASS cần review/audit receipt của revision hiện tại; r1 receipt không
tự chứng nhận r2. Xem [current receipt](../acceptance/2026-10-04-phase-03-6-dual-pipeline-design.md).

## Phase 4 — Baseline và experiment lineage

2026-10-06: implementation tasks và real snapshot run/replay đã có evidence;
[receipt](../acceptance/2026-10-06-phase-04-baseline-experiment.md) /
[Phase-5 handoff](../reports/phase-04-report.md). Fresh review + one TDD fix pass complete;
303 tests PASS; fixed real run 62cc731ed40ac53f86d513ea + independent replay PASS, OOS sealed.
Code đã được tích hợp vào main ngày 2026-10-10.
Protocol 2026 đã duyệt dùng 90/14/14 ngày + last-30-day sealed OOS; minimum 8 folds không giảm.

**Mục tiêu:** Có mốc so sánh đơn giản, tái tạo được trước khi tối ưu model phức tạp.

**Phạm vi:**

- Review Phase-3.6 proposals cùng actual Phase-3.5 dataset/development-only evidence trước
  freeze; có quyền sửa/bác và persist decision. Không auto-promote dossier thành contract.
- Naive/no-change baseline, Logistic Regression và Ridge/Elastic Net cho primary/fallback
  populations được derive từ contract đã freeze của từng candidate.
- Walk-forward harness dùng cùng dataset, folds và cost assumptions cho mọi candidate.
- MLflow local lưu code revision, config, checksum, metrics, artifacts và environment.
- Báo cáo theo task, horizon, model role, model-relative condition, global diagnostic quality
  tier/gap profile và market regime quan sát được.

**Exit gate:** Một command có thể tái tạo baseline run từ manifest; báo cáo phân biệt rõ
train, validation và locked OOS.

## Phase 5 — Core GBDT, calibration và signal fusion

**Mục tiêu:** Xây một primary/fallback model bundle cho từng `task × horizon`.

**Phạm vi:**

- LightGBM là candidate đầu tiên; XGBoost là challenger trên cùng điều kiện.
- Primary train trên observed rows pass primary `ModelInputContract`; một dedicated fallback model
  train trên natural/simulated rows fail primary do contracted degradation nhưng pass fallback
  contract, không tạo một model cho từng condition.
- CatBoost chỉ được thêm khi categorical/context features tạo lý do rõ ràng.
- Calibrate primary và fallback riêng bằng out-of-time predictions; bundle manifest khóa model,
  feature-set, scenario-set, calibration và supported condition versions.
- Bundle đóng gói primary/fallback `ModelInputContract` và xuất interface document để orchestrator
  biết cần cung cấp input gì mà không biết model internals.
- Fusion ban đầu dùng công thức tuyến tính/versioned; risk forecast điều chỉnh strength,
  role-specific uncertainty metadata được giữ riêng, anomaly/data-invalid là gate riêng. Global
  quality tier/profile không trực tiếp đổi score hoặc chọn role.
- Không dùng stacking/DL trước khi baseline này ổn định.

**Exit gate:** Candidate beat baseline theo predictive metric và không suy giảm nghiêm trọng
ở các missingness scenarios; probability calibration được kiểm tra ngoài mẫu.
Full V1 development candidate cần paired processing/model artifacts và support/evidence cho
predeclared mandatory operating classes; thiếu fallback thì report partial/pending.

## Phase 5.5 — Research strategy simulation

**Mục tiêu:** Khóa một strategy simulation research protocol để Phase 6 đánh giá cost-aware
trên locked OOS; không biến engine thành Risk/OMS hoặc executor.

**Phạm vi/exit gate:** Theo [Phase-5.5 spec](../specs/2026-09-25-phase-05-5-research-strategy-simulation-design.md).
Chỉ dùng development evidence và candidate artifacts đã version; policy/cost/funding
accounting phải được khai báo trước locked-OOS evaluation. Funding predictor không được
chọn trong V1 không có nghĩa funding payment cost được bỏ qua hoặc mặc định bằng zero.

## Phase 6 — Validation, backtest và báo cáo CV/portfolio

**Mục tiêu:** Chứng minh kết quả ngoài mẫu và tạo evidence có thể trình bày trung thực.

**Phạm vi:**

- Walk-forward + purge/embargo + locked test.
- Cost-aware simulation, turnover, drawdown, stability qua folds/horizons/quality tiers.
- So sánh `primary-under-contracted-degradation`, dedicated fallback, naive baseline và
  `NO_PREDICTION` để định lượng giá trị thực của fallback thay vì chỉ so full-data với
  degraded-data.
- Recompute model-relative eligibility từ frozen bundle contract; không lấy global Phase 2
  tier/profile làm universal routing truth.
- Stress test unseen/burst gaps, stale features, model lỗi và regime shifts; model lỗi/artifact lỗi
  phải fail closed chứ không được chuyển sang fallback.
- Sinh model card, data card, benchmark table và kiến trúc/reproducibility note cho CV.

**Exit gate:** Không promote nếu chỉ tốt hơn in-sample; phải có OOS lift, kết quả sau cost,
missing-data report và artifact tái tạo được.
Full V1 requires validated primary/fallback pipelines and mandatory degradation scope.
PRIMARY_ONLY_VALIDATED is a partial result, not completion of gap-resilient V1.

## Phase 7 — Passive inference runtime và prediction audit log

2026-10-10: implementation Tasks 1–7 completed on
`feature/predict-engine-phase-07-runtime`, based on Phase-6 HEAD `11e0e85`.
[Acceptance](../acceptance/2026-10-10-phase-07-passive-inference-runtime.md) and
[operator report](../reports/phase-07-report.md) distinguish software fixture verification
from the still-BLOCKED real admission. The single fresh review found I1 (lazy native identity
drift); the one fix pass at `cb184e3` has eight RED→GREEN regressions. Final whole-suite:
814 PASS, no skips, 2280.69s; Ruff, strict mypy 116, offline build and CLI/wheel smoke PASS.
No real OOS unlock, training/publication repair or promotion occurred.

**Mục tiêu:** Chạy inference theo trigger từ bên ngoài mà không biến engine thành data
orchestrator.

**Phạm vi:**

- In-process API/CLI trước; transport adapter có thể bổ sung sau.
- External caller gửi feature/data batch hoặc dataset reference theo interface bundle công bố,
  cùng `as_of` và horizons.
- Chạy data-health/anomaly gate độc lập trước model router. Router deterministic theo
  model-relative assessment: primary contract pass -> primary; primary fail nhưng fallback
  contract support -> fallback; còn lại `NO_PREDICTION`.
- Execute selected role's processing/model/calibration artifacts, không dùng primary fitted
  state cho fallback. Primary-only admission chỉ restricted diagnostics, không full V1 readiness.
- Fallback chỉ xử lý feature gaps; primary inference error, missing/corrupt artifact và schema
  mismatch phải trả lỗi/fail closed, không âm thầm route sang fallback.
- Idempotency theo instrument, `as_of`, horizon, feature-set version và model-bundle version.
- Prediction log append-only thuộc predictEngine ở giai đoạn đầu.
- Audit log ghi selected model role/version, bundle version, feature-set version, `as_of`, quality
  tier, gap profile, fallback reason, data-health/routing decision, latency và inference error.

**Exit gate:** Replay cùng request + artifacts cho cùng output; runtime không có network path
tới broker và không cần chủ động gọi Historian.

## Phase 8 — Quyết định lưu prediction trong Historian

**Mục tiêu:** Đánh giá có nên mở rộng Historian thành nơi lưu generic prediction events hay
tiếp tục dùng prediction store riêng.

**Phạm vi:**

- So sánh hai phương án: predictEngine-owned store và Historian opaque prediction storage.
- Nếu chọn Historian, chỉ thêm persistence/query contract cho event đã version hóa; Historian
  không hiểu label, fusion, model cadence hay trading strategy.
- Thiết kế retention, idempotency, lineage, schema migration, REST/MCP exposure và failure
  isolation.
- Sửa `historian/Taget.md` và tạo implementation packet riêng trước khi sửa code Historian.

**Exit gate:** Có quyết định kiến trúc được duyệt và test boundary rõ. Nếu không chứng minh
được lợi ích vượt coupling/operational risk, giữ prediction store riêng.

## Phase 9 — Live shadow và missing-data calibration

**Mục tiêu:** Chạy cùng market feed thật nhưng chưa tác động vốn.

**Phạm vi:**

- Orchestrator bên ngoài chuyển live snapshot/features vào predictEngine.
- Log prediction, latency, quality tier và eventual outcome.
- So sánh offline assumptions với live missingness, lag, calibration và decay; đo riêng phân phối
  gap thật, độ dài burst và độ lệch so với simulated scenarios.
- Điều chỉnh fallback weights/threshold bằng dữ liệu shadow, không auto-promote.

**Exit gate:** Shadow chạy ổn định qua nhiều điều kiện thị trường; biết định lượng model mất
bao nhiêu độ chính xác ở từng loại gap và có rollback model bundle.

## Phase 10 — Paper trading và integration với Risk/OMS

**Mục tiêu:** Kiểm tra toàn flow quyết định và execution giả lập mà vẫn giữ boundary.

**Phạm vi:**

- Portfolio/Risk/OMS là consumer bên ngoài của `PredictionEnvelope`.
- Risk/OMS quyết định prediction tier/profile nào được mở lệnh, giảm size hoặc chỉ quan sát;
  `MINIMAL` có thể có prediction khi health pass nhưng không mặc nhiên được phép trade.
- Đo slippage, fill assumptions và cost thực để thay cost proxy nghiên cứu.
- Drill stale prediction, duplicate request, delayed event, degraded prediction và kill switch.
- Define explicit consumer policy for validated fallback prediction vs NO_PREDICTION,
  including existing positions and new entries; neither valid prediction nor fallback role
  automatically permits trading. No production OMS implementation is moved into Phase 3.6.
- Không cho predictEngine giữ quantity/leverage/order instruction.

**Exit gate:** Paper PnL/risk/latency pass tiêu chí được định nghĩa từ OOS baseline; cost
model được cập nhật bằng execution evidence.

## Phase 11 — Limited live trading và production hardening

**Mục tiêu:** Cho phép exposure thật có giới hạn sau khi mọi gate trước đã pass.

**Phạm vi:**

- Canary theo instrument/capital/exposure do Risk layer kiểm soát.
- Manual promotion, fast rollback, independent kill switch và immutable audit trail.
- Monitor data quality, prediction drift, calibration, net performance và risk violations.
- Mở rộng exposure theo evidence, không theo lịch cố định.

**Exit gate:** Không có hard-risk violation; rollback drill pass; live behavior nằm trong
envelope đã quan sát ở shadow/paper.

## Phase 12 — GPU/DL và các mở rộng có điều kiện

**Mục tiêu:** Tận dụng RTX 4050 Laptop 6 GB khi có benchmark cho thấy lợi ích.

**Phạm vi:**

- Trước hết benchmark XGBoost GPU/HPO nếu setup ổn định; production vẫn phải có CPU path.
- Chỉ thử TCN/1D-CNN hoặc sequence model nhỏ sau khi GBDT plateau.
- 6 GB VRAM không được dùng làm lý do chọn Transformer lớn hoặc tạo dependency CUDA bắt
  buộc.
- Ranking, learned regime, news/NLP, L2/DeepLOB và cross-asset graph là các extension độc
  lập sau khi có dữ liệu/use case.

**Exit gate:** Chỉ promote accelerator/DL candidate nếu lift OOS sau cost đủ bù complexity,
latency, reproducibility và operational risk.

## Thứ tự dependency rút gọn

```text
0 Contract
  -> 1 Dataset adapter
  -> 2 PIT features + missingness
  -> 3 Multi-horizon labels
       ├─> 3.5 Real-data materialization ─┐
       └─> 3.6 Input design research ───┴─> 4 Review + data confirmation + freeze + baselines
  -> 5 GBDT/calibration/fusion
  -> 5.5 Research strategy simulation (theo spec riêng)
  -> 6 Locked-OOS backtest/report
  -> 7 Passive runtime
  -> 9 Shadow
  -> 10 Paper + Risk/OMS integration
  -> 11 Limited live

8 Historian prediction persistence: bắt đầu sau Phase 7, có thể chạy song song Phase 9
12 GPU/DL/extensions: chỉ bắt đầu sau Phase 6 cho baseline tương ứng
```

Phase 3.6 có thể khởi đầu semantics từ Phase-2/3 contracts mà không chờ Phase 3.5
real-data acceptance. Hai nhánh chỉ hội tụ trước Phase-4 freeze/train; không biến
coverage pending thành lý do chặn nghiên cứu hoặc V2 thành dependency của V1.

## Review focus khi viết implementation plan chi tiết

1. Gap kéo dài hoặc nhiều feature family mất đồng thời nhưng vẫn còn price anchor hợp lệ.
2. Multi-horizon labels overlap và leakage ở split boundaries.
3. Live input đến muộn/out-of-order khác distribution của training export.
4. Artifact/version mismatch giữa feature, cost, calibration và model bundle.
5. Prediction persistence failure không được làm hỏng Historian ingestion hoặc Risk/OMS.
