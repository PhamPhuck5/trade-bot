# Báo cáo Phase 5 — GBDT, calibration và fusion

Cập nhật: 2026-10-07 (Asia/Saigon).

## Kết luận và ưu tiên hiện tại

Phase 5 đã hoàn tất implementation và nghiên cứu trên snapshot từ đầu 2026:
18/18 đơn vị được đánh giá, 13 PASS, 5 bị loại theo gate; chưa có production candidate đủ điều kiện.
Ưu tiên của user trong lần cập nhật này là **chất lượng dự đoán**.
Trước mắt giữ h5 làm kết quả tham chiếu; không lấy tối ưu latency/RAM của h5 làm mục tiêu chính.
Các vấn đề cần nghiên cứu tiếp là khả năng phân biệt DOWN/FLAT/UP và chất lượng Return,
đặc biệt các task chưa đạt ở h15/h60.

Kết quả machine-readable của run đã freeze vẫn là
`RESEARCH_COMPLETE_NO_ELIGIBLE_BUNDLES`.
Ưu tiên mới là định hướng công việc sau run, không sửa ngược receipt, config hay gate của run cũ.
Không có model mới được train trong lần cập nhật tài liệu này.

## Phạm vi dữ liệu và thực hiện

- Dataset: `0aa3e6db161885506c93509b`, 1.065.336 rows.
- Decision time: 2026-01-01 01:00 UTC đến 2026-09-04 15:31 UTC.
  Phase 3.5 chỉ export từ đầu 2026; đây không phải full history.
- BTCUSDT là target; ETHUSDT/SOLUSDT là context; horizons 5/15/60 phút.
  Funding/OI vẫn missing theo source semantics đã chấp nhận.
- Giữ nguyên Phase 4 experiment `62cc731ed40ac53f86d513ea`, input contracts và 9 development folds:
  train ban đầu 90 ngày, validation/step 14 ngày, purge/gap/embargo 61 phút, minimum 8 folds.
- 36 studies hoàn tất **540 trials**: 20 LightGBM + 10 XGBoost cho mỗi task/horizon/role.
  Max 300 rounds; early stopping chỉ dùng inner train tail có purge.
- Top candidate của cả hai family chạy đủ 9 folds. Model được chọn chạy seeds 42/43/44:
  54 seed evaluations, 486 seed-fold evaluations.
- Primary/Fallback có model, processing contract, calibration và condition evidence riêng.
  Fallback freeze supported set rồi retrain một lần.

## Kết quả dự đoán theo task/horizon/role

Direction dùng log loss; Return/Risk dùng MAE trong đơn vị target gốc.
Gate paired yêu cầu median loss tốt hơn Phase 4 reference, thắng ít nhất 60% fold
(tối thiểu 6/9 trong run này), không vượt mức suy giảm worst fold và qua condition/seed gates.

**Win rate là tỷ lệ fold thắng baseline, không phải tỷ lệ dự đoán đúng.**
Cột giảm loss được tính `100 × (baseline median − candidate median) / baseline median`.
Giá trị dương là loss thấp hơn; không diễn giải nó thành mức tăng classification accuracy.

| Task | Horizon | Role | Family | Thắng fold | Giảm median loss (%) | Result |
|---|---:|---|---|---:|---:|---|
| direction | 5 | PRIMARY | lightgbm | 9/9 | +1.391 | PASS |
| direction | 5 | FALLBACK | xgboost | 9/9 | +1.164 | PASS |
| direction | 15 | PRIMARY | lightgbm | 8/9 | +0.548 | PASS |
| direction | 15 | FALLBACK | lightgbm | 8/9 | +0.601 | PASS |
| direction | 60 | PRIMARY | lightgbm | 5/9 | -0.357 | CANDIDATE_GATE_FAILED |
| direction | 60 | FALLBACK | lightgbm | 6/9 | -0.276 | INSUFFICIENT_CONDITION_SUPPORT |
| forward_return | 5 | PRIMARY | xgboost | 7/9 | +0.265 | PASS |
| forward_return | 5 | FALLBACK | lightgbm | 8/9 | +0.015 | PASS |
| forward_return | 15 | PRIMARY | lightgbm | 5/9 | +0.191 | CANDIDATE_GATE_FAILED |
| forward_return | 15 | FALLBACK | xgboost | 7/9 | +0.043 | PASS |
| forward_return | 60 | PRIMARY | xgboost | 4/9 | -0.062 | CANDIDATE_GATE_FAILED |
| forward_return | 60 | FALLBACK | lightgbm | 4/9 | +0.014 | INSUFFICIENT_CONDITION_SUPPORT |
| realized_risk | 5 | PRIMARY | lightgbm | 9/9 | +5.951 | PASS |
| realized_risk | 5 | FALLBACK | lightgbm | 9/9 | +6.914 | PASS |
| realized_risk | 15 | PRIMARY | lightgbm | 9/9 | +6.276 | PASS |
| realized_risk | 15 | FALLBACK | lightgbm | 9/9 | +6.602 | PASS |
| realized_risk | 60 | PRIMARY | lightgbm | 9/9 | +6.791 | PASS |
| realized_risk | 60 | FALLBACK | lightgbm | 9/9 | +7.127 | PASS |

Return h5 Fallback chỉ giảm median MAE khoảng 0,015%; Return h15 Primary giảm khoảng 0,191%
nhưng chỉ thắng 5/9 fold nên vẫn bị loại.
Cả sáu Risk units PASS, giảm median MAE khoảng 5,95–7,13% và thắng 9/9 fold.
Lift relative trên development chưa chứng minh chất lượng tuyệt đối hoặc hiệu quả trên OOS.

## Chất lượng Direction khi ưu tiên độ chính xác

Bảng dưới lấy từ `analysis/direction-h*/metrics.json`, slice `combined`:
raw OOF của model được chọn, gộp cả 9 development folds.
Đây là diagnostics toàn population, khác với median loss theo fold và calibrated aggregate
chỉ dùng các fold đã qua warmup.

Balanced accuracy là trung bình recall của ba lớp; macro-F1 cho mỗi lớp trọng số ngang nhau.
Recall DOWN/UP đo tỷ lệ các trường hợp thực sự DOWN/UP được nhận diện đúng.

| Horizon | Role | Macro-F1 | Balanced accuracy | Recall DOWN | Recall UP |
|---|---|---:|---:|---:|---:|
| 5 | PRIMARY | 0.3213 | 33.91% | 1.16% | 0.77% |
| 5 | FALLBACK | 0.3135 | 33.53% | 0.48% | 0.17% |
| 15 | PRIMARY | 0.3121 | 35.06% | 2.57% | 3.79% |
| 15 | FALLBACK | 0.3006 | 34.52% | 1.87% | 2.50% |
| 60 | PRIMARY | 0.3748 | 39.79% | 19.95% | 20.14% |
| 60 | FALLBACK | 0.3695 | 39.25% | 18.55% | 20.76% |

H5 Primary có khoảng **86,28% nhãn FLAT**. Tính từ confusion matrix, argmax accuracy của model
khoảng **86,25%**; quy tắc luôn đoán FLAT cũng đạt khoảng **86,28%** trên cùng population.
Balanced accuracy của model chỉ khoảng **33,91%**; recall DOWN khoảng **1,16%**,
UP khoảng **0,77%**. Vì vậy PASS log-loss gate chưa đủ để gọi model này là dự đoán hướng tốt.
Quy tắc luôn FLAT ở đây chỉ là phép đối chiếu diagnostic, không thay thế Phase 4 reference
đã freeze và không đổi kết quả gate.

H15 cũng chủ yếu dự đoán FLAT; h60 nhận diện DOWN/UP nhiều hơn nhưng không vượt reference
theo predictive gates. Không xếp h60 “tốt hơn” chỉ vì balanced accuracy cao hơn h5/h15:
các horizon có target/class distribution khác nhau.

## Calibration và fallback conditions

- Direction h5 Primary: `UNCALIBRATED`, identity temperature 1.0.
  Cross-calibration giảm ECE nhưng làm log loss/Brier xấu hơn nên không được nhận.
  Không đủ điều kiện dùng probability làm sizing confidence.
- Direction h5 Fallback và cả hai role h15: `CALIBRATED`.
  Calibrator chỉ thấy OOF của các fold trước; không dùng tương lai.
- Direction h60: `UNCALIBRATED`.
- Các Fallback PASS giữ cả `bounded_delay` và `partial_core_window`.
  Direction/Return h60 không giữ được supported set qua gate.
  Nhãn `INSUFFICIENT_CONDITION_SUPPORT` ở đây không có nghĩa dataset không có các condition:
  chúng có dữ liệu trên 9 folds nhưng không đủ điều kiện được công bố là supported.
- Residual summaries của Return/Risk là diagnostics, không phải formal regression calibration.

## Bundle và số đo tài nguyên

Một horizon bundle cần đủ Direction/Return/Risk cho cả Primary và Fallback, cùng anomaly gates,
calibration/fusion metadata, input interfaces và supported-condition intersection.

| Horizon | Predictive evidence | Trạng thái run đã freeze |
|---|---|---|
| h5 | Cả 6 units PASS | Đã tạo artifact nghiên cứu nhưng resource gate từ chối |
| h15 | Return Primary bị loại | FUSION_UNAVAILABLE / TASK_PAIR_GATE_NOT_PASSED |
| h60 | Direction/Return pairs chưa đạt | FUSION_UNAVAILABLE / TASK_PAIR_GATE_NOT_PASSED |

H5 đo toàn đường inference sau 20 warmups, 100 lần đo cho mỗi role/batch:

| Số đo p95 | Primary | Fallback | Giới hạn config của run |
|---|---:|---:|---:|
| Một mẫu | 73,511 ms | 86,748 ms | 50 ms |
| Batch 256 | 98,189 ms | 111,470 ms | 250 ms |

Peak RSS 3.339.456.512 bytes (~3,11 GiB), vượt 3 GiB; bundle khoảng 8,9 MB, dưới 256 MiB.
RSS này đo trong research coordinator, gồm cả trạng thái còn giữ từ nghiên cứu,
không chứng minh riêng bundle inference cần 3,11 GiB.
Latency gồm assessment, ba supervised models, anomaly gate và fusion, không chỉ tree prediction.

Theo ưu tiên mới, đây là bằng chứng hiệu năng để xử lý sau, không phải lý do tập trung mọi
công việc tiếp theo vào tối ưu h5. Artifact cũ vẫn mang `RESOURCE_BUDGET_EXCEEDED`;
production loader từ chối với `FUSION_UNAVAILABLE`.
### Benchmark h5 trong process sạch — 2026-10-07

Đã chạy lại benchmark, **không train/HPO lại** và không đổi model, calibration, config hay gates.
Process chuẩn bị mẫu kết thúc trước khi process inference bắt đầu; dùng đúng 256 mẫu đầu tiên
của common development population theo cách benchmark gốc. Mẫu nằm trong ngày 01-01-2026,
trước sealed OOS. CPU một thread, 20 warmups và 100 lần đo cho mỗi role/batch.

| Số đo p95 mới | Primary | Fallback | Giới hạn giữ nguyên |
|---|---:|---:|---:|
| Một mẫu | 72,499 ms — FAIL | 86,127 ms — FAIL | 50 ms |
| Batch 256 | 92,396 ms — PASS | 110,481 ms — PASS | 250 ms |

- Peak RSS riêng process inference: **366.317.568 bytes (~349,35 MiB)**.
  Worker cùng các descendant: **378.302.464 bytes (~360,78 MiB)**; cả hai dưới 3 GiB.
  Worker bị giới hạn bởi Windows Job Object và sampled aggregate RSS, timeout 600 giây.
- Process chuẩn bị development samples đo riêng: 2.420.408.320 bytes (~2,25 GiB).
  Số này không cộng vào peak inference.
- Sáu model native khớp pipeline trên 256 rows/role: maximum prediction error **0**.
  Anomaly export khớp detector Phase 4 và fusion khớp công thức độc lập;
  maximum error tổng **1,1102230246251565e-16**, trong tolerance đã freeze.
- Profile riêng một mẫu, 20 lần đo sau benchmark: anomaly gate p50 **49,070 / 61,764 ms**
  (Primary/Fallback); mỗi supervised model khoảng **4,8–5,6 ms**.
  Đây là bằng chứng anomaly gate chiếm phần lớn latency trên mẫu đo này;
  các p95 component đo riêng không cộng thành p95 toàn pipeline.

Kết luận: lần đo sạch **đạt RAM**, nhưng vẫn **trượt single-sample latency** theo config gốc.
Benchmark này không đánh giá accuracy mới và không thay các kết quả OOF đã báo cáo.
Không cần train lại h5 sau cập nhật ưu tiên độ chính xác; nếu tiếp tục tối ưu latency,
bước phù hợp là tối ưu inference/anomaly export với parity giữ nguyên, dùng lineage mới.

Đây là phép đo chẩn đoán trên các native artifact đã kiểm tra checksum/contract.
Manifest lịch sử vẫn `RESOURCE_BUDGET_EXCEEDED`, production loader vẫn trả
`FUSION_UNAVAILABLE`; không sửa artifact cũ hoặc promote bundle từ kết quả đo mới.

Evidence riêng:
`D:/AIproject/predict-engine/candidates/verifications/230e7ba05b273b73106f0220-h5-clean-20261007/`.
Thư mục chứa request/protocol, script checksums, samples và reference checksums,
`benchmark/result.json`, worker logs và resource receipts.
Code chạy benchmark: `30bbe41`; fitting producer vẫn `ae50b5a...`.
Checksum generation, toàn bộ publication của bundle, original spec và OOS seal không đổi.

## Verification, lineage và artifacts

- Test suite tại lần chốt implementation: **352 PASS**; Ruff, mypy (74 files), sdist/wheel PASS.
- CLI replay: **237 native replays PASS**, maximum prediction error 0.
- Independent verifier: 237 replays trên toàn bộ rows của fold đầu/giữa/cuối,
  cả hai family và các retained seed fits; IDs, targets, label-end-time và weights khớp.
- 237 paired reference-loss checks khớp báo cáo; maximum error `2,220446049250313e-16`.
- Dataset SHA và sealed OOS checksum không đổi.
  OOS `[2026-08-05T15:32:00Z, 2026-09-04T15:32:00Z)`, 129.600 rows,
  vẫn **SEALED/NOT_EVALUATED**.
- Các test/replay trên là evidence của lần chốt implementation. Lần cập nhật này chạy thêm
  benchmark h5 trong process sạch và parity trên 512 rows; không phải một lần train mới.

Generation: `230e7ba05b273b73106f0220`.
Fitting producer: `ae50b5a3bb0f7b02e76613c96faff0fbd9bbe1fa`.
Implementation branch: `feature/predict-engine-phase-05-gbdt`, chưa merge/push.
Root: `D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220`.
MLflow parent: `89ee90b00b024293aa7301e86f2a7ca2`.
Checksum/authority/environment chi tiết nằm trong
[acceptance](../acceptance/2026-10-07-phase-05-gbdt-research.md).

| Artifact | Nội dung |
|---|---|
| identity.json, lineage.json, config.json | Data/code/lock/config identities và environment |
| fold-manifest.json, oos-seal.json | Shared folds và locked boundary |
| contracts.json, processing.json | Role-owned input/processing contracts và ordered typed inputs |
| checkpoints/study-*, trial-*, fit-*, final-*, unit-* | Immutable receipts, native models, OOF và resource evidence |
| analysis/<unit>/selection.json | Family selection, paired gates, seed/condition/calibration evidence |
| analysis/<unit>/metrics.json và plots | Group metrics, confusion/reliability, explanations và diagnostics |
| analysis/<direction-unit>/cross-calibrated-oof.parquet | Chronological calibration predictions |
| bundles/horizon-e858fdce... | H5 artifact bị resource gate từ chối |
| summary.json, report.md, checksums.json, completion.json | Kết quả research hoàn tất và publication checksums |
| candidates/verifications/230e7...-* | CLI/independent replay, paired-metric và resource-rejection audits |

## Hướng tiếp theo theo ưu tiên chất lượng

1. Đối chiếu per-class Direction với baseline trên đúng paired population:
   macro-F1, balanced accuracy, DOWN/UP recall, PR-AUC và calibrated log loss.
   Phân tích lỗi theo fold/volatility/condition để xác định bottleneck trước khi đổi model.
2. Nghiên cứu Direction/Return h15/h60 với input/label semantics và condition evidence hiện có.
   Return lift rất nhỏ hoặc không ổn định; Risk là task có lift rõ hơn trên development.
3. Mọi thử nghiệm mới cần config/gates và lineage riêng, freeze trước khi xem kết quả mới.
   Giữ OOS sealed, không bỏ required conditions hay sửa kết quả run cũ để tạo PASS.
4. Benchmark inference trong process sạch và profile từng bước đã hoàn tất ở mục trên.
   Nếu cần giảm single-sample latency, tối ưu anomaly inference với parity giữ nguyên;
   ưu tiên chất lượng dự đoán vẫn giữ như yêu cầu, hard memory/storage bounds vẫn áp dụng.

Các bước 1–3 là định hướng nghiên cứu tiếp, chưa được thực hiện trong lần cập nhật report.
Phase 5.5 simulation và Phase 6 locked-OOS/backtest chưa chạy.
