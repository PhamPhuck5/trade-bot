# Phase 4 report — Baseline experiment / Phase-5 handoff

Ngày đối chiếu: 2026-10-06. **Real-run gate: PASS; whole-branch final review: pending.**
Code ở branch `feature/predict-engine-phase-04-baselines`, worktree
`C:/Users/ADMIN/Documents/code/py/bot/.worktrees/predict-phase-04-baselines`; chưa merge main.
Tài liệu này có bản visible trong main, không có nghĩa main đã chứa implementation.

## 1. Scope và immutable identities

- Dataset: `0aa3e6db161885506c93509b`, schema 4, `market_v1`, `label_v1`;
  1,065,336 rows / 151,396,242 bytes; BTCUSDT target, ETH/SOL context.
- Decision range: `[2026-01-01T01:00:00Z, 2026-09-04T15:32:00Z)`.
  Snapshot này được chấp nhận, không chờ dữ liệu sát hôm nay; không gọi Historian/download data.
- Parquet SHA: `8057d3d1fce26662484faed1206f5391a779165c55ea7bf0161f619d9000b978`.
- Dataset generation revision: `07587ec0526fa1a7dc096be86529ba89a4c450c9`.
- Experiment: `46cc3c78b66d98fb354369d6`; producer/fitting revision:
  `fd99c32916be0da2ea3a9e6a7119833aa69d427e`, clean code, Python 3.13.15.
- Config ID: `389f49f8fe81a5b83c922c9d90263058daa944f23ceffc3b2efa682563583ce9`.
- Accepted review ID: `2f410c0b68d8989d3b3b5ba78285e42d31d18c6b37034d6321f5b4e2d7c1b542`.
- Artifact root: `D:/AIproject/predict-engine/experiments/46cc3c78b66d98fb354369d6`.
- MLflow root: `D:/AIproject/predict-engine/mlruns`;
  parent run `8eb12fb9bbb9422ea7f887d0412cb8ed`.

Manifest/checksums trong artifact là source of truth; không suy identity từ tên folder.
Source-time policy giữ nguyên `phase2_global_statistics_cutoff_received_time_v1`.
Funding/OI missing theo receipt 3.5 không bị fill/backdate và không phải input của hai profile này.

## 2. Protocol, routing và processing đã freeze trước metrics

Expanding train khởi đầu 90 ngày; validation/step 14/14 ngày; 9 folds toàn cục.
Minimum vẫn **8 evaluable folds**; train/eval minimum 5,000/1,000, slice minimum 100.
Purge/gap/embargo dùng manifest lookahead 61 phút, không phụ thuộc role.
OOS `[2026-08-05T15:32:00Z, 2026-09-04T15:32:00Z)` vẫn
**SEALED/NOT_EVALUATED**: chỉ private sealer hash/count, không health/target analysis.

| Role | Declared predictors | Development decisions mỗi horizon | Train/fold | Validation/fold |
|---|---:|---:|---:|---:|
| PRIMARY / CORE14 | 14 f-values | 62,375 | 25,905–58,073 | 4,019–4,020 |
| FALLBACK / ROBUST8 | 8 × f/m/a/c = 32 | 249,537 | 103,635–232,320 | 16,080–16,081 |
| UNAVAILABLE | Không fit/score | 0 | 0 | 0 |

CORE14: return_1m/5m/15m/60m, vol_5m/15m/60m, range_1m, log_quote_volume_1m,
volume_ratio_5m, vwap_distance_1m, imbalance_1m/5m/15m.
PRIMARY yêu cầu observed finite, coverage ≥0.95, feature/anchor age ≤120s.

ROBUST8: vol_5m/15m/60m, range_1m, log_quote_volume_1m, volume_ratio_5m,
imbalance_1m/5m. FALLBACK cho missing ở sáu optional inputs; range/log-volume vẫn essential
(coverage ≥0.6); optional coverage floor 0, known age/anchor ≤300s.
Ordered matrix là toàn bộ f, rồi m, a, c. Unknown age chỉ hợp lệ khi feature missing.
Primary failure do input mới xét fallback; estimator failure không phải routing trigger.

Hai mandatory classes **partial_core_window** và **bounded_delay** được đếm riêng,
kể cả khi co-occur trong một condition. Tất cả 9 folds vượt class gates 500 train / 100 eval;
bounded-delay validation có 8,040 decisions/fold. Không augmentation/simulated evidence.
Natural gaps/unused OI/funding/global quality tier không tự quyết định model role.

Mỗi baseline/role/fold fit median imputation, constant/all-null filter và standardization riêng
trên training. Validation chỉ transform frozen state. Không sửa source null/mask/age/coverage.
Fallback weights chuẩn hóa theo base_example_id; anomaly dedup theo instrument/decision/variant,
không nhân count theo horizon. Native pipeline giữ fitted medians/scales/columns/drop list.

Contract `model_family` giữ origin LR/Ridge của profile proposal; estimator thật được xác định
bằng `baseline`, `baseline_config` và native pipeline, không lấy family origin làm serving type.
Phase 5 phải công bố contract cho candidate mới, không mặc định reuse LR/Ridge contract cho GBDT.

## 3. Output contract

| Artifact | Nội dung / cách dùng |
|---|---|
| experiment-manifest.json, receipt.json, checksums.json | IDs, source/code/environment/lock lineage, status, tracker IDs, hash mọi file |
| dataset-manifest.json, config.json | Copy metadata immutable và numeric protocol/cost/anomaly settings |
| contracts.json, processing.json, frozen-review.json, input-review.json | Exact selected rules/order, proposal IDs, accepted health-only disposition, preprocessing declarations |
| fold-manifest.json, oos-seal.json | Shared UTC half-open windows, purge/embargo; sealed OOS state |
| support.json, condition-support.json | Mọi baseline/fold status, row/weight/class support; riêng mandatory-class evaluable folds |
| units/<unit>/<fold>/oof.parquet | Development validation predictions; không phải dataset input hoặc OOS predictions |
| units/<unit>/<fold>/pipeline.joblib | Native fitted preprocessing + estimator cho supervised baseline |
| metrics.json, coefficients.json, report.md, *.png | Fold/slice metrics, references, reliability/confusion/weights/timeline; không fit calibrator |
| anomaly.json; units/anomaly-*/<fold>/* | Role-specific IF/robust state, weighted sampling lineage, scores và evaluation-only corruption benchmark |

OOF keys/diagnostics giữ `base_example_id`, `feature_variant_id`, `variant_kind`,
exchange/market_type/symbol, UTC-us decision/label-end time, horizon, tier/profile,
role, contract_id, baseline, fold_id, diagnostic, condition/material flags, sample_weight;
strict target_direction/forward_return/realized_risk vẫn đi kèm để đánh giá.
`contract_id` ở OOF là canonical `model_input_contract_id` trong handoff.

Direction thêm `prob_down, prob_flat, prob_up` theo DOWN/FLAT/UP
(label enum thật là lowercase). Missing estimator class giữ probability 0 và available-class
lineage; clipping 1e-15 chỉ ở evaluator, không tạo class học được.
Return/risk thêm `raw_prediction, evaluated_prediction`; risk evaluated = max(0, raw).
Metric values không xác định là null + stable insufficient status, không NaN/fake zero.

Phase 5 join theo task/horizon/role/contract/baseline/fold và base/variant keys.
Không trộn roles/conditions hoặc đọc sealed OOS để chọn model/calibration.
Verify checksums trước khi load native joblib; chỉ load trusted local artifacts.
Processing state là fold-local, không copy fitted PRIMARY state sang FALLBACK.

## 4. Real evidence và reference baselines

594 supervised fits và 18 deduplicated anomaly fits PASS. Tất cả 18 reference groups có
9 evaluable folds. Balanced Logistic là diagnostic-only, không vào selection.
Direction metric dưới đây là log-loss; return/risk là MAE theo decimal-return unit.
Chọn theo median → worst-fold → dispersion; đây không phải production champion.
Không so superiority giữa hai roles có populations khác nhau.

| Task | Horizon | Role | Reference | Median primary metric | Folds |
|---|---:|---|---|---:|---:|
| direction | 5 | FALLBACK | LogisticRegression | 0.4475951 | 9 |
| direction | 5 | PRIMARY | LogisticRegression | 0.4428183 | 9 |
| direction | 15 | FALLBACK | LogisticRegression | 0.8074970 | 9 |
| direction | 15 | PRIMARY | LogisticRegression | 0.8017359 | 9 |
| direction | 60 | FALLBACK | LogisticRegression | 1.046179 | 9 |
| direction | 60 | PRIMARY | LogisticRegression | 1.043412 | 9 |
| forward_return | 5 | FALLBACK | Ridge | 0.0007647772 | 9 |
| forward_return | 5 | PRIMARY | Ridge | 0.0007763891 | 9 |
| forward_return | 15 | FALLBACK | Ridge | 0.001347238 | 9 |
| forward_return | 15 | PRIMARY | Ridge | 0.001363831 | 9 |
| forward_return | 60 | FALLBACK | ZeroReturn | 0.002580589 | 9 |
| forward_return | 60 | PRIMARY | Ridge | 0.002585558 | 9 |
| realized_risk | 5 | FALLBACK | Ridge | 0.0003593961 | 9 |
| realized_risk | 5 | PRIMARY | Ridge | 0.0003454557 | 9 |
| realized_risk | 15 | FALLBACK | Ridge | 0.0005223096 | 9 |
| realized_risk | 15 | PRIMARY | Ridge | 0.0005075203 | 9 |
| realized_risk | 60 | FALLBACK | Ridge | 0.0009346716 | 9 |
| realized_risk | 60 | PRIMARY | Ridge | 0.0009148466 | 9 |

Independent replay: 36 representative naive/linear units, đủ task/horizon/role, first fold;
native predictions và independently recomputed weighted log-loss/MAE khớp (tolerance 1e-12).
Không tuyên bố replay toàn bộ 594 pipelines. Receipt:
`D:/AIproject/predict-engine/experiments/verifications/46cc3c78b66d98fb354369d6-replay.json`.
Dataset five-file checksums giữ nguyên trước/sau run/replay.

IF dùng 200 trees, max_samples=min(4096,n), max_features=1, bootstrap=false,
contamination=auto, seed=42, n_jobs=1; weighted deterministic resampling được lưu digest/multiplicity.
Training-only weighted score quantiles .99/.999 và robust-z warning/unsafe 6/12;
hard rule → UNSAFE precedes statistic states. Corruption benchmark không phải real-market
precision/recall hoặc canonical augmentation.

## 5. Resource và giới hạn

Runtime 1750.297s (~29.2 phút); sampled peak working set 4,544 MiB.
Logical experiment 580,730,853 bytes (~554 MiB);
local tracking 14,009,031 bytes (~13.4 MiB).
D là exFAT, allocation unit 131,072 bytes: nhiều MLflow files nhỏ gây overhead vật lý.
Observed free-space delta ~3.02 GB, không được gọi 554 MiB là toàn bộ disk footprint.
Sau run/replay còn ~16.39 GB free; vẫn trong operator scope 30 GB; không áp reserve 8 GiB.

Deferred: RiskPersistence (không có native-unit mapping), CORE21, augmentation,
market regime buckets, calibration fitting, GBDT, serving bundle và strategy/backtest PnL.
Không giữ/thu thập aggTrade ở Phase 4. PASS ở đây chỉ là baseline/lineage/support gate;
full-V1 paired validation, Risk/OMS/broker và production promotion thuộc các phase sau.

Xem [acceptance receipt](../acceptance/2026-10-06-phase-04-baseline-experiment.md).
