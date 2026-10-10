# Thiết kế Phase 5 — Core GBDT, Calibration và Signal Fusion

**Trạng thái:** Đề xuất để review.

**Phạm vi:** predictEngine Phase 5. Tài liệu này định nghĩa GBDT candidate training,
hyperparameter search có giới hạn, direction-probability calibration, primary/fallback model
artifacts, deterministic per-horizon fusion và immutable candidate bundle. Phase 6 sở hữu locked
OOS/full backtest; Phase 7 sở hữu passive inference runtime và live routing.

**Nguồn quyết định:**

- `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`
- `predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md`
- `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`
- `predictEngine/docs/plans/2026-09-21-phase-03-multi-horizon-labels-dataset-implementation.md`
- `prediction_system_design_vi.md`

**Quyết định chính:** Phase 5 tạo một primary/fallback `TaskModelBundle` cho mỗi
`task × horizon`, sau đó một `HorizonPredictionBundle` tham chiếu ba task bundles, anomaly-gate
artifacts và một fusion policy deterministic. Mỗi role bundle đóng gói immutable
`ModelInputContract` và generated integration interface. LightGBM là core candidate, XGBoost là
challenger; mọi artifact chỉ mang trạng thái `PRODUCTION_CANDIDATE` cho đến khi Phase 6/9 pass.

**Phase-3.6 r2 amendment (2026-10-04):** mỗi role là một processing/model pipeline riêng,
theo [design](../research/phase-03-6-model-input-contracts/dual-pipeline-design.md).
Full V1 candidate completion cần cả hai pipelines và development evidence cho intended
mandatory degradation classes; primary-only artifacts là partial progress, không full bundle.

## 1. Mục tiêu

- Chứng minh GBDT có lift ổn định so với Phase 4 reference baseline trên cùng development folds,
  dataset, sample weights và research-cost assumptions.
- Train riêng primary và dedicated fallback model cho `direction`, `forward_return` và
  `realized_risk` ở mỗi configured horizon.
- Cho phép mỗi model/version chọn input đã implement bằng contract cấu hình được; không buộc mọi
  model dùng toàn bộ `market_v1` hoặc một global fixed feature map.
- Calibrate direction probability riêng cho primary/fallback bằng time-ordered out-of-fold
  evidence, không fit/evaluate trên cùng predictions.
- Xác định supported fallback conditions bằng metric/support gates riêng, không để aggregate
  metric che một contracted condition tệ.
- Chuẩn hóa direction/return/risk outputs và tạo một per-horizon score có version nhưng không
  biến prediction thành order instruction.
- Đóng gói native model, calibration, transforms, feature schema, fusion policy, checksums và
  lineage thành immutable candidate bundles có thể replay/rollback.
- Giữ CPU là canonical training/inference path; GPU chỉ là optional benchmark có lineage riêng.

## 2. Ngoài phạm vi

- Không mở hoặc tính metric trên locked OOS.
- Không chạy full cost-aware strategy backtest, PnL, Sharpe, turnover, drawdown hoặc position
  sizing.
- Không triển khai live inference API, router, broker/exchange/Historian client hoặc scheduler.
- Không tạo model cho `UNAVAILABLE` rows và không dùng fallback để che primary/runtime failure.
- Không train ranking, formal regime, NLP, order-book, CatBoost, ensemble, stacking hoặc deep
  learning.
- Không learned fusion/meta-model; fusion weights trong MVP là fixed/versioned.
- Không tạo per-gap-profile fallback model hoặc per-profile calibrator.
- Không để anomaly score trực tiếp trở thành alpha weight, BUY/SELL hay order instruction.
- Không auto-promote candidate dù development metrics pass.

## 3. Invariants kế thừa

### 3.1. Dataset và fold invariants

- Input là immutable Phase 3 dataset manifest cùng approved Phase 4 fold manifest.
- Phase 5 dùng đúng global temporal boundaries, purge/gap/embargo và locked-OOS boundary của
  Phase 4; trainer không được sinh fold mới trong candidate comparison.
- Mọi variants cùng `base_example_id` ở cùng fold và dùng chung strict target bundle.
- Primary/fallback populations phải dùng đúng frozen Phase 4 `ModelInputContract` và
  model-relative assessment; global Phase 2 tier/profile chỉ là diagnostics.
- Primary population gồm observed rows pass primary contract. Fallback population gồm
  natural/simulated rows fail primary vì contracted degradation nhưng pass fallback contract.
- Fallback variants giữ base-normalized weights: tổng weight của một base example bằng `1.0`.
- `UNAVAILABLE` không thuộc model/calibration population.
- Locked OOS luôn `SEALED/NOT_EVALUATED`; mọi attempt materialize trả
  `LOCKED_OOS_ACCESS_DENIED`.

### 3.2. Predictor invariants

Tree models được phép nhận:

- `f__*` feature values;
- `m__*` missing masks;
- `a__*` feature ages;
- `c__*` feature coverage;
- `fc__*` family coverage.

Không được dùng làm predictor:

- source-quality `sq__*`;
- `quality_tier`, `gap_profile`, instrument ID;
- base/variant/scenario IDs;
- lineage, execution-price và target metadata.

LightGBM/XGBoost dùng native missing-value handling. Phase 5 không median-impute tree inputs và
không tự tạo feature schema khác cho từng gap condition. Ordered columns là subset explicit trong
contract của candidate, không tự động lấy mọi cột có prefix hợp lệ.

Primary và fallback có thể có feature subsets/projection/config khác nhau. Freeze/persist
role-specific processing manifests và explicit native-NaN/identity transforms; không copy
primary fitted state/calibration. Feature derivation must match the Phase-4 frozen version/
config. New unimplemented formula/provider is V2 work, not an implicit missing-value fix.

## 4. Kiến trúc tổng thể

```text
Phase 3 Dataset + Phase 4 Fold/Baseline Artifacts
                       │
                       ▼
             Dataset / Schema / Fold Guard
                       │
           ┌───────────┴───────────┐
           ▼                       ▼
    PRIMARY Population      FALLBACK Population
    primary-contract pass   fallback-contract pass
           │                       │
           └───────────┬───────────┘
                       ▼
             Task/Horizon/Role Trainer
                 │             │
             LightGBM       XGBoost
                 └──────┬──────┘
                        ▼
          HPO on Representative Inner Folds
                        ▼
          Full Development-Fold Evaluation
                        ▼
          Seed Stability + Candidate Selection
                        ▼
        Direction Cross-Calibration / Residual Stats
                        ▼
               TaskModelBundle Artifacts
                        │
       Direction ───────┼──── Return ───── Risk
                        ▼
       Anomaly Gate Reference + Fusion Policy
                        ▼
             HorizonPredictionBundle
                        ▼
        Immutable PRODUCTION_CANDIDATE Artifact
```

Phase 5 có các boundary độc lập:

1. guards xác nhận dataset/fold/schema và locked-OOS state trước training;
2. model adapters sở hữu fit/predict/native serialization;
3. HPO chỉ chọn model config, không thay fold/population policy;
4. calibration chỉ nhận direction OOF predictions;
5. fusion chỉ nhận typed task predictions, không tự load/raw-query data;
6. contract publisher tạo canonical machine-readable interface nhưng không map sang Historian
   endpoint/transport internals;
7. bundle writer chỉ đóng gói candidate đã pass configured gates.

## 5. Model topology và common adapter

### 5.1. Experiment identity

Một supervised candidate unit được định danh bởi:

```text
dataset_id
× fold_manifest_id
× task
× horizon
× model_role
× model_input_contract_id
× model_family
× search_space_version
× training_policy_version
```

Task:

- `direction`
- `forward_return`
- `realized_risk`

Role:

- `PRIMARY`
- `FALLBACK`

Model pooled qua configured instruments; instrument vẫn là report dimension, không phải predictor.
Horizon lấy từ dataset manifest, không hard-code riêng `(5, 15, 60)`.

### 5.2. Model families

- LightGBM là mandatory core candidate.
- XGBoost là mandatory challenger trên cùng folds/features/weights/metrics.
- Candidate selection được phép chọn family khác nhau cho từng task/horizon/role.
- CatBoost chỉ mở lại khi có categorical/context use case và spec riêng.

### 5.3. Adapter contract

Mỗi model family implement cùng logical interface:

```text
fit(train_matrix, target, sample_weight, inner_eval_set, config)
predict(matrix)
predict_proba(matrix)       # direction only
feature_importance()
predict_contributions(sample)
save_native(path)
load_native(path)
```

Adapter trả model family/version, best iteration, ordered features, training timings và native
artifact checksum. Phase 7 không gọi trực tiếp library-specific API ngoài adapter boundary.

### 5.4. `ModelInputContract` và integration interface

Mỗi `task × horizon × role` candidate tham chiếu đúng contract đã được Phase 4 freeze. Canonical
contract chứa ít nhất:

- contract schema/version và stable content-derived ID;
- task, horizon, role, feature implementation version;
- ordered predictor columns cùng type/shape/null semantics;
- required values/masks/ages/coverage inputs;
- primary completeness/freshness rules hoặc fallback-supported degradation conditions;
- stable unsupported/schema reason codes;
- opaque serialization/schema references đủ để caller tạo payload đúng.

Contract content được cấu hình theo model/version, không bị giới hạn bởi một global feature list.
Chọn subset feature đã implement chỉ cần contract mới; feature/provider mới cần implementation,
tests và contract version mới. Unknown predictor hoặc declared input chưa có implementation fail
`MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE` trước training.

Phase 5 phải xuất cả canonical JSON và human-readable interface document. Tài liệu cho biết model
cần input gì và time/null semantics ra sao, nhưng không chứa Historian URL, table, cursor, retry,
exchange connection hoặc materialization implementation. Orchestrator sở hữu transport; bundle
sở hữu model semantics.

## 6. Task-specific model semantics

### 6.1. Direction

- Objective là three-class multiclass classification.
- Canonical class order là `DOWN`, `FLAT`, `UP` trong train, metrics, calibration và artifact.
- Canonical candidate không dùng class weighting.
- Diagnostic candidate dùng inverse-square-root class frequency, không dùng full inverse-frequency
  mặc định.
- Fold thiếu train class tạo `INSUFFICIENT_TRAIN_SUPPORT`; không thêm probability/class giả.
- Raw logits và uncalibrated probabilities được persist cho calibration/replay.

### 6.2. Forward return

- Target giữ nguyên Phase 3 simple forward return; trainer không chuyển sang absolute price hoặc
  tự trừ cost.
- Canonical objective tối ưu absolute-error/L1 semantics.
- Robust/Huber-compatible objective là bounded challenger nếu adapter hỗ trợ cùng semantics.
- Raw prediction là signed expected return và không bị clamp.
- Cost-aware interpretation chỉ nằm trong diagnostics/Phase 6, không sửa training target.

### 6.3. Realized risk

- Target Phase 3 phải finite và `>= 0`.
- Trainer dùng `log1p(realized_risk)` làm transformed target.
- Prediction inverse-transform bằng `expm1`, sau đó clamp về `>= 0`.
- Artifact/report giữ raw transformed prediction, inverse prediction, evaluated prediction và
  clip rate.
- Không dùng locked-OOS outcomes để fit transform hoặc post-processing.

### 6.4. Regression uncertainty metadata

Return/risk không fit formal calibrator trong MVP. Phase 5 lưu từ development OOF predictions:

- signed/absolute residual quantiles;
- median bias;
- error distribution theo role/tier/profile/instrument;
- empirical interval coverage diagnostics.

Các thống kê này là uncertainty metadata, không tự sửa output trừ risk inverse/clamp policy đã
version hóa.

## 7. Fallback population và supported-condition lifecycle

### 7.1. Initial research population

Initial fallback study train trên toàn bộ model-relative degradation conditions đã được contract
khai báo và có đủ train support. Với feature catalog hiện tại, candidate conditions có thể bắt đầu
từ:

- `missing_trade_activity`
- `missing_funding`
- `missing_open_interest`
- `missing_market_context`
- `partial_core_window`
- `multi_family_gap`

Danh sách trên là vocabulary ban đầu của `market_v1`, không phải global allowlist và không bắt
mọi model phải dùng các feature family tương ứng. Một condition chỉ liên quan tới model khi nó làm
primary contract fail và fallback contract vẫn pass.

Natural/simulated rows giữ separate lineage và combined training dùng Phase 4 base-normalized
weights. Simulated ở đây chỉ là che/stale/partial hóa observation thật để kiểm thử độ bền; không
sinh giá, return, volume, funding, open interest hay outcome giả. Không thêm condition ID, global
`gap_profile`, tier hoặc scenario ID vào predictor matrix.

### 7.2. Condition eligibility

Một contracted degradation condition chỉ trở thành supported candidate nếu:

- có ít nhất configured minimum evaluable folds;
- có ít nhất configured weighted validation support;
- direction có đủ per-class support cho required metrics;
- combined candidate beat fallback reference baseline;
- condition slice không vượt maximum degradation/calibration/resource thresholds.

Research defaults:

- `minimum_condition_folds = 5`
- `minimum_condition_weighted_examples = 500`

Đây là versioned research defaults, không phải production truth.

### 7.3. Deterministic one-pass filtering

Để tránh vòng lặp condition-selection không dừng:

1. train/evaluate initial fallback candidate trên candidate conditions;
2. tính eligible supported set đúng một lần từ frozen gates;
3. retrain final fallback candidate đúng một lần trên supported set;
4. re-evaluate final candidate trên toàn bộ development folds;
5. nếu bất kỳ supported condition nào fail sau retrain, bundle unit bị reject; không tiếp tục loại
   condition/retrain lặp lại trong cùng run.

Unsupported condition không được ghi vào routing capabilities. Runtime không được route sang
fallback khi condition đó chưa được fallback contract hỗ trợ; nó cũng không được ép row quay về
primary nếu primary contract đã fail.

Nếu supported set rỗng: persist insufficient-support result, không retrain empty population
và không vacuous PASS. Nếu set bỏ sót predeclared mandatory operating class: report partial
progress, không complete V1 pair. Có thể tiếp tục primary study nhưng không xuất paired
PRODUCTION_CANDIDATE cho scope đó. Điều chỉnh intended scope phải là reviewed generation
mới; không nới gates/drop required classes sau khi nhìn kết quả cùng generation.

## 8. Hyperparameter optimization

### 8.1. Search framework và budget

Phase 5 dùng bounded, seeded Optuna studies với immutable search-space config.

Research defaults cho mỗi `task × horizon × role`:

- LightGBM: tối đa 20 completed trials;
- XGBoost: tối đa 10–15 completed trials sau khi LightGBM có valid candidate;
- explicit wall-clock/trial timeout;
- canonical CPU execution, bounded threads và không oversubscribe RAM.

Changing search space, budget, sampler, seed hoặc representative folds tạo study ID mới.

### 8.2. Representative folds

HPO không chạy mọi 12–24 folds cho mỗi trial. Fold selector lấy deterministic:

- earliest evaluable development fold;
- middle evaluable development fold;
- most recent evaluable development fold trước locked OOS.

Selection chỉ dựa fold order/support contract, không dựa metric. Nếu dưới ba eligible folds, unit
không HPO và trả `INSUFFICIENT_HPO_FOLDS`.

### 8.3. Nested early stopping

Outer validation tuyệt đối không dùng cho early stopping. Mỗi outer train partition được chia:

```text
outer training rows
├── inner fit segment
└── purged inner early-stop tail

outer purge/gap
outer validation rows
```

Inner boundary phải giữ base groups và lookahead purge giống Phase 4. Trial objective chỉ nhận
metric trên outer validation sau khi fit/early-stop hoàn tất.

### 8.4. Trial objective và invalid trials

- Direction tối ưu median weighted multiclass log-loss.
- Return tối ưu median weighted MAE.
- Risk tối ưu median weighted MAE sau inverse/clamp.
- Failed/insufficient folds được ghi stable reason; trial không được coi missing metric là zero.
- Trial thiếu minimum representative folds bị invalid, không được rank.

### 8.5. Full-fold và seed validation

Sau HPO:

1. top configured candidates chạy lại trên mọi development fold;
2. selection dùng median primary metric, worst-fold metric và dispersion;
3. top candidate chạy lại với ba fixed seeds;
4. seed instability vượt configured tolerance làm candidate fail gate.

Final training dùng median best iteration từ development folds rồi retrain trên toàn bộ eligible
development population. Locked OOS không bao giờ là early-stop set.

### 8.6. GPU policy

- CPU là canonical path cho training, replay và inference portability.
- RTX 4050 6 GB chỉ được dùng trong optional XGBoost/HPO speed benchmark.
- GPU run phải log hardware/CUDA/library metadata và so prediction parity với CPU tolerance.
- Candidate bundle không được bắt buộc CUDA và không đổi model semantics chỉ vì GPU availability.

## 9. Candidate selection gates

Mỗi task/horizon/role/model-family candidate được so với Phase 4 reference baseline trên paired
development folds.

Default research gates:

- median primary metric tốt hơn reference baseline;
- fold win rate `>= 0.60` trên evaluable paired folds;
- worst-fold relative degradation không vượt configured limit;
- không có mandatory instrument/model-relative-condition slice bị catastrophic degradation;
- direction calibration không tệ hơn uncalibrated output sau calibration stage;
- latency, peak memory và model size nằm trong configured research budgets.

Thresholds thuộc `candidate_gate_config_version`; trainer không hard-code. Passing gates chỉ tạo
`PRODUCTION_CANDIDATE`, không tạo production champion.

Primary-under-contracted-degradation và no-prediction comparison không phải gate Phase 5; Phase 6
sở hữu comparison đó.

## 10. Direction probability calibration

### 10.1. Calibration method

- Canonical method là multiclass temperature scaling trên raw logits.
- Một scalar temperature giữ class ordering và được serialize bằng inspectable JSON.
- Isotonic/per-class alternatives chỉ là diagnostic research khi support đủ; không nằm trong
  canonical bundle MVP.
- Primary và fallback có calibrator riêng cho từng horizon.
- Không tạo calibrator riêng cho gap profile/tier.

### 10.2. Time-ordered cross-calibration

Để calibration metrics không optimistic:

1. candidate config được freeze trước calibration evaluation;
2. mỗi outer fold tạo raw direction OOF logits/probabilities;
3. calibrator đánh giá fold `k` chỉ được fit từ eligible OOF predictions của folds trước `k`;
4. fold chưa có đủ prior support mang `CALIBRATION_WARMUP` và không đóng góp calibrated aggregate;
5. raw metrics vẫn được ghi cho mọi evaluable fold;
6. final candidate calibrator chỉ fit trên toàn bộ development OOF predictions sau khi
   cross-calibration policy đã được đánh giá.

Không fit calibrator bằng predictions rồi báo calibration metric trên chính predictions đó.

### 10.3. Calibration gates

Report ít nhất:

- raw/calibrated log-loss;
- multiclass Brier score;
- expected calibration error;
- reliability buckets;
- predicted probability distribution;
- metrics theo role/tier/profile/instrument.

Nếu calibrated result làm configured primary metric/calibration metric xấu hơn:

- không publish fitted calibrator;
- dùng identity calibration artifact với `calibration_status=UNCALIBRATED`;
- candidate không được tuyên bố đủ điều kiện dùng probability như sizing confidence;
- research task predictions vẫn được giữ để Phase 6 phân tích.

## 11. Anomaly và data-health integration boundary

Phase 5 không retrain anomaly như một supervised task. `HorizonPredictionBundle` tham chiếu
các anomaly artifacts/policies được Phase 4 lựa chọn theo model role:

- `primary_anomaly_detector`
- `fallback_anomaly_detector`

Anomaly state semantics:

| State | Phase 5 fusion behavior |
|---|---|
| `NORMAL` | Cho phép task predictions và fused score |
| `SUSPICIOUS` | Cho phép output nhưng giữ warning/reasons |
| `UNSAFE` | Không tạo fused score; trả `ANOMALY_GATE_BLOCKED` |

Data-health invalid hoặc `UNAVAILABLE` nằm ngoài anomaly ML và trả `NO_PREDICTION` ở runtime
Phase 7. Anomaly score không được cộng/trừ như alpha weight.

## 12. Deterministic per-horizon fusion

### 12.1. Input contract

Fusion ở từng horizon nhận:

- calibrated `P(DOWN)`, `P(FLAT)`, `P(UP)`;
- expected forward return;
- predicted non-negative realized risk;
- model role, tier/profile và uncertainty metadata;
- anomaly/data-health gate result.

Không trộn predictions của nhiều horizon trong Phase 5.

### 12.2. Normalization

```text
direction_score = P(UP) - P(DOWN)

return_scale_h = max(
    median(abs(training forward return)),
    configured return_scale_floor
)

return_score = tanh(expected_return / return_scale_h)

risk_reference_h = median(training realized risk)
risk_floor_h = max(
    configured positive epsilon,
    training lower-risk quantile
)

risk_multiplier = clip(
    risk_reference_h / max(predicted_risk, risk_floor_h),
    configured minimum_risk_multiplier,
    1.0
)
```

Mọi statistics được fit từ eligible development training data theo frozen policy và persist trong
fusion artifact. Low predicted risk không boost score lớn hơn `1.0`; risk không được đảo dấu.

### 12.3. Fusion formula

MVP dùng fixed weights:

```text
w_direction = 0.5
w_return = 0.5

fused_score = clip(
    (w_direction * direction_score
     + w_return * return_score)
    * risk_multiplier,
    -1.0,
    1.0
)
```

Weights, scales, floors và clipping policy có `fusion_policy_version`. Không tune weights trên
development metrics trong MVP; learned linear meta-model/stacking cần spec sau Phase 6.

### 12.4. Quality và confidence boundary

- Quality tier/profile không trực tiếp nhân giảm `fused_score` bằng hệ số tùy ý.
- Phase 5 xuất calibration/residual/group-error metadata để mô tả uncertainty.
- Risk/OMS ở phase sau quyết định dùng tier/profile/confidence để abstain hoặc giảm size.
- Confidence thấp không tự tạo `NO_PREDICTION` trong Phase 5.
- Fused score không phải `BUY/SELL`, không chứa quantity, leverage, order type hoặc price.

### 12.5. Partial task failure

Nếu thiếu hoặc lỗi một trong direction/return/risk artifacts:

- individual diagnostic predictions đã tạo hợp lệ có thể được audit;
- không tạo fused score;
- trả stable status `FUSION_UNAVAILABLE`;
- không thay artifact lỗi bằng naive baseline và không chuyển primary sang fallback.

## 13. Bundle architecture

### 13.1. TaskModelBundle

Mỗi `task × horizon` bundle chứa:

```text
TaskModelBundle
├── primary_model
├── primary_calibration_or_identity       # direction only
├── primary_uncertainty_metadata
├── primary_model_input_contract
├── primary_processing_manifest          # features/projection/transform policy + checksums
├── primary_transform_or_identity        # role-owned fitted state / native-NaN identity
├── fallback_model
├── fallback_calibration_or_identity      # direction only
├── fallback_uncertainty_metadata
├── fallback_model_input_contract
├── fallback_processing_manifest
├── fallback_transform_or_identity
├── generated_input_interface             # canonical JSON + human-readable document
└── task_bundle_manifest
```

### 13.2. HorizonPredictionBundle

```text
HorizonPredictionBundle
├── direction TaskModelBundle reference
├── return TaskModelBundle reference
├── risk TaskModelBundle reference
├── primary/fallback anomaly references
├── fusion policy
├── input materialization requirements
├── supported condition/routing capabilities
└── horizon bundle manifest
```

Bundle chỉ mang status `PRODUCTION_CANDIDATE`; live routing implementation thuộc Phase 7.

Input materialization requirement của một horizon là union có type/shape/time semantics rõ ràng
của ba task contracts. Tuy nhiên, một fallback condition chỉ được horizon bundle công bố là
supported khi cả direction, return và risk task cần cho fusion đều có fallback contract pass dưới
condition đó. Nếu một task không hỗ trợ, horizon trả `FUSION_UNAVAILABLE`; không âm thầm bỏ task
hoặc thay bằng baseline.

### 13.3. Required manifest fields

- bundle ID/schema/status/version;
- task/horizon/model role/model family;
- native model format/version/checksum;
- primary/fallback `ModelInputContract` ID, schema version và checksum;
- paired role-processing manifest IDs/config/checksums, input/output orders, preprocessing
  state-or-identity and role compatibility, intended mandatory degradation classes;
- generated integration-interface JSON/document references và checksums;
- ordered predictor columns, type/shape/null/time/freshness semantics và feature implementation
  versions theo từng role;
- label/cost/scenario-set versions;
- target transform/post-processing versions;
- calibration method/status/parameters/checksum;
- supported model-relative conditions và capability requirements;
- dataset/fold/HPO/gate/MLflow lineage;
- metrics by fold/global diagnostic tier/profile/model-relative condition/instrument/variant kind;
- fusion/anomaly references and checksums;
- environment/library/hardware metadata;
- latency/memory/model-size benchmark;
- rollback-compatible previous-bundle reference.

### 13.4. Serialization

- LightGBM dùng documented native model format.
- XGBoost dùng documented native JSON/UBJ-equivalent format.
- Calibration, transforms, fusion policy và manifests dùng canonical JSON.
- MLflow flavor được giữ cho research tracking nhưng arbitrary pickle/joblib không là canonical
  production artifact.
- Mọi file có SHA-256; artifact directory content-addressed và không overwrite.
- Digital signing chưa nằm trong MVP cá nhân; checksum + immutable path là đủ.

## 14. Explainability và diagnostics

Mỗi evaluated candidate xuất:

- gain/split importance;
- fold/seed feature-rank stability;
- permutation importance trên out-of-time validation;
- native prediction-contribution values trên deterministic sampled rows;
- direction confusion/reliability plots;
- return/risk residual and prediction-bucket plots;
- fallback metrics theo global diagnostic tier/profile, model-relative condition,
  natural/simulated và instrument;
- resource and latency summaries.

Không thêm dependency SHAP riêng nếu native contribution API đủ cho required report. Không làm
interaction discovery hoặc causal interpretation trong Phase 5.

## 15. MLflow lineage

Phase 5 tiếp tục dùng Phase 4 local MLflow backend và hierarchy:

```text
parent: task × horizon × role × model family
├── HPO study/trials
├── full-fold evaluation
├── seed-stability runs
├── direction cross-calibration run
└── final candidate packaging
```

Log tối thiểu:

- dataset/fold/reference-baseline IDs và checksums;
- primary/fallback `ModelInputContract` IDs/checksums và generated-interface checksums;
- task/horizon/role/family/search/training policy;
- representative folds và trial outcomes;
- best iterations and seed results;
- raw/calibrated OOF predictions;
- condition filtering/retrain decision;
- feature importance/contribution artifacts;
- bundle files/checksums/status;
- code revision, dirty-worktree/patch hash, environment và hardware.

Canonical CV/reproduction candidate phải chạy từ clean revision. Dirty research runs được phép
nhưng không được publish như canonical candidate.

## 16. Runtime và resource evidence

Phase 5 chưa khóa absolute production SLO trước khi Phase 7 có workload thật, nhưng mọi final
candidate phải benchmark:

- single-row latency p50/p95;
- configured batch latency p50/p95;
- peak process memory;
- native artifact/model size;
- configured CPU threads;
- hardware/library versions.

Resource budget nằm trong versioned config. Candidate tốt hơn predictive metric nhưng vượt budget
không được package như eligible candidate mà phải ghi `RESOURCE_BUDGET_EXCEEDED`.

## 17. Stable failure contract

Contract/leakage/artifact violations fail toàn candidate run:

- `DATASET_MANIFEST_MISMATCH`
- `FOLD_MANIFEST_MISMATCH`
- `FEATURE_SCHEMA_MISMATCH`
- `MODEL_INPUT_CONTRACT_INVALID`
- `MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE`
- `MODEL_INPUT_CONTRACT_MISMATCH`
- `LOCKED_OOS_ACCESS_DENIED`
- `BASE_WEIGHT_CONTRACT_VIOLATION`
- `OUTER_VALIDATION_USED_FOR_EARLY_STOPPING`
- `CALIBRATION_LEAKAGE_DETECTED`
- `ARTIFACT_CHECKSUM_MISMATCH`
- `ARTIFACT_ALREADY_EXISTS`

Expected research outcomes được persist, không crash parent run:

- `INSUFFICIENT_TRAIN_SUPPORT`
- `INSUFFICIENT_HPO_FOLDS`
- `INSUFFICIENT_CONDITION_SUPPORT`
- `TRIAL_FAILED`
- `CANDIDATE_GATE_FAILED`
- `CALIBRATION_WARMUP`
- `UNCALIBRATED`
- `CONDITION_SET_REJECTED_AFTER_RETRAIN`
- `SEED_INSTABILITY_EXCEEDED`
- `RESOURCE_BUDGET_EXCEEDED`
- `ANOMALY_GATE_BLOCKED`
- `FUSION_UNAVAILABLE`

Primary model failure, missing/corrupt artifact hoặc schema mismatch không được kích hoạt fallback.

## 18. Verification strategy

### 18.1. Data/population tests

- primary/fallback selectors match Phase 4 contracts;
- global feature missing nhưng nằm ngoài primary contract không làm row rời primary population;
- contracted degradation làm primary fail chỉ vào fallback khi fallback contract pass;
- fallback base weights sum `1.0` after condition filtering;
- forbidden metadata never enters predictor columns;
- unsupported/`UNAVAILABLE` rows never enter final model/calibration population;
- same fold manifest/checksum is used across baseline, LightGBM and XGBoost comparisons.

### 18.2. Temporal/HPO leakage tests

- representative folds selected only from order/support metadata;
- outer validation rows never enter inner early-stop fit/eval;
- purge and base grouping remain intact at inner boundary;
- trial ranking ignores invalid/missing fold metrics;
- locked OOS reader cannot materialize rows in HPO/full-fold/final retrain paths.

### 18.3. Model semantic tests

- direction class order stays `DOWN/FLAT/UP` even when reporting slices miss a class;
- return prediction remains signed simple return;
- risk `log1p/expm1/clamp` roundtrip and clip rate are correct;
- native save/load preserves predictions within configured tolerance;
- CPU canonical replay matches optional GPU-produced candidate within tolerance.

### 18.4. Calibration tests

- fold `k` calibrator only sees earlier-fold OOF predictions;
- warmup folds are not misreported as calibrated;
- final calibrator uses only development OOF predictions;
- primary/fallback calibrators cannot be swapped;
- worse calibrator creates identity/`UNCALIBRATED`, not hidden metric selection.

### 18.5. Condition lifecycle tests

- initial metrics compute for every candidate contracted condition;
- eligible set is frozen before final retrain;
- final fallback retrains exactly once;
- any post-retrain condition gate failure rejects the unit instead of looping;
- routing capabilities contain only final supported conditions.

### 18.6. Fusion/gate tests

- fusion statistics use development training data only;
- risk multiplier never exceeds `1.0` or flips score sign;
- global quality tier/profile do not silently select role hoặc change fused score;
- horizon materialization uses the typed union of task inputs;
- fallback capability uses the intersection of required task support;
- `SUSPICIOUS` preserves score plus warning; `UNSAFE` blocks fusion;
- missing task artifact produces `FUSION_UNAVAILABLE`, not naive substitution;
- fused score stays in `[-1, 1]` and contains no order semantics.

### 18.7. Bundle/lineage tests

- same inputs/config/code produce same logical bundle ID;
- dataset/model/calibration/fusion change produces new ID;
- all manifest references/checksums resolve;
- native artifacts load through common adapter;
- canonical contract JSON và human-readable interface resolve to the same ordered inputs and
  semantics;
- generated interface contains no Historian/exchange endpoint, query, cursor or retry details;
- unknown/unimplemented contracted input fails before training/package;
- artifact directory is immutable and rollback reference is compatible.

## 19. Phase handoff

Phase 5 bàn giao cho Phase 6:

- selected `PRODUCTION_CANDIDATE` bundles;
- raw/calibrated development OOF predictions;
- Phase 4 baseline paired comparisons;
- supported-condition evidence and rejected-condition reasons;
- immutable primary/fallback `ModelInputContract` artifacts và generated integration interfaces;
- horizon input-union cùng supported-condition intersection;
- residual/calibration/explainability/resource reports;
- sealed locked-OOS boundary and checksums.

Phase 6 mới được mở locked OOS, chạy full cost-aware backtest và so sánh
primary-under-contracted-degradation,
fallback, naive/no-prediction. Phase 7 chỉ implement runtime/router sau khi bundle contract được
Phase 6 chấp nhận; Phase 9 mới dùng live gap/calibration evidence để đề xuất promotion.

## 20. Backlog sau Phase 5

- CatBoost khi categorical/context features tạo lift rõ.
- Quantile return/risk models và distributional uncertainty.
- Learned linear fusion/stacking từ strictly OOF task predictions.
- Per-profile calibration chỉ khi shared fallback calibrator không đạt và support đủ lớn.
- Ensemble/multi-task/multi-horizon/DL sau khi GBDT plateau.
- GPU-required training chỉ khi benchmark chứng minh lợi ích và CPU replay path còn tương thích.
- Digital artifact signing khi bundle cần phân phối qua trust boundary.

## 21. Acceptance criteria

- LightGBM và XGBoost implement cùng adapter contract và benchmark trên đúng Phase 4 folds.
- Primary/fallback train riêng; fallback giữ base-normalized weights và shared-model-per-condition
  architecture.
- HPO dùng deterministic representative folds; outer validation không dùng cho early stopping.
- Top candidates chạy mọi development folds và ba fixed seeds trước packaging.
- Direction primary/fallback được time-ordered cross-calibrate; không fit/evaluate calibrator trên
  cùng predictions.
- Fallback condition eligibility được freeze rồi retrain đúng một lần; post-retrain failure reject
  bundle thay vì lặp.
- Candidate gates so paired metrics với Phase 4 reference baseline và không che subgroup yếu.
- Locked OOS giữ `SEALED/NOT_EVALUATED` trong mọi Phase 5 path.
- Fusion deterministic/versioned, per horizon, anomaly-gated và không có order semantics.
- Candidate bundles dùng native models + canonical JSON, immutable checksums và replay lineage.
- Mỗi role bundle đóng gói immutable `ModelInputContract`; generated interface đủ để orchestrator
  tạo payload nhưng không chứa Historian/exchange transport internals.
- Global `market_v1` tier/profile chỉ là diagnostics; eligibility/routing dùng model-relative
  contract assessment.
- CPU là canonical path; optional GPU không trở thành runtime dependency.
- Mọi artifact chỉ mang `PRODUCTION_CANDIDATE`; không auto-promote trong Phase 5.
- Không có ranking/regime/CatBoost/ensemble/stacking/DL/full backtest/live routing/network path.
