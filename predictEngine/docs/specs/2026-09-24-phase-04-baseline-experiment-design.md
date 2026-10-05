# Thiết kế Phase 4 — Baseline và Experiment Lineage

**Trạng thái:** Đã self-review; chờ người dùng phê duyệt trước khi viết implementation plan.

**Phạm vi:** predictEngine Phase 4. Tài liệu này định nghĩa baseline research workflow,
walk-forward validation, anomaly baseline, experiment lineage và report contract. Phase 5 sở hữu
GBDT/calibration/production bundle; Phase 6 sở hữu locked OOS và full cost-aware backtest.

**Nguồn quyết định:**

- `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`
- `predictEngine/docs/plans/2026-09-21-phase-03-multi-horizon-labels-dataset-implementation.md`
- `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`
- `predictEngine/docs/specs/2026-09-29-phase-03-6-model-input-contract-research-design.md`
- `predictEngine/docs/research/phase-03-6-model-input-contracts/README.md`
- `prediction_system_design_vi.md`

**Quyết định chính:** Phase 4 xây một baseline platform input-driven có walk-forward validation,
sealed locked OOS, MLflow local lineage và report tái tạo được. Ba supervised task được benchmark
theo `task × horizon × model_role`; mỗi role candidate freeze một `ModelInputContract` trước khi
materialize population. Anomaly là gate riêng theo input contract và model role, không phải target
theo horizon.

Spec này chủ ý mở rộng roadmap Phase 4 bằng anomaly research baseline theo quyết định đã duyệt;
live anomaly gating vẫn thuộc Phase 7 và Risk/OMS policy vẫn thuộc Phase 10.

## 1. Mục tiêu

- Tạo các mốc naive và linear đủ mạnh để Phase 5 phải chứng minh lift thật sự.
- Dùng cùng immutable Phase 3 dataset, global time folds và cost assumptions cho mọi candidate.
- Đánh giá primary và fallback trên đúng population, không để simulated variants làm lệch sample
  weight.
- Chứng minh missing feature ngoài candidate contract không làm row rơi khỏi primary, còn
  contracted missing/stale input được route đúng population.
- Sinh out-of-fold/out-of-time predictions, metrics và artifacts có thể replay từ manifest.
- Phát hiện leakage, schema drift, insufficient support và experiment failure bằng stable reason,
  không âm thầm bỏ fold.
- Xây anomaly baseline gồm deterministic rules, robust statistics và Isolation Forest mà không
  nhập nhằng với feature-quality tier hoặc live routing.
- Tạo report đủ rõ để dùng làm evidence kỹ thuật/CV nhưng không diễn giải validation thành live
  profitability.

## 2. Ngoài phạm vi

- Không train LightGBM, XGBoost, CatBoost hoặc deep learning.
- Không hyperparameter optimization; chỉ chạy fixed, versioned baseline configurations.
- Không fit probability calibrator. Phase 4 chỉ xuất calibration diagnostics.
- Không tạo production model bundle, routing manifest hoặc deployment registry.
- Không chạy strategy backtest, position sizing, portfolio allocation, Sharpe, turnover hoặc
  drawdown simulation.
- Không mở hoặc tính metric trên locked OOS.
- Không tự gọi Historian, archive, exchange, broker hoặc network service.
- Không biến anomaly score thành order instruction hoặc tự cấp quyền trade.
- Không tạo prediction model cho `UNAVAILABLE` rows.

## 3. Invariants kế thừa từ Phase 2–3

- Dataset đầu vào là immutable Phase 3 artifact có manifest và checksum hợp lệ.
- Mỗi supervised dataset row thuộc một `base_example_id` và một feature variant.
- Mọi variants của cùng base example dùng chung strict target bundle và phải ở cùng temporal fold.
- Phase 3 global tier/profile và variant kind là diagnostics/lineage, không phải universal role
  selector.
- Mỗi supervised role candidate khai báo `ModelInputContract` trước khi đọc metrics hoặc materialize
  folds; contract xác định predictor columns, required inputs, freshness và fallback-supported
  degradation conditions.
- Primary population gồm observed rows pass primary contract của candidate.
- Fallback population gồm observed/simulated rows fail primary vì contracted degradation nhưng
  pass fallback contract của candidate.
- `UNAVAILABLE` không thuộc training/evaluation population của supervised model hay anomaly ML
  detector.
- Feature gap không được thay đổi label; outcome gap đã bị Phase 3 omit, không được Phase 4 tạo
  lại hoặc fill.
- Global `FULL/DEGRADED/MINIMAL` invariants của Phase 2 vẫn phải hợp lệ để audit, nhưng không
  override model-relative assessment.
- Source-quality columns là audit metadata, không tự động trở thành model features.
- Input observations đều là dữ liệu thật; augmentation chỉ ẩn/làm stale input và không tạo
  synthetic market value hoặc target.

### 3.1. Phase-3.6 design handoff và data-confirmation gate

Phase 3.6 là nghiên cứu thiết kế, có thể xong trước Phase 3.5 acceptance; proposal không
phải contract canonical hoặc evidence đủ dữ liệu. Phase 4 nhận actual dataset identity/
checksums từ Phase 3.5 và proposal IDs từ dossier rồi phải:

1. verify catalog/schema/config/source time policy còn khớp;
2. xác nhận joint selected-input eligibility, freshness và material-gap/segment support trên
   development-only partition; full-range coverage không tự là evidence an toàn;
3. review cả feature membership lẫn numeric rules trước predictive metrics, ghi accept/
   modify/reject và lý do theo từng candidate;
4. freeze exact canonical contract/preprocessing, persist proposal lineage và reviewer delta;
5. sau đó mới materialize populations/folds và train. Locked OOS vẫn sealed.

CORE14/CORE21 primary và ROBUST8 fallback là starting proposals của p36-r2, không buộc
Phase 4 nhận chúng hoặc mở mọi alternative. Persist proposal revision/ID, review decision,
exact ordered inputs/rules and reviewer delta; freeze implementation ID/version/config và
source time policy, không chỉ ghi market_v1. Xác minh candle-VWAP/export-gap implementation
trên revision dùng thật; không coi branch implementation đã merge main.
Feature/source V2 backlog không là prerequisite V1. Nếu fallback support chưa đủ thì ghi
thiếu support, không tạo simulated-gap canonical 3.5 output để ngụ ý acceptance; augmentation
nếu mở có config/version riêng và Phase-5 support gate vẫn áp dụng.

Trước predictive metrics, freeze paired role-processing manifests và intended V1 operating
envelope (required material-window-gap/bounded-delay classes; CORE21 thêm trade-input loss
nếu enabled). Fallback có thể dùng subset khác primary; không inherit primary fitted
transforms. Thiếu fallback population/support cho mandatory class là partial/pending,
không complete V1. Chọn profile/revise rules trước metrics; thay sau evidence cần protocol/
generation mới. Baseline keyed task×horizon×role×contract; khác profile phải report own
population và common eligible slice, không gán selection effect thành model lift.

## 4. Kiến trúc tổng thể

```text
Immutable Phase 3 Dataset + Manifest
                 │
                 ▼
        Dataset/Schema Guard
                 │
                 ├──────────────► Locked OOS Guard ──► SEALED
                 │
                 ▼
       Frozen ModelInputContract
                 │
                 ▼
      Model-relative Input Assessor
                 │
                 ▼
       Global Fold Manifest
                 │
       ┌─────────┴──────────┐
       │                    │
       ▼                    ▼
Supervised Views       Anomaly Views
PRIMARY/FALLBACK       PRIMARY/FALLBACK
       │                    │
       ▼                    ├─► Deterministic Rules
Fold-local Pipeline         ├─► Robust Statistics
+ Naive/Linear Models       └─► Isolation Forest
       │                    │
       └─────────┬──────────┘
                 ▼
        Fold Result + OOF Predictions
                 │
                 ▼
      Aggregate Metrics / Slice Reports
                 │
       ┌─────────┴──────────┐
       ▼                    ▼
  MLflow Local         JSON/Parquet/HTML
```

Phase 4 có năm boundary độc lập:

1. dataset guard chỉ xác nhận lineage/schema và không sửa artifact;
2. contract guard validate canonical `ModelInputContract` và mọi predictor có implementation;
3. model-relative assessor materialize role populations mà không sửa Phase 3 rows;
4. fold planner sở hữu temporal boundaries và locked-OOS exclusion;
5. trainers chỉ nhận train/validation rows đã materialize; tracker/reporter không đổi contract.

## 5. Experiment units và model topology

### 5.1. Supervised units

Một experiment unit được định danh bởi:

```text
dataset_id
× fold_manifest_id
× task
× horizon
× model_role
× model_input_contract_id
× baseline_config_id
```

Task trong Phase 4:

- `direction`
- `forward_return`
- `realized_risk`

Model role:

- `PRIMARY`
- `FALLBACK`

Model được pooled qua các instrument trong dataset. Instrument ID không phải predictor; metrics
vẫn được slice theo instrument. Horizon lấy từ Phase 3 manifest, không hard-code riêng 5m/15m/60m.

### 5.2. Anomaly units

Anomaly không có strict future target và không nhân theo task/horizon. Một anomaly experiment unit
được định danh bởi:

```text
dataset_id
× fold_manifest_id
× feature_set_version
× model_role
× model_input_contract_id
× anomaly_config_id
```

Hai distribution được train/evaluate tách biệt theo cùng frozen contract semantics:

- `PRIMARY`: rows pass primary input contract;
- `FALLBACK`: rows pass fallback input contract sau khi primary contract fail.

Không score fallback rows bằng primary Isolation Forest để tránh biến missingness hợp lệ thành OOD
giả. Không tạo anomaly detector cho `UNAVAILABLE`.

Phase 3 dataset là long-format theo horizon nên cùng feature variant có thể xuất hiện nhiều lần.
Anomaly view phải deduplicate theo
`exchange × market_type × symbol × decision_time × feature_variant_id`, không theo
`base_example_id` vì ID đó chứa horizon. Các bản sao giữa horizons phải có feature vector và
quality metadata giống hệt nhau; khác nhau trả `ANOMALY_VIEW_HORIZON_MISMATCH`. Mỗi unique feature
variant chỉ được fit/score đúng một lần trong một fold.

Sau dedup, fallback anomaly sample weights được normalize theo
`exchange × market_type × symbol × decision_time`: tổng weight của mọi eligible unique variants
tại cùng decision point bằng `1.0`.

## 6. Population selection và sample weighting

Mỗi `task × horizon × role` baseline config tham chiếu một canonical `ModelInputContract`.
Primary/fallback experiment pair vì vậy có hai role-specific contracts. Contract content được hash
thành `model_input_contract_id` và tối thiểu chứa:

- contract schema/version và feature implementation version;
- ordered predictor columns;
- required value/mask/age/coverage inputs;
- primary completeness/freshness rules;
- fallback-supported missing/stale conditions;
- stable reason codes cho unsupported input.
- paired primary contract reference, intended mandatory degradation classes, role-specific
  feature/projection/preprocessing manifest ID/config and fitted-state ownership.

Contract chỉ mô tả model input. Nó không chứa Historian endpoint, table, cursor, retry hoặc
exchange connection semantics. Phase 4 không có global fixed map buộc mọi candidate dùng cùng
feature list; feature chưa có implementation làm contract fail trước training.

### 6.1. Primary view

Primary view giữ row thỏa tất cả điều kiện:

- row là observation tự nhiên, không phải simulated variant được tạo riêng để augmentation;
- mọi input primary contract yêu cầu có type/shape hợp lệ;
- contracted masks/ages/coverage đạt primary policy;
- feature-set/label-set/horizon khớp experiment config.

Global `quality_tier/gap_profile` không được dùng để loại row nếu gap chỉ nằm ở feature candidate
không dùng. Contract/schema violation trả `MODEL_INPUT_CONTRACT_VIOLATION`; expected contracted
degradation chỉ làm row không eligible cho primary và tiếp tục được xét cho fallback.

### 6.2. Fallback view

Fallback view giữ row thỏa tất cả điều kiện:

- primary contract fail vì một missing/stale/partial condition trên contracted inputs;
- fallback contract support đúng condition đó;
- row giữ valid price/time anchor và không `UNAVAILABLE`;
- natural/simulated lineage hợp lệ; simulated variant chỉ ẩn/làm stale observation có thật và
  không sửa market value/outcome.

`market_v1` có thể dùng vocabulary khởi đầu:

- `missing_trade_activity`
- `missing_funding`
- `missing_open_interest`
- `missing_market_context`
- `partial_core_window`
- `multi_family_gap`

Đây không phải global allowlist. Candidate/model version được phép khai báo condition ID mới khi
có implementation, tests và contract version tương ứng. Tên `candidate` chỉ có nghĩa là được
nghiên cứu; Phase 4 không ghi condition vào production routing manifest hoặc tuyên bố đã support
live.

### 6.3. Base-normalized weighting

`base_example_id` của Phase 3 đã chứa horizon. Với mỗi `base_example_id` trong fallback view:

```text
sum(sample_weight của mọi eligible variants) = 1.0
```

Nếu base có `k` eligible variants thì mỗi variant mặc định nhận `1/k`. Natural và simulated rows
không có hệ số ưu tiên riêng trong Phase 4. Trainer và metrics phải dùng cùng base-normalized
weights; report đồng thời giữ unweighted count để người đọc thấy support thật.

Mỗi primary row có sample weight `1.0`.

Natural, simulated và combined fallback populations luôn được report riêng. Global Phase 2
tier/profile cũng được report như diagnostics nhưng không thay model-relative role/condition.
Phase 9 mới có quyền dùng live gap distribution để đề xuất weighting policy khác.

## 7. Temporal validation và locked OOS

### 7.1. Walk-forward config

Fold generation dùng một versioned config có ít nhất:

- `mode=expanding` trong canonical Phase 4 run;
- `minimum_train_span` là duration dương bắt buộc;
- `validation_span` là duration dương bắt buộc;
- `step_span` là duration dương bắt buộc;
- `minimum_evaluable_folds=8`;
- `locked_oos_start` là UTC timestamp bắt buộc;
- `minimum_train_rows`, `minimum_eval_rows` và `minimum_slice_rows` là positive integers bắt buộc;
- canonical `CostModelConfig` snapshot với `round_trip_cost_bps`, `safety_margin_bps` và version;
- purge/gap/embargo lấy từ Phase 3 effective lookahead, không nhập tay giá trị ngắn hơn.

Phase 4 không hard-code calendar spans vì chúng phụ thuộc dataset history. Canonical experiment
config phải ghi explicit values; thiếu một duration hoặc locked boundary là config error.
Cost snapshot trong experiment config phải hash đúng `cost_config_sha256` của Phase 3 manifest;
khác hash trả `DATASET_MANIFEST_MISMATCH`. Phase 4 không suy ra execution cost từ combined
direction threshold vì threshold còn chứa safety margin.

### 7.2. Fold generation policy

- Dùng global UTC boundaries cho mọi instrument, task, role và model.
- Primary và fallback dùng cùng fold manifest rồi mới lọc population riêng.
- Tạo mọi eligible expanding fold trước `locked_oos_start`; không giới hạn fold count trong core
  planner.
- Mục tiêu report thực tế là 12–24 evaluable folds khi history cho phép; đây là guidance, không
  phải hard cap.
- Không tạo thêm overlapping folds chỉ để tăng số lượng nếu `step_span` không tiến đúng config.
- Mọi variants của cùng base example phải resolve về đúng một fold.
- Label end của train/validation row cuối cùng phải nằm trước boundary tiếp theo; validation cuối
  cùng không được có outcome window chạm vào `locked_oos_start`.

### 7.3. Fold support

Mỗi fold ghi count theo task/class/role/tier/profile/variant-kind/instrument. Fold không đủ điều
kiện không bị bỏ im lặng:

- train direction có dưới hai class: `INSUFFICIENT_TRAIN_SUPPORT`;
- validation không đủ target/class để tính metric: `INSUFFICIENT_EVAL_SUPPORT`;
- thiếu candidate profile chỉ làm metric slice của profile đó `INSUFFICIENT_SUPPORT`, không tạo
  số giả;
- base example xuất hiện ở nhiều assignment: `FOLD_LEAKAGE_DETECTED` và fail toàn run.

Run canonical không đạt `minimum_evaluable_folds` cho một experiment unit không được công bố là
baseline hợp lệ.

### 7.4. Locked OOS policy

Phase 3 manifest chỉ checksum toàn dataset, chưa có locked-partition checksum. Khi khởi tạo
experiment, một `LockedOosSealer` được phép đọc partition một lần để tạo seal gồm:

- locked-OOS start/end boundary;
- source dataset ID/checksum;
- locked row count;
- content checksum của locked logical rows;
- trạng thái `SEALED/NOT_EVALUATED`.

Sealer không trả row/target ra ngoài và không tính metric. Sau khi seal được tạo, dataset reader
phải chặn việc materialize locked rows cho trainer/evaluator/reporter. Mọi attempt trả
`LOCKED_OOS_ACCESS_DENIED`. Phase 6 mới được phép mở partition này sau khi model family,
preprocessing, metrics và decision policy đã khóa.

## 8. Model matrix và preprocessing

### 8.1. Predictor columns

Ordered predictor columns lấy trực tiếp từ frozen `ModelInputContract`, không phải mọi column hợp
lệ trong dataset. Contract có thể chọn bất kỳ subset đã implement và thêm version mới về sau.

Được phép dùng:

- `f__*`: feature values;
- `m__*`: missing masks;
- `a__*`: feature ages;
- `c__*`: feature coverage;
- `fc__*`: family coverage.

Không được dùng:

- `sq__*` source-quality audit columns;
- `quality_tier` và `gap_profile`;
- instrument ID;
- base/variant/scenario IDs;
- dataset/config/code lineage;
- target, execution price hoặc label timestamps.

Tier/profile/variant/instrument vẫn được giữ trong evaluation metadata. Việc không dùng
`quality_tier`/`gap_profile` làm predictor buộc fallback học từ masks/ages/coverage thật thay vì
học shortcut từ tên scenario. Mỗi predictor phải resolve được trong Phase 3 schema; unknown hoặc
unimplemented predictor fail `MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE` trước fold planning.

### 8.2. Fold-local preprocessing

- Median imputer chỉ fit trên training rows của fold.
- Không để imputer tự sinh missing indicator thứ hai; `m__*` đã là contract chính thức.
- Continuous value/age/coverage columns được standardize bằng training-fold statistics.
- Boolean masks giữ dạng `0/1`, không scale.
- Column toàn missing hoặc constant trong training fold bị drop bằng deterministic transformer;
  danh sách drop được lưu trong fold artifact.
- Validation dùng nguyên fitted preprocessing artifact của train; không refit.
- Ordered input columns và output columns sau preprocessing phải được persist/checksum.

Mọi preprocessing và estimator nằm trong cùng sklearn Pipeline artifact để ngăn caller chạy sai
thứ tự khi replay.

Fit/persist preprocessing riêng theo task/horizon/role; fallback nhận ordered inputs từ
fallback contract, không copy primary projection/scaler/imputer. Pure feature builders và
fold boundaries có thể dùng chung. Preserve source masks/age/coverage through numerical
imputation; no imputed value becomes an observed market record. Structural guards must
reject nonfinite/negative known ages, invalid/null masks and nonfinite/out-of-range coverage
before eligibility; unknown age only permitted for missing observations by explicit rule.

## 9. Supervised baseline suite

### 9.1. Direction

Naive baselines:

- `AlwaysFlat`: luôn dự đoán `FLAT`;
- `TrainPrior`: probability bằng empirical class distribution của training fold.

Trainable baseline:

- multinomial Logistic Regression với fixed versioned config;
- canonical run dùng unweighted loss;
- `class_weight=balanced` chỉ là diagnostic child run và không tự động thay canonical baseline.

Probability output phải luôn có ordered classes `DOWN`, `FLAT`, `UP`. Fold thiếu class không được
đổi class order hoặc tạo probability giả.

Thứ tự trên là `DIRECTION_CLASS_ORDER` riêng của Phase 4, không phụ thuộc thứ tự khai báo enum
Phase 3 (`UP`, `FLAT`, `DOWN`) hoặc `estimator.classes_`. Adapter luôn remap probability về
canonical order trước khi persist/evaluate.

`TrainPrior` dùng Laplace smoothing `alpha=1.0` trên đủ ba canonical classes để không tạo xác suất
zero. `AlwaysFlat` xuất `(0.0, 1.0, 0.0)`; evaluator clip probability vào
`[1e-15, 1 - 1e-15]` rồi renormalize trước khi tính log-loss. Naive baselines vẫn có thể chạy khi
train chỉ có một class; Logistic Regression trả `INSUFFICIENT_TRAIN_SUPPORT` nếu có dưới hai
observed classes.

Canonical Logistic config:

- `C=1.0`;
- `fit_intercept=true`;
- `class_weight=null`;
- `maximum_iterations=2000`;
- `tolerance=1e-6`;
- `random_seed=42`;
- solver phải hỗ trợ multinomial loss và được khóa theo pinned scikit-learn version trong
  implementation plan.

Balanced diagnostic chỉ đổi `class_weight=balanced`; mọi field khác giữ nguyên.

### 9.2. Forward return

Naive baselines:

- `ZeroReturn`: prediction bằng `0.0`;
- `TrainMedianReturn`: median target của training fold.

Trainable baselines:

- Ridge;
- Elastic Net.

Canonical configs:

- Ridge: `alpha=1.0`, `fit_intercept=true`, `tolerance=1e-6`, deterministic solver;
- Elastic Net: `alpha=0.0001`, `l1_ratio=0.5`, `fit_intercept=true`,
  `maximum_iterations=5000`, `tolerance=1e-6`, `selection=cyclic`, `random_seed=42`.

Model output không bị cost-adjust trong trainer. Cost-aware interpretation chỉ nằm trong metrics
và report.

### 9.3. Realized risk

Naive baselines:

- `TrainMedianRisk`;
- `RiskPersistence`, dùng feature point-in-time được map explicit theo horizon trong config.

**Phase-3.6 review correction (2026-10-04):** Current `market_v1` `vol_h` là population
stdev của past close returns, không phải sqrt(sum squares) trên h VWAP returns như target.
Exact RiskPersistence được ghi `DEFERRED` trong default V1 suite cho đến khi có valid
implemented mapping/proxy. Default V1 vẫn chạy TrainMedianRisk và trainable risk baselines;
report phải liệt kê deferred comparator/lý do, không giả báo đủ suite hoặc gọi median là
persistence. Experiment config phải khai báo comparator enabled/deferred rõ ràng; nếu
người dùng enable RiskPersistence thì mapping/unit validation dưới đây vẫn bắt buộc.
PE-V2-01 là proposal future trailing-risk feature, không tự động added vào schema V1.

Trainer không được tự đoán feature name cho persistence baseline. Thiếu mapping hoặc mapped column
không tồn tại trả `RISK_PERSISTENCE_FEATURE_INVALID`.

`RiskPersistence` dùng giá trị của mapped feature sau fold-local imputation. Experiment config
phải xác nhận feature đó cùng đơn vị với target realized risk; không có fallback âm thầm sang
train median.

Trainable baselines:

- Ridge;
- Elastic Net.

Risk Ridge/Elastic Net dùng cùng canonical configs với forward-return baselines.

Raw regression output luôn được persist. Prediction dùng cho risk metrics là:

```text
evaluated_risk = max(0.0, raw_prediction)
```

Report phải có negative-prediction rate và clip rate. Post-processing policy có version riêng.

### 9.4. Fixed configuration policy

Mỗi estimator chỉ có một canonical fixed config và tối đa một diagnostic config đã khai báo trước.
Không grid search, random search, Bayesian optimization hoặc chọn config bằng locked OOS. Thay
config tạo `baseline_config_id` mới và child run mới.

Naive và canonical trainable configs được tham gia reference-baseline selection. Diagnostic
balanced Logistic bị loại khỏi selection trừ khi một spec version sau thay đổi policy này.

## 10. Anomaly baseline

### 10.1. Vai trò

Anomaly layer trả research evidence về độ tin cậy của input/market state:

```text
anomaly_score
anomaly_state = NORMAL | SUSPICIOUS | UNSAFE
anomaly_reasons
detector_version
```

Phase 4 không nối state này vào live router. Data-health và Risk/OMS policy chỉ được tích hợp ở
Phase 7/10 sau khi có validation/shadow evidence.

### 10.2. Deterministic rules

Rules bao phủ tối thiểu:

- invalid/non-finite observed values;
- stale hoặc thiếu current anchor;
- coverage ngoài contract;
- age vượt configured research threshold;
- impossible candle/price-volume relationship nếu các cột tương ứng có mặt;
- schema/mask/source-quality contradiction.

Rule vi phạm hard data contract trả `UNSAFE` và stable reasons. Rule không được sửa feature value.

### 10.3. Robust statistics

Training fold fit robust center/scale cho eligible continuous columns. Validation report:

- maximum absolute robust z-score;
- số cột vượt warning threshold;
- số cột vượt unsafe threshold;
- top contributing feature names.

Thresholds nằm trong versioned anomaly config và chỉ được fit/derive từ training fold.
Warning/unsafe robust-z thresholds là explicit required config values, không có hidden default.

### 10.4. Isolation Forest

- Train một detector cho model-relative PRIMARY view và một detector cho FALLBACK view.
- Dùng fold-local eligible feature matrix và cùng metadata exclusion policy ở mục 8.
- Fallback detector phải honor base-normalized weights hoặc một deterministic weighted-sampling
  equivalent được ghi trong config/artifact.
- Score direction được normalize để giá trị lớn hơn luôn nghĩa là bất thường hơn.
- State thresholds được derive/fix từ training score distribution; không tune bằng locked OOS.
- Detector không được chạy trên `UNAVAILABLE` rows.

Canonical Isolation Forest config:

- `n_estimators=200`;
- `max_samples=min(4096, training_row_count)`;
- `max_features=1.0`;
- `bootstrap=false`;
- `contamination=auto` vì state threshold được quản lý ngoài estimator;
- `random_seed=42`;
- `n_jobs=1` cho canonical reproducibility run.

State precedence:

1. hard deterministic-rule violation luôn tạo `UNSAFE`;
2. nếu không có hard violation, anomaly score/robust statistic vượt unsafe threshold tạo `UNSAFE`;
3. vượt warning threshold tạo `SUSPICIOUS`;
4. còn lại là `NORMAL`.

Mọi threshold và score normalization nằm trong `anomaly_config_id`.

### 10.5. Corruption benchmark

Phase 4 tạo evaluation-only copies trong memory; không sửa/publish lại Phase 3 artifact. Stable
corruption scenarios gồm:

- `bad_tick_scale_jump`;
- `stale_anchor_age`;
- `coverage_collapse`;
- `single_family_extreme`;
- `multi_family_extreme`.

Corruptions không được tham gia training. Report tách:

- false-positive rate trên clean validation rows;
- detection rate theo corruption scenario;
- score distribution/stability qua folds;
- alert rate theo role/tier/profile/instrument.

Không có ground-truth anomaly label thật thì report không được gọi các số trên là real-market
precision/recall.

## 11. Metrics và baseline selection

### 11.1. Primary metrics

- Direction: weighted multiclass log-loss, nhỏ hơn tốt hơn.
- Forward return: weighted MAE, nhỏ hơn tốt hơn.
- Realized risk: weighted MAE trên non-negative evaluated prediction, nhỏ hơn tốt hơn.

### 11.2. Secondary metrics

Direction:

- macro-F1;
- balanced accuracy;
- multiclass Brier score;
- one-vs-rest PR-AUC khi class support hợp lệ;
- confusion matrix và per-class support.

Forward return:

- RMSE;
- median absolute error;
- Spearman correlation;
- realized return theo prediction bucket.

Realized risk:

- RMSE;
- Spearman correlation;
- underprediction rate;
- top-risk recall;
- negative/clip rate.

Anomaly:

- clean false-positive rate;
- corruption detection rate;
- score quantiles và fold stability;
- alert rate theo slice.

Các metric hỗ trợ sample weights phải dùng base-normalized weights. Weighted Spearman được định
nghĩa là Pearson correlation giữa hai rank vectors với sample weights; weighted median absolute
error dùng weighted median của absolute errors. Confusion/reliability tables ghi cả weighted
counts và raw variant counts. Không gọi implementation unweighted bằng tên metric weighted.

### 11.3. Calibration diagnostics

Direction report có:

- Brier score;
- reliability table/plot;
- expected calibration error;
- predicted probability distribution.

Phase 4 không fit Platt, isotonic hoặc temperature calibrator. Phase 5 dùng OOF predictions từ
Phase 4 để thiết kế calibration artifact riêng.

### 11.4. Minimal cost-aware diagnostics

Dù hệ thống dùng cá nhân, report vẫn giữ:

- conditional realized return theo predicted class/bucket;
- hit rate ngoài direction cost threshold;
- prediction coverage;
- kết quả gross và sau `research_cost_v1` assumption.

Với direction diagnostic, predicted action được map `UP=+1`, `DOWN=-1`, `FLAT=0`:

```text
gross_signed_return = action * target_forward_return
net_signed_return = gross_signed_return
                    - round_trip_cost_return * indicator(action != 0)
```

Safety margin chỉ dùng tạo direction label, không bị trừ lần hai như execution cost. Return/risk
bucket reports chỉ trình bày conditional outcomes; chúng không giả lập position nếu chưa có
explicit action policy.

Các số này là diagnostic trên labeled examples, không phải trading strategy PnL. Report phải ghi
rõ research cost chưa phải execution evidence production.

### 11.5. Slice policy

Mọi metric ghi `n`, weighted support và evaluable fold count theo:

- task;
- horizon;
- model role;
- model input contract và model-relative degradation condition;
- quality tier;
- gap profile;
- natural/simulated/combined;
- instrument.

Group ít sample vẫn hiện count nhưng metric không ổn định được đánh dấu `INSUFFICIENT_SUPPORT`.
Aggregate metric không được dùng để tuyên bố một gap profile đạt yêu cầu nếu slice của profile đó
không đủ support hoặc suy giảm nghiêm trọng.

### 11.6. Reference baseline selection

Trong từng `task × horizon × role × model_input_contract_id`:

1. xếp theo median validation primary metric;
2. tie-break bằng worst-fold primary metric;
3. tie-break tiếp bằng fold dispersion thấp hơn;
4. không trộn nhiều task thành một global score.

Kết quả chỉ là `reference_baseline`, không phải production champion/promotion.

## 12. Point-in-time market buckets

Phase 4 chưa tạo formal regime target/model. Report có thể chia volatility/liquidity buckets khi:

- bucket input chỉ dùng point-in-time feature;
- thresholds fit từ training fold;
- validation dùng frozen thresholds;
- bucket không được derive từ future return/risk outcome.

Formal regime modeling và richer features thuộc Phase 5 hoặc `market_v2` backlog.

## 13. MLflow lineage

Phase 4 dùng MLflow local file backend; không triển khai remote tracking server, registry hoặc
serving.

Run hierarchy:

```text
parent run: dataset + experiment config
└── model/anomaly unit run
    └── fold child runs
```

Parent run lưu:

- dataset/manifest ID và checksums;
- experiment/fold/anomaly config IDs và canonical `model_input_contract_id`/checksum;
- feature/label/cost/scenario-set versions;
- code revision, dirty-worktree flag và patch hash;
- environment/lock checksum;
- aggregate metrics và report artifacts;
- locked-OOS state `SEALED/NOT_EVALUATED`.

Unit/fold runs lưu:

- task/horizon/role/model hoặc feature-set/role/anomaly detector;
- model-relative eligibility/condition counts cùng global tier/profile diagnostics;
- fold boundaries và support counts;
- fitted preprocessing/model artifact;
- ordered input/output columns và dropped columns;
- metrics, stable status/reason và timing/resource summary;
- validation/OOF predictions.

Research run được phép chạy trên dirty worktree nhưng phải log `git_dirty=true` và patch hash.
Run dùng làm canonical CV/reproduction evidence phải có clean revision.

## 14. Immutable output artifacts

Ngoài MLflow, một completed experiment xuất:

- JSON experiment manifest;
- global fold manifest;
- OOF predictions Parquet;
- fold/aggregate metrics JSON;
- Markdown hoặc HTML benchmark report;
- fold timeline;
- confusion/reliability plots;
- coefficient/feature-weight report;
- tier/profile/variant/instrument breakdown;
- anomaly corruption benchmark report.

Artifact directory dùng content-derived experiment ID và không overwrite. Notebook có thể đọc
artifacts để khám phá nhưng không phải source of truth và không chứa logic canonical.

## 15. Entrypoint và runtime boundary

Phase 4 có một input-driven baseline command nhận:

- Phase 3 dataset manifest path;
- Phase 4 experiment config path, trong đó có verified cost snapshot, fold/support thresholds,
  explicit enabled/deferred comparator list (risk-persistence mapping nếu enabled), anomaly
  thresholds và canonical `ModelInputContract` references;
- local output/MLflow root.

Command không tự discover/download data và không gọi network. Cùng dataset/config/code/environment
phải tạo cùng fold manifest, experiment identity và logically equivalent metrics/artifacts.

CPU là execution target canonical. RTX 4050 không được dùng cho Logistic/Ridge/Elastic Net hoặc
Isolation Forest trong Phase 4 vì không tạo đủ giá trị để bù environment/lineage complexity.

## 16. Stable failure contract

Run/fold status dùng machine-readable reasons tối thiểu:

- `DATASET_MANIFEST_MISMATCH`
- `DATASET_CHECKSUM_MISMATCH`
- `UNSUPPORTED_DATASET_SCHEMA`
- `FEATURE_SCHEMA_MISMATCH`
- `MODEL_INPUT_CONTRACT_INVALID`
- `MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE`
- `MODEL_INPUT_CONTRACT_VIOLATION`
- `PRIMARY_POPULATION_CONTRACT_VIOLATION`
- `FALLBACK_POPULATION_CONTRACT_VIOLATION`
- `FOLD_LEAKAGE_DETECTED`
- `LOCKED_OOS_ACCESS_DENIED`
- `INSUFFICIENT_TRAIN_SUPPORT`
- `INSUFFICIENT_EVAL_SUPPORT`
- `INSUFFICIENT_FOLD_COUNT`
- `RISK_PERSISTENCE_FEATURE_INVALID`
- `MODEL_FIT_FAILED`
- `ANOMALY_BENCHMARK_INVALID`
- `ANOMALY_VIEW_HORIZON_MISMATCH`
- `ARTIFACT_ALREADY_EXISTS`

Expected insufficient-support result không crash toàn parent run; nó được persist và aggregate
report phải nêu rõ unit nào không evaluable. Contract/leakage/checksum/locked-OOS violation fail
toàn run.

## 17. Verification strategy

### 17.1. Contract tests

- dataset/config/schema/version mismatch fail trước training;
- supplied cost snapshot phải match `cost_config_sha256`;
- predictor selector không cho metadata/target/source-quality lọt vào matrix;
- contract canonicalization tạo stable ID và reject unknown/unimplemented predictors;
- primary/fallback selectors enforce model-relative population;
- missing feature ngoài contract không làm observed row rơi khỏi primary;
- contracted missing/stale input chỉ vào fallback khi fallback contract support;
- fallback weights của mỗi base sum bằng `1.0`.
- anomaly view deduplicate horizon copies và reject feature mismatch.

### 17.2. Temporal/leakage tests

- global boundaries giống nhau cho mọi instrument/role;
- variants cùng base không vượt fold;
- purge/gap/embargo không ngắn hơn effective lookahead;
- imputer/scaler/bucket thresholds chỉ fit train;
- locked OOS không thể materialize trong Phase 4.

### 17.3. Baseline tests

- naive predictions đúng deterministic definition;
- probability class order/remapping, Laplace smoothing và clipping ổn định;
- risk raw/evaluated predictions và clip rate đúng;
- risk-persistence mapping sai column/unit bị reject;
- fold thiếu class/support tạo stable status, không skip.

### 17.4. Anomaly tests

- hard-invalid input bị deterministic rules đánh `UNSAFE`;
- PRIMARY và FALLBACK detectors không dùng nhầm model-relative population;
- corruption scenarios không lọt vào training;
- score direction/state threshold deterministic;
- `UNAVAILABLE` không được đưa vào anomaly ML detector.

### 17.5. Lineage/replay tests

- cùng inputs tạo cùng experiment/fold IDs;
- config/dataset/code checksum thay đổi tạo experiment ID khác;
- OOF rows map đúng base/variant/fold;
- artifact cũ không bị overwrite;
- MLflow run và immutable report manifest cross-reference cùng IDs/checksums.

## 18. Phase boundary và handoff

Phase 4 bàn giao cho Phase 5:

- immutable OOF predictions;
- reference baseline theo từng `task × horizon × role`;
- frozen candidate `ModelInputContract` IDs/documents và population-assessment evidence;
- paired role processing specifications, proposal/review lineage và predeclared mandatory
  operating classes/support gates; partial fallback units remain explicitly pending;
- fold manifest và preprocessing contracts;
- calibration diagnostics;
- anomaly baseline evidence;
- full dataset/experiment/model lineage.

Phase 5 phải dùng cùng folds/dataset/cost assumptions khi benchmark GBDT và chỉ được fit
calibration bằng out-of-time/OOF predictions. Phase 6 mới mở locked OOS, chạy full cost-aware
backtest và so sánh primary-under-contracted-degradation/fallback/no-prediction.

## 19. Backlog sau Phase 4

- Phân tích shadow reasons tạo `UNAVAILABLE`; nếu threshold quá bảo thủ thì sửa feature-quality
  policy, không tạo model đoán khi thiếu valid price/time anchor.
- Điều chỉnh natural/simulated weighting bằng live gap distribution ở Phase 9.
- Formal market-regime target/model và `market_v2` feature engineering.
- Labeled real-market anomaly corpus nếu muốn tuyên bố precision/recall thật.
- GPU/DL experiments chỉ sau khi classical models plateau và có OOS net-of-cost evidence.

## 20. Acceptance criteria

- Một local command tái tạo baseline experiment từ immutable Phase 3 dataset manifest và explicit
  experiment config.
- Mỗi candidate freeze một extensible/versioned `ModelInputContract` trước population/fold
  materialization; không có global fixed feature map.
- Primary/fallback views và base-normalized weights đúng model-relative contract.
- Missing global feature candidate không dùng không kích hoạt fallback; contracted degradation
  không bị chạy primary.
- Anomaly view không nhân sample theo horizon và dùng decision-point-normalized fallback weights.
- Direction/return/risk naive và linear baselines chạy trên global expanding walk-forward folds.
- Rules/robust-statistics/PRIMARY-FALLBACK Isolation Forest anomaly baselines có corruption
  benchmark và lineage riêng.
- Tối thiểu tám evaluable folds cho mỗi canonical experiment unit hoặc unit bị đánh
  `INSUFFICIENT_FOLD_COUNT`.
- Locked OOS giữ `SEALED/NOT_EVALUATED` và mọi read attempt bị chặn.
- Metrics/report tách task, horizon, role, model-relative condition, global tier/profile, variant
  kind và instrument; không che insufficient support.
- Minimal cost-aware diagnostics tồn tại nhưng không bị trình bày như strategy PnL.
- MLflow local và immutable artifacts giữ đủ dataset/config/code/environment lineage để replay.
- Không có HPO, fitted calibration, GBDT, full backtest, live routing hoặc Historian/network path
  trong Phase 4.
