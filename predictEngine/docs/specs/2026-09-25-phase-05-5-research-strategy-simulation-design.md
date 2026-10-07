# Thiết kế Phase 5.5 — Research Strategy và Execution Simulation

**Trạng thái:** Đề xuất để review; chưa phải implementation plan.

**Phạm vi:** predictEngine Phase 5.5. Tài liệu này khóa cách chuyển output của Phase 5 thành
research position, cách replay position/PnL/cost/funding và cách chọn một policy trên development
OOF trước khi Phase 6 mở locked OOS. Đây không phải production Portfolio, Risk hoặc OMS.

**Nguồn quyết định:**

- `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`
- `predictEngine/docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md`
- `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`
- `predictEngine/docs/plans/2026-09-21-phase-03-multi-horizon-labels-dataset-implementation.md`
- `prediction_system_design_vi.md`

**Quyết định chính:** Phase 5.5 tạo một `StrategyPolicyManifest` bất biến cho mỗi horizon bằng
development OOF evidence, rồi cung cấp hai lớp đánh giá dùng chung accounting contract:
fixed-horizon event study và stateful event-driven replay. Policy chỉ tạo normalized research
position; không tạo order, không giữ broker credential và không gọi exchange/Historian.

**Phase-3.6 r2 amendment (2026-10-04):** nhận paired primary/fallback processing/model
pipelines theo [design](../research/phase-03-6-model-input-contracts/dual-pipeline-design.md).
Primary-only development replay có thể dùng cho diagnostics nhưng không hoàn thiện
Phase-5.5 evidence cho full gap-resilient V1; phải replay cả roles và role transitions.

## 1. Lý do cần Phase 5.5

Phase 6 chỉ có ý nghĩa nếu signal-to-position policy đã được khóa trước khi locked OOS được mở.
Nếu threshold, holding rule, cost hoặc `NO_PREDICTION` semantics được thay sau khi xem OOS thì
locked test trở thành development data và kết quả dễ bị backtest overfitting.

Phase 5.5 tách ba khái niệm:

```text
prediction/fused score
        ↓
research target position policy
        ↓
deterministic execution/accounting simulator
        ↓
Phase 6 locked-OOS evaluation
```

## 2. Mục tiêu

- Khóa deterministic mapping từ per-horizon `fused_score` sang normalized target position.
- Định nghĩa position lifecycle, entry/exit/rebalance và maximum holding time.
- Mô phỏng fee/spread/slippage proxy, turnover và perpetual funding mà không giả làm execution
  evidence production.
- Định nghĩa `NO_PREDICTION`, anomaly gate và model/artifact failure trong một stateful path.
- Tách exact-horizon event study khỏi strategy-path PnL để overlapping labels không bị cộng như
  các giao dịch độc lập.
- Chọn policy từ finite predeclared candidates bằng development OOF predictions, không dùng locked
  OOS.
- Đóng gói policy, simulator/accounting versions, checksums và development evidence thành artifact
  bất biến để Phase 6 chỉ replay, không được tune.

## 3. Ngoài phạm vi

- Không mở, materialize hoặc tính metric trên locked OOS.
- Không gửi order, gọi broker/exchange, giữ API key hoặc implement live reconciliation.
- Không implement production Portfolio/Risk/OMS, margin engine, liquidation engine hoặc exchange
  matching engine.
- Không dùng leverage, borrowed capital, Kelly sizing, mean-variance optimizer hoặc dynamic
  portfolio optimization trong canonical path.
- Không combine nhiều horizon thành một portfolio production-like.
- Không model market impact/capacity khi chưa có order size và order-book evidence.
- Không auto-promote model/policy và không gọi backtest result là live profitability evidence.
- Không sửa Phase 5 fusion weights hoặc dùng strategy metrics để retrain Phase 5 model.

## 4. Input-artifact boundary

Phase 5.5 chỉ đọc immutable Phase 3 dataset, Phase 5 prediction/bundle artifacts và opaque upstream
snapshot/artifact references đã được bàn giao. predictEngine không sở hữu và không mô tả cách
Historian/archive được kết nối, query, phân trang, retry hoặc materialize; external orchestrator xử
lý transport theo generated `ModelInputContract` interface của bundle.

Boundary bắt buộc:

```text
external orchestrator + upstream data services
                    │
        contract-compliant immutable inputs
                    ▼
 Phase 3 dataset + Phase 5 model/prediction artifacts
                    │
                    ▼
             Phase 5.5 simulator
```

Lineage trong predictEngine chỉ giữ opaque snapshot/artifact ID, schema version, checksum và event
time range đủ để replay. Không lưu Historian URL, table/query, cursor, retry policy, archive path
convention hoặc exchange connection details vào strategy-policy contract.

## 5. Kiến trúc tổng thể

```text
Phase 5 Development OOF Task Predictions
                    │
                    ▼
          Per-horizon Fusion Replay
                    │
         ┌──────────┴──────────┐
         ▼                     ▼
 Fixed-horizon Event Study   Policy Candidate Grid
                               │
                               ▼
                    Stateful Replay Simulator
                               │
                               ▼
                    Development-fold Metrics
                               │
                               ▼
                Deterministic Policy Selection
                               │
                               ▼
                 Immutable StrategyPolicyManifest
                               │
                               ▼
                   Phase 6 Locked-OOS Replay
```

Các component boundary:

1. `PredictionReplaySource` chỉ đọc typed Phase 5 development OOF outputs;
2. `SignalPolicy` chỉ map score/status sang target-position intent;
3. `PositionLedger` sở hữu position lifecycle và fixed-universe weights;
4. `ExecutionAccounting` sở hữu fill proxy, turnover, cost, funding và PnL;
5. `EventStudy` đánh giá đúng entry/exit/horizon nhưng không gọi result là portfolio PnL;
6. `PathSimulator` replay tuần tự và không biết model internals;
7. `PolicySelector` chỉ dùng development-fold metrics;
8. `PolicyBundleWriter` đóng gói policy đã freeze cho Phase 6.

## 6. Input contracts và experiment identity

### 6.1. Required inputs

- immutable Phase 3 dataset manifest và strict outcome rows;
- Phase 4 fold/cost/reference-baseline manifests;
- Phase 5 selected `HorizonPredictionBundle` references;
- primary/fallback `ModelInputContract` IDs/checksums và generated-interface references;
- primary/fallback processing manifest/transform/calibration references và frozen intended
  mandatory degradation classes; reject swapped/incompatible role processing artifacts;
- raw/calibrated development OOF predictions và fused scores;
- instrument metadata tối thiểu: market type, symbol và configured universe membership;
- optional point-in-time funding events cho perpetual instruments;
- explicit Phase 5.5 simulation/policy-selection config.

Locked OOS state phải là `SEALED/NOT_EVALUATED`. Bất kỳ Phase 5.5 reader nào materialize locked
rows phải trả `LOCKED_OOS_ACCESS_DENIED`.

### 6.2. Policy experiment identity

```text
dataset_id
× fold_manifest_id
× horizon_bundle_id
× horizon
× policy_candidate_set_version
× execution_accounting_version
× cost_scenario_version
× simulator_version
```

Changing threshold grid, cadence, maximum holding, market-mode mapping, cost calculation, funding
semantics hoặc universe weights tạo identity mới.

## 7. Canonical signal-to-position policy

### 7.1. Horizon isolation

- Mỗi configured horizon có policy và replay riêng.
- Không cộng/trộn position của nhiều horizon trong canonical Phase 5.5/6 result.
- Cross-horizon portfolio/fusion chỉ được mở bằng spec mới sau khi từng horizon có OOS evidence.

### 7.2. Score mapping

Với selected threshold `theta_h` của horizon `h`:

```text
fused_score >=  theta_h  -> LONG intent
fused_score <= -theta_h  -> SHORT intent nếu market mode cho phép
otherwise                -> FLAT intent
```

Research default candidate grid:

```text
score_threshold_grid = (0.10, 0.20, 0.30, 0.40, 0.50)
```

Grid được version hóa và có thể đổi trước một candidate generation mới. Primary/fallback dùng
cùng selected threshold cho cùng horizon; không tune threshold riêng theo instrument, quality tier
hoặc model-relative degradation condition.

### 7.3. Market-mode mapping

- `USD_M_PERPETUAL` hoặc configured derivative mode: target intent thuộc `{-1, 0, +1}`.
- `SPOT`: target intent thuộc `{0, +1}`; negative score map về `0`, không tạo synthetic short.
- Unknown/unsupported market type trả `MARKET_MODE_UNSUPPORTED`.

Canonical gross notional là `1.0`; không leverage. Với fixed universe có `N` instruments, mỗi
instrument nhận immutable base weight `1/N` dù instrument khác đang `NO_PREDICTION`. Thiếu signal
không làm các position còn lại tự tăng weight. Ledger position thực tế là
`q = fixed_weight × target_intent`, vì vậy `q` luôn nằm trong `[-1/N, +1/N]` cho từng instrument.

### 7.4. Decision cadence và position lifecycle

- `decision_cadence_minutes` là positive integer trong policy config; research default là `1`.
- Mỗi `instrument × horizon` có tối đa một position state, không stack virtual trades.
- Valid target intent được thực thi tại execution point kế tiếp theo configured proxy.
- Tín hiệu valid mới có thể giữ, giảm, đóng hoặc đảo position; cost tính trên toàn bộ thay đổi
  exposure.
- Mỗi opened/updated non-zero position có `expires_at = decision_time + horizon + execution
  window`; valid signal mới thay target và reset expiry theo decision mới.
- Khi expiry đến mà không có valid update, simulator flatten ở eligible execution point.
- Không forward-fill fused score qua decision point không có prediction.

### 7.5. `NO_PREDICTION`, anomaly và failures

`NO_PREDICTION`, `ANOMALY_GATE_BLOCKED`, `FUSION_UNAVAILABLE`, unsupported model-relative
degradation condition,
schema/artifact/model failure đều:

- không mở position mới;
- không tăng absolute exposure;
- không đảo position;
- giữ position hiện tại tối đa tới expiry đã có rồi flatten;
- ghi exact reason và affected duration.

`SUSPICIOUS` vẫn được phép tạo intent theo Phase 5 contract nhưng warning phải đi cùng ledger event.
Primary failure không route fallback. Unsupported gap không route primary.

Valid fallback prediction không thuộc nhóm NO_PREDICTION chỉ vì input có gap/stale.
Replay dùng đúng fallback-generated/calibrated score và metadata để policy có thể tiếp
tục xử lý trong validated operating envelope. Report riêng healthy-primary, degraded-fallback,
unsupported/no-prediction và thời gian chuyển/khôi phục role; natural/simulated paths tách biệt.
Processing/calibration riêng không bắt buộc threshold chiến lược khác: shared per-horizon
threshold ở §7.2 vẫn giữ, tránh thêm tunable policy khi chưa có evidence.
Funding cost requirement độc lập với funding predictor; không dùng thiếu predictor để bỏ
payment accounting. Current execution/account data still required to simulate a fill.

## 8. Execution and accounting contract

### 8.1. Execution proxy

Canonical proxy kế thừa Phase 3 `next_minute_vwap_v1`:

- decision ở `t` chỉ có thể fill bằng VWAP của bar `[t, t+1m)`;
- scheduled horizon exit tham chiếu VWAP của bar `[t+h, t+h+1m)`;
- không fallback âm thầm từ VWAP sang close;
- execution delay stress dịch proxy đúng số complete minute bars, không dùng future price sớm hơn.

Missing/non-finite execution price tạo `EXECUTION_PRICE_MISSING`; simulator không forward-fill
fill price và path segment không được báo như executed trade.

### 8.2. Turnover và research cost

Với fixed-weight ledger position trước/sau fill là `q_before`, `q_after`:

```text
position_turnover = abs(q_after - q_before)
one_way_cost_rate = round_trip_cost_bps / 2 / 10_000
execution_cost    = position_turnover * one_way_cost_rate
```

Do đó `0 -> +1 -> 0` chịu đúng một round-trip cost; `+1 -> -1` chịu cost cho hai one-way legs.
Canonical base giữ `research_cost_v1.round_trip_cost_bps = 10`. Safety margin `5 bps` chỉ thuộc
direction label, không bị trừ lần hai trong PnL.

Cost schema tách `fee`, `spread_proxy`, `slippage_proxy` khi có evidence. Nếu chưa tách được, tổng
10 bps vẫn là research assumption và report không được gọi đó là observed execution cost.

### 8.3. Constant-notional PnL

Giữa hai valuation points:

```text
market_pnl = signed_fixed_weight_position * simple_market_return
net_pnl    = market_pnl - execution_cost + funding_pnl
```

Canonical equity curve bắt đầu `1.0`, cộng cumulative constant-notional net PnL và không reinvest
profit. Điều này tách model/economic evidence khỏi compounding, leverage và liquidation effects.

### 8.4. Perpetual funding

- Chỉ tính funding event có timestamp nằm trong khoảng position thực sự được giữ.
- Với `signed_intent` long-positive và positive funding rate nghĩa là long trả short:

```text
funding_pnl = -signed_intent * fixed_weight * funding_rate
```

- Funding rows phải point-in-time valid và có lineage.
- Nếu funding data là required cho configured perpetual scenario nhưng thiếu, segment trả
  `FUNDING_DATA_UNAVAILABLE`; không coi funding bằng zero âm thầm.
- Spot mode không có funding.

### 8.5. Capacity boundary

Không có order-size/order-book model nên Phase 5.5 chỉ tuyên bố small-notional normalized result.
Không suy luận capacity, market impact, fill ratio hoặc liquidation probability.

## 9. Hai lớp đánh giá development

### 9.1. Fixed-horizon event study

Mỗi valid prediction dùng đúng Phase 3 entry/exit proxy và target horizon để tính:

- conditional gross/net signed return;
- hit rate ngoài cost;
- return theo fused-score bucket;
- coverage/abstention;
- breakdown theo instrument, role, global diagnostic tier/profile, model-relative condition và
  market bucket.

Overlapping examples được phép tồn tại trong event-study statistics nhưng không được cộng thành
equity curve hoặc gọi là independent trades.

### 9.2. Stateful path replay

Path simulator:

- sort events bằng UTC timestamp và deterministic tie-break keys;
- validate no future prediction/fill enters an earlier decision;
- apply fixed-universe weights;
- maintain one state per `instrument × horizon`;
- apply execution cost on exposure delta;
- accrue eligible funding;
- output append-only ledger, valuation series, omissions và reason counts.

Natural-gap and simulated-gap paths được replay riêng. Nhiều simulated variants của một base
example không được gộp thành một capital path.

## 10. Policy candidate selection và freeze

### 10.1. Development-only evidence

- Chỉ dùng Phase 5 development OOF predictions, không dùng in-fold fitted predictions.
- Mỗi policy candidate replay trên cùng ordered development folds và same cost assumptions.
- Locked OOS reader bị chặn ở source, selector và report layers.
- Threshold candidates được khai báo trước run; selector không sinh threshold mới từ metric peaks.

### 10.2. Eligibility gates

Một policy candidate phải đạt configured minimum:

- evaluable development folds;
- calendar days, predictions và executed trades;
- prediction coverage;
- per-instrument and fallback-condition support khi slice là mandatory;
- finite ledger/equity/accounting invariants.

Thiếu support tạo `POLICY_SUPPORT_INSUFFICIENT`, không biến missing metric thành zero.

### 10.3. Deterministic selection order

Trong các eligible candidates của một horizon:

1. chọn median daily net return cao nhất trên development folds;
2. nếu nằm trong configured equivalence tolerance, chọn max drawdown thấp hơn;
3. nếu vẫn hòa, chọn turnover thấp hơn;
4. nếu vẫn hòa, chọn threshold lớn hơn để ưu tiên ít giao dịch hơn;
5. final tie dùng canonical serialized config order.

Selection report phải giữ toàn bộ candidate metrics, không chỉ winner.

### 10.4. Freeze contract

Selected policy được đóng gói trước Phase 6 với:

- horizon và market-mode mapping;
- threshold, cadence, expiry và no-prediction semantics;
- universe/weight policy;
- execution proxy and delay policy;
- cost/funding/accounting versions;
- development fold metrics và selector reason;
- source bundle/dataset/fold checksums;
- code/environment lineage;
- `locked_oos_state=SEALED/NOT_EVALUATED`.

Phase 6 không được thay bất kỳ field nào trong manifest.

## 11. Immutable artifacts

Phase 5.5 xuất:

```text
phase_05_5_artifact/
├── strategy_policy_manifest.json
├── policy_candidate_metrics.parquet
├── event_study_metrics.parquet
├── development_ledger.parquet
├── development_equity.parquet
├── accounting_reconciliation.json
├── omissions.jsonl
└── checksums.json
```

Artifact directory content-addressed, không overwrite. JSON dùng canonical serialization; Parquet
schema/version/checksum nằm trong manifest.

## 12. Stable failure contract

Contract violations fail run:

- `DATASET_MANIFEST_MISMATCH`
- `FOLD_MANIFEST_MISMATCH`
- `BUNDLE_MANIFEST_MISMATCH`
- `LOCKED_OOS_ACCESS_DENIED`
- `PREDICTION_ORDER_INVALID`
- `FUTURE_FILL_LEAKAGE_DETECTED`
- `ACCOUNTING_RECONCILIATION_FAILED`
- `ARTIFACT_CHECKSUM_MISMATCH`
- `ARTIFACT_ALREADY_EXISTS`

Expected research outcomes được persist:

- `POLICY_SUPPORT_INSUFFICIENT`
- `MARKET_MODE_UNSUPPORTED`
- `EXECUTION_PRICE_MISSING`
- `FUNDING_DATA_UNAVAILABLE`
- `NO_PREDICTION`
- `ANOMALY_GATE_BLOCKED`
- `FUSION_UNAVAILABLE`
- `POLICY_GATE_FAILED`

## 13. Verification strategy

### 13.1. Temporal and input-boundary tests

- Phase 5.5 contains no network/DB client path;
- simulator chỉ nhận immutable contract-compliant artifacts cùng opaque source references;
- policy manifest không chứa Historian/exchange URL, query, cursor, retry hoặc archive path
  convention;
- locked OOS cannot be materialized by event study, simulator or selector;
- prediction/fill/funding timestamps cannot affect an earlier decision;
- delayed execution uses later eligible bars, never an earlier price.

### 13.2. Position/accounting tests

- one state exists per `instrument × horizon` and positions never stack;
- spot never shorts; derivative mode respects `[-1, 1]` gross normalized bounds;
- fixed-universe weights do not renormalize when another instrument has no prediction;
- `0 -> +1 -> 0` costs exactly configured round-trip rate;
- `+1 -> -1` charges two one-way legs;
- safety margin is not deducted as execution cost;
- equity change reconciles market PnL, cost and funding exactly;
- positive funding charges long and credits short;
- missing required funding/fill data never becomes silent zero/forward-fill.

### 13.3. State-transition tests

- valid neutral intent flattens at next eligible fill;
- no-prediction/anomaly/failure cannot open, increase or reverse exposure;
- existing position under no-prediction expires deterministically;
- primary failure never routes fallback;
- unsupported gap never routes primary;
- new valid signal resets expiry without creating a second position.

### 13.4. Selection/artifact tests

- policy candidates use only development OOF predictions;
- deterministic tie-break always selects the same config;
- threshold is shared across instruments and roles for the same horizon;
- simulated scenarios produce separate paths;
- manifest/config/checksum change produces a new artifact ID;
- save/load/replay reproduces ledger and metrics within configured numeric tolerance.

## 14. Handoff cho Phase 6

Phase 5.5 bàn giao:

- one immutable `StrategyPolicyManifest` per horizon;
- simulator/accounting implementation and version;
- development event-study/path evidence;
- selected threshold and all losing candidate metrics;
- fixed universe/market-mode/cost/funding contracts;
- sealed locked-OOS boundary and checksums.

Phase 6 chỉ được tạo evaluation manifest, freeze comparators rồi mở/replay locked OOS. Nó không
được reselect threshold hoặc sửa accounting semantics.

## 15. Backlog

- Cross-horizon allocation after individual horizons pass OOS.
- Dynamic volatility/risk sizing and portfolio optimizer.
- Leverage, margin, liquidation and exchange-specific fill model.
- Order-book market impact/capacity estimation.
- Observed fee/slippage replacement from shadow/paper fills.
- Production Risk/OMS and broker/exchange integration in Phase 10.

## 16. Acceptance criteria

- Full V1 handoff includes both role pipelines and development evidence for the frozen
  intended degradation scope, including primary→fallback→primary transitions. Missing
  fallback evidence remains pending/partial, not complete paired strategy evidence.

- Phase 5.5 never reads locked OOS and has no direct Historian/exchange/broker client.
- Simulator chỉ nhận immutable contract-compliant inputs; upstream transport/materialization nằm
  ngoài predictEngine.
- Event study and stateful replay are separate and cannot mislabel overlapping events as strategy
  trades.
- Canonical policy is discrete, per horizon, fixed-universe, constant-notional and unleveraged.
- Primary/fallback share the same per-horizon threshold; no instrument/condition-specific tuning.
- Position state, expiry, no-prediction, anomaly and failure semantics are deterministic.
- Cost is turnover-based; funding follows held-position timestamps; safety margin is not charged
  twice.
- Policy selection uses development OOF only and follows deterministic tie-breaks.
- Selected policy and simulator/accounting versions are immutable before Phase 6.
- Artifacts contain sufficient ledger, metrics, omissions and lineage for exact replay.
