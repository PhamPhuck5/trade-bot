# Thiết kế Phase 6 — Locked-OOS Validation, Backtest và CV Evidence

**Trạng thái:** Đề xuất để review; chưa phải implementation plan.

**Phạm vi:** predictEngine Phase 6. Tài liệu này định nghĩa việc freeze một evaluation package,
mở locked OOS đúng một canonical lần, đánh giá predictive/economic/gap robustness, chạy stress
tests và sinh evidence trung thực cho CV/portfolio. Phase 6 không implement live runtime,
production Risk/OMS hoặc auto-promotion.

**Nguồn quyết định:**

- `predictEngine/docs/specs/2026-09-25-phase-05-5-research-strategy-simulation-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md`
- `predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md`
- `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`
- `predictEngine/docs/plans/2026-09-21-phase-03-multi-horizon-labels-dataset-implementation.md`
- `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md`
- `prediction_system_design_vi.md`

**Quyết định chính:** Phase 6 dùng một immutable `EvaluationManifest` để khóa candidate bundles,
comparators, Phase 5.5 strategy policies, OOS boundary, metrics, slices, stress scenarios và gates
trước unlock. OOS được consume một lần; exact replay của cùng manifest được phép nhưng mọi thay đổi
tạo evaluation generation mới và consumed period không còn là locked evidence cho generation đó.

**Phase-3.6 r2 amendment (2026-10-04):** full V1 evaluates a paired processing/model
system, not just a primary estimator plus optional fallback. See
[dual-pipeline design](../research/phase-03-6-model-input-contracts/dual-pipeline-design.md).
Partial research validation remains reportable without falsely completing the paired objective.

## 1. Mục tiêu

- Chứng minh predictive lift ngoài mẫu so với frozen Phase 4 reference baselines.
- Đo economic value bằng exact-horizon event study và stateful cost-aware replay đã khóa từ
  Phase 5.5.
- Định lượng giá trị của dedicated fallback so với
  `primary-under-contracted-degradation`, fallback baseline và
  `NO_PREDICTION`.
- Stress unseen/burst gaps, stale features, cost/liquidity deterioration, execution delay,
  historical market buckets và model/artifact failures.
- Không để aggregate metric che instrument, horizon, period hoặc model-relative degradation
  condition yếu; global tier/profile vẫn được báo cáo như diagnostics.
- Sinh immutable model card, data card, backtest/gap/stress reports và reproducibility evidence
  đủ trình bày trung thực trong CV.
- Chỉ tạo validation status; Phase 7/9/10 vẫn sở hữu runtime, shadow, paper và promotion evidence.

## 2. Ngoài phạm vi

- Không HPO, retrain Phase 5 candidate, refit calibrator, retune fusion/threshold hoặc chọn
  strategy sau unlock. Việc refit frozen Phase 4 comparator config trên full development data
  trước unlock chỉ tạo comparator artifact, không thay candidate.
- Không đổi supported fallback condition set dựa trên OOS rồi gọi cùng bundle là pass.
- Không gọi Historian/exchange/broker trong canonical evaluation run.
- Không implement cross-horizon portfolio, optimizer, leverage, margin hoặc liquidation.
- Không dùng synthetic future prices/returns để tạo profitable/losing outcome giả.
- Không claim capacity, fill quality, production slippage hoặc live profitability.
- Không auto-register production champion, deploy runtime hoặc gửi order.
- Không che failed/inconclusive gates khỏi CV report.

## 3. Prerequisites và inherited invariants

Phase 6 chỉ bắt đầu khi có:

- immutable Phase 3 dataset with locked-OOS partition and strict outcomes;
- Phase 4 reference-baseline configs, development OOF evidence và fold manifest;
- Phase 5 selected `PRODUCTION_CANDIDATE` horizon bundles;
- Phase 5.5 immutable `StrategyPolicyManifest` per evaluated horizon;
- clean code revision and environment lock for canonical result;
- explicit `ValidationGateConfig` and stress scenario config.

Inherited invariants:

- horizon lấy từ manifests, không hard-code `(5, 15, 60)`;
- global OOS time boundary giống nhau cho candidates/comparators;
- primary population gồm rows pass frozen primary `ModelInputContract`;
- fallback population gồm rows fail primary do contracted degradation nhưng pass frozen fallback
  `ModelInputContract`;
- global Phase 2 tier/profile chỉ là diagnostics, không trực tiếp chọn model role;
- `UNAVAILABLE` không trở thành model prediction;
- same `base_example_id` variants dùng chung strict outcome;
- missing/gapped future outcome không được tạo ground truth giả;
- primary failure/artifact failure/schema mismatch không kích hoạt fallback;
- prediction, signal, research position và order vẫn là bốn boundary khác nhau.

## 4. Input-artifact boundary

Phase 6 chỉ nhận immutable Phase 3/OOS dataset, selected bundles, policy artifacts và opaque
upstream snapshot/artifact references. predictEngine không sở hữu cách Historian/archive/exchange
được kết nối, query, phân trang, retry hoặc materialize. External orchestrator chuẩn bị payload
theo generated bundle interface; model bundle quyết định semantic input contract.

```text
external orchestrator + upstream data services
                    │
        contract-compliant immutable inputs
                    ▼
 Phase 3/OOS snapshot + model/policy artifacts
                    │
                    ▼
             Phase 6 evaluator
```

Nếu immutable OOS inputs chưa đủ theo frozen contracts, Phase 6 dừng ở preflight. Evaluation
lineage chỉ giữ opaque snapshot/artifact IDs, schema versions, checksums và event-time range; không
ghi Historian URL/query/cursor/retry, archive path convention hoặc exchange connection details.

## 5. Kiến trúc tổng thể

```text
Dataset/Fold/Baseline/Bundle/Policy Artifacts
                      │
                      ▼
            Preflight + Checksum Guards
                      │
                      ▼
      Freeze Comparators, Metrics, Slices, Gates
                      │
                      ▼
           Immutable EvaluationManifest
                      │
                      ▼
           Locked-OOS Unlock Controller
                      │
                      ▼
      Frozen ModelInputContract Assessment
                      │
                      ▼
               OOS Prediction Replay
                      │
          ┌───────────┼────────────┐
          ▼           ▼            ▼
 Predictive Eval  Event Study  Stateful Backtest
          │           │            │
          └───────────┼────────────┘
                      ▼
        Gap Comparator Matrix + Stress Tests
                      │
                      ▼
       Metrics, Uncertainty and Gate Evaluator
                      │
                      ▼
        Immutable Reports + OOS Unlock Receipt
```

Component boundaries:

1. preflight validates all IDs/checksums/support without reading locked rows;
2. comparator freezer trains/packages only predeclared baseline configs on development data;
3. unlock controller changes OOS state and emits a receipt;
4. predictor replays frozen models without fit/update;
5. metric engine evaluates paired rows and support-aware slices;
6. Phase 5.5 simulator owns all position/accounting semantics;
7. stress orchestrator chỉ hide/stale/partially mask real observations theo declared contracted
   conditions rồi chạy lại canonical pipeline; không tạo market values, labels hoặc source-service
   failure simulation;
8. gate evaluator produces status from immutable metrics;
9. report writer cannot modify evaluation decisions.

## 6. Pre-unlock `EvaluationManifest`

### 6.1. Required identity

```text
evaluation_id = hash(
    dataset_id,
    fold_manifest_id,
    locked_oos_boundary,
    candidate_bundle_ids,
    model_input_contract_ids,
    generated_interface_checksums,
    comparator_bundle_ids,
    strategy_policy_ids,
    metric_config_version,
    slice_config_version,
    stress_config_version,
    validation_gate_config_version,
    code_revision,
    environment_checksum,
)
```

Manifest chứa ít nhất:

- OOS start/end and opaque source snapshot/artifact IDs/checksums;
- one selected candidate `HorizonPredictionBundle` per evaluated horizon;
- frozen primary/fallback `ModelInputContract` IDs/checksums và generated-interface references;
- frozen primary/fallback reference-baseline artifacts;
- frozen primary/fallback processing manifests/transforms/calibration and intended mandatory
  material-gap/bounded-delay classes, each with support gates before OOS unlock;
- explicit enabled/deferred comparator set inherited from Phase 4; current RiskPersistence
  stays deferred without a valid implemented mapping, never silently mapped to vol_h;
- frozen strategy policy and simulator/accounting versions;
- execution proxy/cost/funding assumptions;
- required predictive/trading metrics;
- mandatory slices and minimum support;
- model-relative degradation comparator matrix;
- stress scenarios;
- every pass/fail/inconclusive threshold;
- canonical output root and artifact schema versions.

### 6.2. Comparator freeze

Phase 4 reference baseline configs được refit trên full eligible development population trước
unlock, dùng đúng feature/cost/fold contracts và không HPO. Resulting native artifacts/checksums
được đưa vào manifest. Baseline không được fit lại sau khi OOS predictions xuất hiện.

Predeclared comparator set:

- selected Phase 5 candidate;
- Phase 4 reference baseline for same task/horizon/role;
- direction-only and return-only strategy ablations from frozen Phase 5 outputs;
- fallback comparison policies defined in section 10.

Không thêm comparator sau unlock.

### 6.3. Required gate config

`ValidationGateConfig` phải khai báo explicit, không dùng hidden defaults:

- minimum OOS calendar days;
- minimum evaluable examples and executed trades;
- minimum support per mandatory instrument/model-relative-condition/period slice;
- minimum predictive lift versus paired baseline;
- minimum base-cost net-result delta versus baseline;
- maximum drawdown and turnover;
- maximum worst-period/slice degradation;
- calibration degradation tolerance;
- seed/replay numeric tolerance;
- stress degradation limits;
- block-bootstrap confidence level and block size.

Missing field trả `VALIDATION_GATE_CONFIG_INCOMPLETE` trước unlock.

## 7. Locked-OOS lifecycle

### 7.1. First canonical unlock

Unlock chỉ được thực hiện khi:

- all input references/checksums resolve;
- code revision is clean and matches manifest;
- environment checksum matches;
- comparators/policies/gates are frozen;
- output directory does not already represent another evaluation;
- OOS state is `SEALED/NOT_EVALUATED`.

Controller atomically creates `LockedOOSReceipt` containing evaluation ID, boundary, timestamp,
input checksums and prior/new state, then marks period `CONSUMED` for candidate-selection claims.

### 7.2. Replay semantics

- Exact replay with identical evaluation manifest and artifacts is allowed to prove determinism.
- Replay output must link the original receipt and may not create a new selection decision.
- Changed candidate/policy/gate/stress/config is a new generation.
- A consumed period may be reported as historical/post-selection evidence for a new generation,
  but cannot be relabeled `locked OOS`.
- Tuning after unlock invalidates the original candidate generation; report must retain that fact.

## 8. OOS prediction execution

- Load native model/calibration/fusion/anomaly artifacts through Phase 5 adapters.
- Assess supplied inputs against the frozen primary contract for each `task × horizon`.
- Select primary only when all required primary task contracts pass.
- If primary fails because of a declared contracted degradation, select fallback only when every
  required fallback task contract passes and horizon capability declares that condition supported.
- Missing global `market_v1` feature outside the active contract does not force fallback; global
  tier/profile remains diagnostics.
- Compute predictions without fit, partial-fit, calibration update or threshold update.
- Persist raw task outputs, raw/calibrated probabilities, fused score, selected role, contract ID,
  model-relative assessment, global diagnostic tier/profile, anomaly state, latency and reason
  codes.
- Missing/corrupt artifact, schema mismatch or primary inference error fails closed.
- Output ordering is deterministic by UTC decision time, instrument, horizon and variant identity.

The same frozen candidate and comparator inputs must produce paired prediction rows. Missing paired
result is explicit and never treated as a zero metric.

## 9. Predictive OOS evaluation

### 9.1. Direction

- weighted multiclass log-loss;
- multiclass Brier score;
- expected calibration error and reliability buckets;
- macro-F1, balanced accuracy and confusion matrix;
- class/prediction support;
- raw versus calibrated comparison.

### 9.2. Forward return

- weighted MAE and RMSE;
- signed bias;
- Spearman correlation when support is valid;
- realized return by prediction/fused-score buckets;
- directional sign agreement as secondary diagnostic.

### 9.3. Realized risk

- weighted MAE/RMSE on non-negative evaluated scale;
- median bias and residual quantiles;
- under/over-prediction rates;
- empirical interval/uncertainty-metadata coverage where defined;
- tail-risk slice diagnostics.

### 9.4. Slices

Report every metric with raw count, weighted support and status by:

- horizon;
- instrument;
- model role;
- model input contract ID và model-relative degradation condition;
- global diagnostic quality tier/gap profile;
- natural versus simulated variant;
- OOS temporal subperiod;
- point-in-time volatility/liquidity/trend bucket.

Insufficient support produces `INSUFFICIENT_SLICE_SUPPORT`; aggregate metrics cannot hide a
mandatory catastrophic slice.

## 10. Economic evaluation

### 10.1. Exact-horizon event study

Use Phase 5.5 event-study contract to report conditional gross/net signed return, hit rate,
coverage and score buckets at the exact target horizon. Overlapping examples are not strategy
trades and are never summed into an equity curve.

### 10.2. Stateful backtest

Use the exact frozen Phase 5.5 `StrategyPolicyManifest`:

- one position state per `instrument × horizon`;
- separate horizon paths;
- fixed-universe equal weights;
- constant-notional, no leverage/compounding;
- turnover-based cost;
- point-in-time perpetual funding when required;
- deterministic no-prediction/anomaly/failure expiry semantics.

Canonical metrics:

- gross and net cumulative return;
- daily net-return series;
- maximum drawdown and duration;
- turnover and exposure;
- executed trades and prediction coverage;
- hit rate, average trade and profit factor where denominator support is valid;
- fee/spread/slippage/funding decomposition;
- cost-to-gross-return ratio;
- daily Sharpe/Sortino with sample count and explicit annualization convention.

Minute-row or overlapping-event Sharpe is forbidden.

### 10.3. Multi-instrument aggregation

- Report each instrument first.
- Aggregate uses fixed equal universe weights from Phase 5.5.
- Missing/no-prediction instrument remains zero allocation; other weights do not expand.
- Report contribution concentration and leave-one-instrument-out results when universe has at
  least two instruments.

No cross-horizon aggregate is canonical.

## 11. Contracted-degradation/fallback comparator matrix

### 11.1. Natural and simulated evidence

- Natural-degradation OOS is the closest historical evidence and always reported separately.
- Every simulated scenario is a separate counterfactual path created only by hiding/staling/
  partially masking real observations; market values and outcomes remain observed.
- Simulated variants of the same base example are not pooled into one capital path.
- Combined summaries show both equal-condition weighting and observed-natural weighting; neither
  is presented as known live distribution.

### 11.2. Required comparators

For every model-relative degradation condition declared supported with adequate OOS support:

1. dedicated fallback candidate;
2. primary-under-contracted-degradation counterfactual;
3. frozen fallback reference baseline;
4. `NO_PREDICTION`/no-new-entry policy.

`primary-under-contracted-degradation` is diagnostic only. It cannot change live routing without
a new design/candidate.

### 11.3. Supported-condition validation

- Every condition declared supported by Phase 5 must meet its predeclared support and
  non-catastrophic predictive/economic/calibration gates.
- A small comparator loss within configured equivalence tolerance does not by itself create a
  catastrophic failure.
- A supported condition below minimum OOS support becomes `OOS_INCONCLUSIVE`, not pass/fail zero.
- A hard-gate failure makes fallback capability fail for that horizon bundle.
- Phase 6 cannot silently remove only the failing condition and call the same bundle validated;
  condition-set change requires a new candidate generation and new future evidence.

### 11.4. Horizon status matrix

| Primary result | Fallback result | Phase 6 status |
|---|---|---|
| pass | all supported conditions and intended mandatory classes pass, adequate support | `OOS_VALIDATED_CANDIDATE` |
| pass | fail or inconclusive | `PRIMARY_ONLY_VALIDATED` |
| fail | pass | `HORIZON_BUNDLE_REJECTED` |
| fail | fail | `HORIZON_BUNDLE_REJECTED` |

`PRIMARY_ONLY_VALIDATED` is partial validation, **not full V1 acceptance**. Phase 7 may
use it only for explicitly restricted primary-only diagnostics/research mode when primary
contract passes; degradation returns NO_PREDICTION. It cannot selectively preserve
post-OOS condition winners, claim gap/stale support or satisfy paired deployment readiness.
An absent/empty fallback support set or missing required class cannot vacuously pass.
Every predeclared mandatory class needs adequate evidence; insufficient OOS evidence is
inconclusive. Scope changes require a new reviewed generation and new independent evidence.

## 12. Stress-test matrix

### 12.1. Gap and staleness

- single-family missingness for every feature family declared by the evaluated contracts;
- multi-family and partial-input conditions declared in stress config;
- gap bursts of `1`, `5`, `15`, `60` minutes;
- an additional duration `2 × maximum configured horizon`, deduplicated/sorted with the grid;
- stale-but-present feature scenarios distinct from explicit missing values;
- unsupported/unseen contracted condition producing `NO_PREDICTION`.

Stress transformation only hide/stale/partially mask observations thật available at/before
decision time và phải rerun canonical feature pipeline. Nó không tạo giá, return, volume, funding,
open interest hoặc context values giả; không thay outcome bars, execution price hoặc label; và
không mô phỏng Historian/exchange/network implementation failures.

### 12.2. Cost and execution

- gross diagnostic;
- base `research_cost_v1`;
- `1.5×` and `2×` base execution cost;
- execution delays `0`, `1`, `2` complete minute bars;
- funding-present and required-funding-missing cases for perpetual mode.

Gross result is never a promotion gate. Stress scenarios need not all be profitable, but must stay
within predeclared degradation limits.

### 12.3. Historical market conditions

Use point-in-time buckets and temporal slices for:

- high/low volatility;
- high/low liquidity;
- trend/range proxy buckets;
- extreme historical windows present in OOS.

Phase 6 does not fit a formal regime model and does not synthesize future crash/rally prices.

### 12.4. Failure injection

- primary model inference exception;
- missing/corrupt artifact;
- model-input contract/schema mismatch;
- missing one task model causing `FUSION_UNAVAILABLE`;
- unsupported contracted degradation condition;
- anomaly `UNSAFE`;
- missing fill/funding input.

All failure cases must preserve audit reasons and never route primary errors into fallback.

## 13. Statistical uncertainty và selection-bias controls

- Aggregate trading statistics use daily PnL, not overlapping minute examples.
- Confidence intervals use time-block bootstrap with manifest-declared block size/seed.
- Report effect size and confidence interval, not p-value alone.
- Report fold/subperiod dispersion, worst period and majority-period win rate.
- Store total experiment/candidate count leading to selected bundle and policy.
- Deflated Sharpe is a diagnostic when inputs/support are valid; it is not the sole gate.
- Probability of Backtest Overfitting is backlog for a future tournament with enough predeclared
  strategy variants; it is not fabricated from one candidate.
- No metric, bucket boundary or confidence method may be changed after unlock.

## 14. Validation gates

### 14.1. Primary gate

For each horizon, primary must satisfy all configured conditions:

- required OOS support;
- paired predictive lift versus frozen primary baseline;
- positive base-cost net result and configured net-result delta versus baseline;
- calibration degradation within tolerance;
- drawdown and turnover within budgets;
- no mandatory instrument/period/market bucket catastrophic degradation;
- accounting/checksum/replay invariants pass.

### 14.2. Fallback gate

Fallback additionally requires:

- all Phase 5 supported conditions pass or none are silently hidden;
- all intended mandatory operating classes are supported and meet predeclared support/gates;
  partial-window and bounded-delay evidence are separate even under a shared condition ID;
- dedicated fallback meets configured aggregate natural-gap evidence;
- no supported condition crosses catastrophic-loss/calibration threshold;
- simulated-gap stress degradation stays within configured limits;
- unsupported/unseen contracted conditions resolve to no-prediction rather than primary.

### 14.3. What does not constitute a pass

- in-sample/development result alone;
- gross PnL without cost;
- highest Sharpe without predictive/stability evidence;
- aggregate result dominated by an unreported instrument/date/condition;
- OOS threshold/condition/model selection;
- successful fallback used to excuse failed primary;
- exact replay of a consumed OOS treated as new independent evidence.

## 15. Output artifacts và CV reporting

```text
phase_06_artifact/
├── evaluation_manifest.json
├── locked_oos_receipt.json
├── oos_predictions.parquet
├── predictive_metrics.parquet
├── event_study_metrics.parquet
├── backtest_ledger.parquet
├── equity_daily.parquet
├── contracted_degradation_comparison.parquet
├── stress_results.parquet
├── gate_decisions.json
├── omissions.jsonl
├── model_card.md
├── data_card.md
├── backtest_report.md
├── cv_reproducibility_note.md
├── report.html
└── checksums.json
```

Required report visuals:

- daily equity and drawdown;
- turnover/exposure and cost decomposition;
- reliability/calibration plots;
- prediction/return buckets;
- metrics by horizon/instrument/period/model-relative condition plus global diagnostic
  tier/profile;
- fallback versus primary-under-contracted-degradation/baseline/no-prediction;
- stress degradation matrix;
- OOS gate summary with failed/inconclusive reasons.

CV/reproducibility note must distinguish:

- development walk-forward evidence;
- first locked-OOS result;
- exact replay;
- post-selection historical analysis;
- assumptions not yet supported by live fills.

Failed and inconclusive gates remain visible. Reports may be static Markdown/HTML, but all numbers
must derive from machine-readable JSON/Parquet artifacts.

## 16. Stable failure contract

Preflight/unlock contract failures:

- `EVALUATION_MANIFEST_INVALID`
- `VALIDATION_GATE_CONFIG_INCOMPLETE`
- `DATASET_MANIFEST_MISMATCH`
- `FOLD_MANIFEST_MISMATCH`
- `BUNDLE_MANIFEST_MISMATCH`
- `MODEL_INPUT_CONTRACT_INVALID`
- `MODEL_INPUT_CONTRACT_MISMATCH`
- `MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE`
- `STRATEGY_POLICY_MISMATCH`
- `COMPARATOR_NOT_FROZEN`
- `LOCKED_OOS_ALREADY_CONSUMED`
- `DIRTY_REVISION_NOT_CANONICAL`
- `ENVIRONMENT_CHECKSUM_MISMATCH`
- `ARTIFACT_CHECKSUM_MISMATCH`
- `ARTIFACT_ALREADY_EXISTS`

Evaluation outcomes persisted without falsifying metrics:

- `INSUFFICIENT_LOCKED_OOS_SUPPORT`
- `INSUFFICIENT_SLICE_SUPPORT`
- `OOS_INCONCLUSIVE`
- `PRIMARY_GATE_FAILED`
- `FALLBACK_GATE_FAILED`
- `HORIZON_BUNDLE_REJECTED`
- `PRIMARY_ONLY_VALIDATED`
- `NO_PREDICTION`
- `ANOMALY_GATE_BLOCKED`
- `FUSION_UNAVAILABLE`
- `EXECUTION_PRICE_MISSING`
- `FUNDING_DATA_UNAVAILABLE`
- `STRESS_LIMIT_EXCEEDED`

## 17. Verification strategy

### 17.1. Preflight/unlock tests

- no OOS row is materialized during preflight/comparator freeze;
- incomplete gates, dirty revision or checksum mismatch block canonical unlock;
- receipt is created once and exact replay links it;
- changed manifest cannot reuse consumed period as new locked evidence;
- baseline artifacts are fit only on eligible development rows before unlock.

### 17.2. Prediction/metric tests

- candidate and baseline use paired OOS examples and same strict outcomes;
- calibrator/model/fusion parameters never update on OOS;
- metric implementations match hand-calculated weighted fixtures;
- missing paired prediction is explicit, not zero;
- slice support/status cannot disappear from aggregate report;
- daily aggregation precedes Sharpe/Sortino calculation.

### 17.3. Backtest/accounting tests

- Phase 6 ledger exactly matches Phase 5.5 simulator on identical fixture;
- turnover, execution cost, funding, equity and drawdown reconcile;
- no cross-horizon/cross-scenario capital mixing;
- fixed universe weights do not expand under no-prediction;
- cost and delay stress are monotonic on controlled fixtures;
- gross result cannot satisfy the base-cost gate.

### 17.4. Contracted-degradation/failure tests

- natural/simulated paths remain separate;
- simulated path chỉ hide/stale/partially mask observations thật và không tạo market/outcome
  values giả hoặc mô phỏng source-service failure;
- every supported condition receives support/pass/fail/inconclusive status;
- failing condition cannot be silently removed from same generation;
- primary pass/fallback fail yields `PRIMARY_ONLY_VALIDATED`;
- primary fail/fallback pass rejects the horizon;
- primary/artifact/schema failures never activate fallback;
- global missingness outside active primary contract vẫn dùng primary nếu contract pass;
- unsupported contracted condition and anomaly unsafe create no new/increased exposure.

### 17.5. Report/replay tests

- report numbers reconcile to Parquet/JSON source artifacts;
- every chart/table carries evaluation ID and relevant assumptions;
- same manifest/artifacts produce logically identical outputs;
- any input/policy/gate/code change produces a new evaluation ID;
- CV note labels development, locked, replay and post-selection evidence correctly.

## 18. Phase handoff

Phase 6 hands Phase 7:

- per-horizon validation status;
- validated primary and, only when all declared conditions pass, fallback capabilities;
- frozen primary/fallback `ModelInputContract` artifacts, generated interfaces và model-relative
  assessment semantics;
- frozen model/policy/simulator references;
- role-specific processing manifests, fitted-state/calibration compatibility and full-pair
  versus partial-validation completion classification;
- failure/no-prediction semantics;
- resource/replay evidence and immutable reports.

Phase 7 implements passive inference/runtime contracts but does not turn OOS evidence into
production promotion. Phase 9 gathers live shadow missingness/calibration evidence; Phase 10 owns
paper execution and production-like Risk/OMS integration.

Any full-development retrain after Phase 6 is a new deployment candidate. It inherits design
choices but not locked-OOS validation status and must pass shadow/paper gates.

## 19. Backlog

- Cross-horizon portfolio and dynamic risk sizing.
- Exchange-specific fee tiers, order-book slippage and capacity model.
- Leverage/margin/liquidation simulation.
- PBO/CSCV when enough predeclared strategy candidates exist.
- Observed slippage/fill calibration from Phase 9/10.
- Formal regime model and richer `market_v2` features.

## 20. Acceptance criteria

- Evaluation manifest freezes candidates, comparators, policies, metrics, slices, stress and gates
  before OOS unlock.
- First canonical unlock emits an immutable receipt and changes OOS state to consumed.
- Exact replay is reproducible but cannot masquerade as new independent locked evidence.
- Phase 6 không được reselect threshold; no Phase 6 path retrains/tunes candidate, calibrator,
  fusion hoặc supported conditions.
- Predictive metrics and cost-aware strategy metrics both exist with support-aware slices.
- Event study and stateful backtest remain separate; Sharpe uses daily PnL.
- Contracted-degradation comparison includes fallback, primary-under-degradation, frozen baseline
  and no-prediction.
- Natural/simulated scenarios remain separate; simulated stress only masks observations thật and
  never edits or synthesizes market values/labels/outcomes.
- All declared fallback conditions must pass for full fallback validation; otherwise primary-only or
  rejection follows the status matrix. Full V1 also requires every frozen intended mandatory
  operating class; primary-only is a partial result, not this paired objective's acceptance.
- Primary/model/artifact/schema failures fail closed and never route fallback.
- Reports expose failed/inconclusive gates, research cost assumptions and absence of live fill
  evidence.
- Outputs are immutable, checksum-addressed and traceable to source snapshots, code, environment,
  model bundles and strategy policies.
- Evaluation manifest freezes model-input contract/interface checksums; predictEngine artifacts do
  not contain Historian/exchange transport internals.
- Successful Phase 6 output is at most `OOS_VALIDATED_CANDIDATE`, never production champion.
