# Candidate contract proposals — p36-r2

All active cells are `PROPOSED / PRE_COVERAGE`, not frozen `ModelInputContract`.
Scope: `market_v1`, implemented default window config, BTC USD-M perpetual target,
schema 4 dataset handoff with 38 f values. Generalizing to another instrument/config
requires review. Source dataset/checksums are `NOT_AVAILABLE_FOR_THIS_RESEARCH`.
Active feature implementation revision: `de2e8dc494f15b74ba644e2b391e2a6e2672b706`
on the existing Phase-3.5 branch, including candle VWAP and Historian-export gap/coverage
behavior (R12). Main `5b534412cffd636c62aeb76fb222c0fa2eb77b2d` is the comparison
catalog/formula baseline, not the complete implementation pin for these proposals.
This already-implemented code dependency does not require Phase-3.5 empirical acceptance.

## 1. Exact ordered inputs and shape

Ordered CORE14 suffix list S14:

```text
return_1m
return_5m
return_15m
return_60m
vol_5m
vol_15m
vol_60m
range_1m
log_quote_volume_1m
volume_ratio_5m
vwap_distance_1m
imbalance_1m
imbalance_5m
imbalance_15m
```

CORE21 suffix list S21 is S14 followed by these seven, in exactly this order:

```text
log_agg_event_count_1m
log_underlying_trade_count_1m
underlying_per_agg_event_1m
log_mean_agg_quantity_1m
log_mean_agg_notional_1m
quantity_range_ratio_1m
notional_range_ratio_1m
```

Fallback ROBUST8 suffix list SF8, independent of the selected PRIMARY S14/S21:

```text
vol_5m
vol_15m
vol_60m
range_1m
log_quote_volume_1m
volume_ratio_5m
imbalance_1m
imbalance_5m
```

For a paired proposal:

- PRIMARY predictors: `f__s` for every s in S, retaining S order.
- FALLBACK predictors: all `f__s`, then all `m__s`, then all `a__s`, then all `c__s`,
  each group in SF8 order. Group-major, not per-feature interleaving; not primary-plus-health.
- Required assessor companions: f/m/a/c for every s in that role's selected list. Anchor/decision
  timestamps are required nonpredictive guards. No fc/sq predictor or fc eligibility rule.
- Each physical input is a scalar. f/a/c float64; m bool, explicitly converted to 0.0/1.0
  only for numerical model matrix. Unknown m/c is invalid, not a null predictor.
- Before fold-local column filtering, shape is N×14 primary / N×32 fallback for C14-R08;
  N×21 / N×32 for C21-R08. No horizon stacking into one vector, no instrument one-hot.
- Primary f and contracted age must be finite/non-null. Fallback missing f becomes NaN;
  age may be null only for missing observations and is separately preprocessed.
  m/c are retained as factual health, never recomputed from imputed model values.

All other dataset columns are outside these model contracts. Target columns are read by
later supervised trainers only, never by Phase-3.6 research or input assessor.

## 2. Common input policy, research defaults

Policy assumptions are inspired by existing FeatureSetConfig (R02); not empirically
optimal thresholds. Phase 4 must review membership as well as numbers before freeze.

### 2.1. Structural validity for either role

- Match exact column names, feature version, dtypes, scalar shape and UTC decision policy.
- Required price/time anchor exists, is at/before decision_time and no older than 300s;
  anchor safety is checked independently of feature completeness.
- For every contracted feature, m=true iff f is missing; m=false requires finite f.
  Known ages are finite/nonnegative; c is finite in [0,1]. Missing fields/malformed masks,
  inf values, future anchor or schema/version mismatch are INVALID, not degradation.
- Observed features have a known age. Missing features may have null age; this means
  no known observation, not freshness 0. Do not fabricate prices/values to satisfy rules.

These requirements do not turn labels, global tiers or source IDs into predictors.

Proposed assessment reason vocabulary: `P36_SCHEMA_MISMATCH`,
`P36_MASK_VALUE_INCONSISTENT`, `P36_OBSERVED_VALUE_NONFINITE`, `P36_AGE_INVALID`,
`P36_COVERAGE_INVALID`, `P36_ANCHOR_MISSING_OR_FUTURE`, `P36_ANCHOR_TOO_OLD`,
`P36_PRIMARY_CONTRACT_DEGRADED`, `P36_FALLBACK_ESSENTIAL_INPUT_UNAVAILABLE`,
`P36_FALLBACK_AGE_LIMIT_EXCEEDED`, `P36_CONDITION_NOT_SUPPORTED`.
These are proposed review/assessment labels, not implemented runtime enums; Phase 4
must map/freeze canonical reasons and Phase 7 preserve them in routing audit.

### 2.2. PRIMARY eligibility

- Anchor age <=120s.
- Every s in selected S: m=false, finite f, known age <=120s, c>=0.95.
- Training population uses observed variants (`original` or `natural_gap`) that pass;
  never simulated variants. Natural-gap row can be primary when only UNUSED inputs gap.
- Global quality_tier/gap_profile, missing funding/OI/context/calendar and unused trade
  statistics in C14 do not affect this decision. No family-wide fc minimum requirement.

### 2.3. FALLBACK eligibility

Fallback research rows must fail the matching PRIMARY due to contracted degradation,
not schema/anchor-invalid/model errors, then pass these rules:

| Selected inputs | allow_missing | minimum c | maximum known age |
|---|---|---|---|
| `range_1m`, `log_quote_volume_1m` | false | 0.60 | 300s |
| All remaining s in SF8 | true | 0.00 | 300s |

Anchor max age is 300s. The age ceiling applies even if a missing feature retains a
known age; null age is allowed only when m=true. This matches the Phase-7 planned
FeatureRule evaluator rather than silently introducing mask-dependent age exceptions.
Known stale values/ages >300s are not silently hidden or remasked to pass fallback.
Fallback tolerates partial c and missing nonessential inputs, not invalid timestamps.

The two essential inputs preserve recent price dispersion and activity information;
this is a bounded, explainable **design assumption**, not a guarantee all remaining
missing patterns are useful. No universal “at least one per family” or arbitrary maximum
gap-count is imposed. Poorly supported/high-error patterns remain unsupported in Phase 5.
Phase 4 may tighten this minimal policy using development health before freeze.

Observed/simulated degraded rows may be research fallback population, following declared
scenario config and same strict labels. Canonical 3.5 config can remain scenarios=[];
augmentation if later needed is separately versioned, not performed by this dossier.

### 2.4. Contracted condition mapping

| Failed PRIMARY rule | Proposed condition |
|---|---|
| Any selected core14 rule or primary anchor freshness rule | `partial_core_window` |
| Any selected trade-activity rule, C21 only | `missing_trade_activity` |
| Both degradation classes occur, C21 only | `multi_family_gap` |

C14 only proposes partial_core_window. Multiple core rule failures still map to that
condition; names denote contracted degradation classes, not literal counts of global
families. Partial/stale trade inputs can map to missing_trade_activity under this declared
taxonomy, but the actual failed rules remain in audit reasons.

Conditions derive from the matching PRIMARY contract even though fallback projects SF8.
Missing primary-only inputs are not required fallback predictors. Validate structural
integrity on the supplied contracted input union; expected nulls are degradation, not corruption.
Record partial-window versus bounded-delay evidence separately even if both map to
partial_core_window. The intended mandatory operating classes and completion rule are
defined in [dual-pipeline design](dual-pipeline-design.md), section 5.

These identifiers are contract-relative proposals; do not copy `row.gap_profile` as routing
truth. Phase 4/5 may version/rename taxonomy explicitly before freezing. No missing_funding/
OI/context condition is supported by these profiles because those inputs are unused.

INVALID states, unsupported conditions, anomaly reject and failed fallback rules produce
NO_PREDICTION/error per later runtime contract. Primary inference failure or missing/corrupt
artifact never activates fallback. The proposed names do not constitute production support.

## 3. Family-specific preprocessing and task rationale

Both roles have independent processing manifests, input projection, fitted transforms,
training populations, models, calibration and uncertainty. See [pipeline lifecycle](dual-pipeline-design.md).
Reusing pure market_v1 feature builders is allowed; sharing a fitted primary artifact as
fallback is not. SF8 is a robustness hypothesis, not proven optimal for any task/horizon.

| Family | PRIMARY | FALLBACK | Rationale / evidence |
|---|---|---|---|
| LR (direction) | Fold-local continuous scaling; no missing primary values | Fold-local median imputation for nullable f/a; continuous scaling, masks 0/1 unscaled | Linear reference for signed pressure/return state, R07/X01/X02. Multinomial solver/version locked later; not scalar class regression. |
| Ridge / Elastic Net (return or risk) | Fold-local continuous scaling | Same missing/scale policy as LR | Simple penalized multiscale reference, R07/X01/X02. Task targets/links remain Phase-4 definitions, not altered by feature policy. |
| LGBM (all tasks) | Dense numeric values, no scaler | Dense f/a NaN kept, masks 0/1; no market zero-fill | R08/X03. use_missing=true, zero_as_missing=false proposed; classifier direction, regressors return/risk. |
| XGB (all tasks) | Dense numeric values, no scaler | Dense f/a NaN, missing=NaN, masks 0/1 | R08/X04. Scope gbtree, not gblinear/CSR behavior; task heads remain Phase 5. |

For linear pipelines, all-missing/constant train columns are handled by the Phase-4
declared train-only column filtering policy; persist retained output names/order, imputer
statistics and scaling. Do not learn column drops from validation or silently let library
behavior change dimensions. Model output dimension after filtering may be lower than the
raw contract matrix above. Required source schema stays fixed even if a train column drops.

No library version is prescribed by a website title; pin compatible dependencies and
environment in Phase-4/5 implementation. Direction has DOWN/FLAT/UP canonical output order;
regression unit and Phase-5 risk log1p/inverse policy remain unchanged.

For all horizons the starting multiscale hypothesis is the same. Five-minute prediction
can use 15/60m past state without leakage; 60m task may use recent 1m pressure. No source
claims all windows matter equally. CORE21 tests extra event-intensity/size information;
it may shrink eligible population or add batching/nominal-scale artifacts.

## 4. Full supervised proposal matrix

Every row below resolves two separate cells: P (PRIMARY CORE14) and F (FALLBACK ROBUST8).
Each ID is unique to revision, task, family, horizon and paired primary profile; C14-R08
uses S14 primary and SF8 fallback with the rules above. Disposition is PROPOSED, PRE_COVERAGE.
This is 9 direction +12 return +12 risk rows =33 pairs =66 base cells.

| Task | Model family | Horizon | PRIMARY proposal_id | FALLBACK proposal_id |
|---|---|---|---|---|
| direction | LR | 5m | P36r2-DIR-LR-H05-P-C14 | P36r2-DIR-LR-H05-F-C14-R08 |
| direction | LR | 15m | P36r2-DIR-LR-H15-P-C14 | P36r2-DIR-LR-H15-F-C14-R08 |
| direction | LR | 60m | P36r2-DIR-LR-H60-P-C14 | P36r2-DIR-LR-H60-F-C14-R08 |
| direction | LGBM | 5m | P36r2-DIR-LGBM-H05-P-C14 | P36r2-DIR-LGBM-H05-F-C14-R08 |
| direction | LGBM | 15m | P36r2-DIR-LGBM-H15-P-C14 | P36r2-DIR-LGBM-H15-F-C14-R08 |
| direction | LGBM | 60m | P36r2-DIR-LGBM-H60-P-C14 | P36r2-DIR-LGBM-H60-F-C14-R08 |
| direction | XGB | 5m | P36r2-DIR-XGB-H05-P-C14 | P36r2-DIR-XGB-H05-F-C14-R08 |
| direction | XGB | 15m | P36r2-DIR-XGB-H15-P-C14 | P36r2-DIR-XGB-H15-F-C14-R08 |
| direction | XGB | 60m | P36r2-DIR-XGB-H60-P-C14 | P36r2-DIR-XGB-H60-F-C14-R08 |
| forward_return | Ridge | 5m | P36r2-RET-RIDGE-H05-P-C14 | P36r2-RET-RIDGE-H05-F-C14-R08 |
| forward_return | Ridge | 15m | P36r2-RET-RIDGE-H15-P-C14 | P36r2-RET-RIDGE-H15-F-C14-R08 |
| forward_return | Ridge | 60m | P36r2-RET-RIDGE-H60-P-C14 | P36r2-RET-RIDGE-H60-F-C14-R08 |
| forward_return | Elastic Net | 5m | P36r2-RET-EN-H05-P-C14 | P36r2-RET-EN-H05-F-C14-R08 |
| forward_return | Elastic Net | 15m | P36r2-RET-EN-H15-P-C14 | P36r2-RET-EN-H15-F-C14-R08 |
| forward_return | Elastic Net | 60m | P36r2-RET-EN-H60-P-C14 | P36r2-RET-EN-H60-F-C14-R08 |
| forward_return | LGBM | 5m | P36r2-RET-LGBM-H05-P-C14 | P36r2-RET-LGBM-H05-F-C14-R08 |
| forward_return | LGBM | 15m | P36r2-RET-LGBM-H15-P-C14 | P36r2-RET-LGBM-H15-F-C14-R08 |
| forward_return | LGBM | 60m | P36r2-RET-LGBM-H60-P-C14 | P36r2-RET-LGBM-H60-F-C14-R08 |
| forward_return | XGB | 5m | P36r2-RET-XGB-H05-P-C14 | P36r2-RET-XGB-H05-F-C14-R08 |
| forward_return | XGB | 15m | P36r2-RET-XGB-H15-P-C14 | P36r2-RET-XGB-H15-F-C14-R08 |
| forward_return | XGB | 60m | P36r2-RET-XGB-H60-P-C14 | P36r2-RET-XGB-H60-F-C14-R08 |
| realized_risk | Ridge | 5m | P36r2-RISK-RIDGE-H05-P-C14 | P36r2-RISK-RIDGE-H05-F-C14-R08 |
| realized_risk | Ridge | 15m | P36r2-RISK-RIDGE-H15-P-C14 | P36r2-RISK-RIDGE-H15-F-C14-R08 |
| realized_risk | Ridge | 60m | P36r2-RISK-RIDGE-H60-P-C14 | P36r2-RISK-RIDGE-H60-F-C14-R08 |
| realized_risk | Elastic Net | 5m | P36r2-RISK-EN-H05-P-C14 | P36r2-RISK-EN-H05-F-C14-R08 |
| realized_risk | Elastic Net | 15m | P36r2-RISK-EN-H15-P-C14 | P36r2-RISK-EN-H15-F-C14-R08 |
| realized_risk | Elastic Net | 60m | P36r2-RISK-EN-H60-P-C14 | P36r2-RISK-EN-H60-F-C14-R08 |
| realized_risk | LGBM | 5m | P36r2-RISK-LGBM-H05-P-C14 | P36r2-RISK-LGBM-H05-F-C14-R08 |
| realized_risk | LGBM | 15m | P36r2-RISK-LGBM-H15-P-C14 | P36r2-RISK-LGBM-H15-F-C14-R08 |
| realized_risk | LGBM | 60m | P36r2-RISK-LGBM-H60-P-C14 | P36r2-RISK-LGBM-H60-F-C14-R08 |
| realized_risk | XGB | 5m | P36r2-RISK-XGB-H05-P-C14 | P36r2-RISK-XGB-H05-F-C14-R08 |
| realized_risk | XGB | 15m | P36r2-RISK-XGB-H15-P-C14 | P36r2-RISK-XGB-H15-F-C14-R08 |
| realized_risk | XGB | 60m | P36r2-RISK-XGB-H60-P-C14 | P36r2-RISK-XGB-H60-F-C14-R08 |

### 4.1. CORE21 alternatives: exact resolution, not auto-run expansion

For every matrix cell above, replace the `C14` token with `C21` to obtain its alternative
proposal ID. Primary uses S21; fallback retains SF8 but its contract refers to the paired
CORE21 primary condition mapping. Thus different fallback IDs are required even with
the same 32 predictors. These 66 alternatives are PROPOSED / PRE_COVERAGE. Example:
`P36r2-RISK-LGBM-H15-F-C21-R08` = 32 group-major predictors with CORE21-linked conditions.

Phase 4 chooses the reviewed profile per cell before predictive metrics, or predeclares
a budgeted C14-vs-C21 experiment. It need not run 132 experiments by default. If comparing
profiles, eligibility can differ: report population overlap/coverage and a common eligible
slice as well as own-contract performance; do not attribute selection effects to alpha.

Feature membership may change after coverage. Record reviewer delta and a new proposal/
canonical identity; never mutate a frozen contract under the same content-derived ID.
Full V1 requires one selected primary and one validated dedicated fallback per task/horizon,
not a fallback model per degradation class/profile. Pending fallback is partial progress.

## 5. Naive, anomaly and out-of-scope dispositions

| Candidate | Disposition / exact scope |
|---|---|
| AlwaysFlat, TrainPrior | PROPOSED for direction 5/15/60m on reviewed comparable populations. No learned predictor contract; TrainPrior uses train-only class frequencies with Phase-4 smoothing. |
| ZeroReturn, TrainMedianReturn | PROPOSED for return 5/15/60m; no learned predictor contract; median is train-fold only. |
| TrainMedianRisk | PROPOSED for risk 5/15/60m; no learned predictor contract; not persistence. |
| RiskPersistence | DEFERRED for all current V1 horizons/roles: no exact trailing target-analogue mapping. Invalid explicitly requested mapping still errors; PE-V2-01 owns future feature. |
| Deterministic anomaly rules / robust statistics | PROPOSED separate Phase-4 gate. Structural validity and contracted health guard inputs, no supervised targets or diagnostic-global-role inference. Numeric score thresholds remain Phase-4 protocol, not tuned here. |
| Isolation Forest | PROPOSED, separate anomaly units below; no task/horizon target. R07/X05. |
| CatBoost / deep learning | DEFERRED (MODEL_FAMILY_SCOPE_DEFERRED), no current V1 need; Phase-12/backlog gates unchanged. |

### 5.1. Isolation Forest proposals

IDs `P36r2-ANOM-IF-P-C14`, `P36r2-ANOM-IF-F-C14-R08` and corresponding C21 alternatives.
Ordered inputs are respectively the primary/fallback predictor expansions in section 1.
Same structural/role health policy; anomaly fit remains separate from supervised families.
Preprocessing is the Phase-4 anomaly train-only policy, with explicit f/a imputation and
persisted output schema; no native tree NaN guarantee imported from LightGBM/XGBoost.

Dedup horizon copies using `(exchange,market_type,symbol,decision_time,feature_variant_id)`
within dataset/version. Keep original/natural/simulated variants distinct. Normalize variant
weights to total 1 per instrument × decision time for anomaly research so horizon duplication
or additional simulations cannot overweight a moment. Fit/threshold calibration respects
temporal folds and train-only data. Implementation must explicitly honor this sampling/weight
protocol with the pinned library; accepting a sample_weight argument alone is not evidence
the full isolation/sampling procedure has the intended weighting semantics.

### 5.2. Existing enriched inputs not selected by default

Stable dispositions outside the 66 base cells:

- `P36r2-ENR-FUND`: DEFERRED optional challenger, f__funding_rate only; a/m/c assessor,
  not f__funding_age_seconds duplicate. Sparse coverage/cadence/freshness policy must be
  written and confirmed before any cell is promoted. No mandatory Historian V2 dependency
  if existing PIT records prove usable.
- `P36r2-ENR-OI`: DEFERRED, current changes/level require historical coverage and interval/
  unit review; richer companions PE-V2-03 and upstream feasibility H-V2-01.
- `P36r2-ENR-CTX`: DEFERRED default last-known context; exact-window alternative PE-V2-04,
  no Historian change just to correct feature semantics over existing candles.
- `P36r2-ENR-CAL`: DEFERRED optional four f__ calendar inputs in inventory order; existing
  implementation is sufficient, experimental scope/utility not yet justified.
- `P36r2-ENR-AGE-DUP`: REJECTED for default contracts, funding_age_seconds/oi_age_seconds
  as additional f predictors duplicate companion age already available in fallback.
- `P36r2-ENR-FC`: REJECTED as universal family-coverage eligibility/predictor default.
  Never gate an unused family member. A future selected subset summary needs new semantics.

Deferred items intentionally do not claim complete eligibility policy or resolve as active
contracts. Opening one requires a new explicit cell/proposal with exact order, dtype/null,
health rules, available sources and scope before freeze. No undeclared delta is added to V1.

## 6. Phase-4/5 review checklist

Confidence: high for column/formula compatibility checked against implementation; moderate
for compact starting-family rationale; low/unconfirmed for predictive usefulness, numeric
eligibility thresholds and adequacy of the fallback essential-input set. Unresolved questions
are actual PIT availability, joint primary/fallback support, selected profile per candidate,
and whether fallback gives acceptable error/calibration after Phase-4/5 evaluation.

- Verify actual schema/config/implementation, source time policy and development-only evidence.
- Review C14/C21 membership and numeric rules; choose inputs before predictive metrics.
- Resolve each accepted cell to canonical contract including exact preprocessing and reasons;
  dataset/checksums/model-library/environment pins are actual receipts, never placeholders.
- Assess joint primary/fallback support and the predeclared mandatory degradation classes.
  Missing fallback evidence permits primary research progress only, not complete V1 acceptance.
  Phase-5 condition gates and Phase-6 full-pair validation remain authoritative.
- If augmentation is opened, variant weights/folds remain invariant; no targets/value invention.
- Horizon fusion checks union inputs and intersection supported fallback conditions across tasks.
- Locked OOS remains sealed until Phase 6; later OOS result cannot be reused to select a different
  feature/condition in the same generation. Report unknowns instead of auto-promoting proposals.
