# Feature-family assessment — p36-r2

Evidence labels: implementation checked against R01–R05/R12; active pin is
`de2e8dc494f15b74ba644e2b391e2a6e2672b706`, not main-only. Empirical coverage for every
family is `PRE_COVERAGE / COVERAGE_EVIDENCE_INSUFFICIENT`. Source IDs refer to
[source register](source-register.md). Names below are exact value suffixes; physical
dataset column is `f__<name>`, not the bare suffix.

## 1. Point-in-time and physical contract

- Candle availability is `max(close_time, received_time)`; only closed observations.
- Statistics availability is `max(end_time, source_cutoff)`; `computed_at` is lineage,
  not automatically the historical feature availability clock.
- Funding/OI require event/sample time and received_time at/before decision time via PIT.
- Archive export at a later date does not automatically make all historical observations
  visible to earlier decisions. Do not backdate received_time or reinterpret snapshot
  cutoff to increase training coverage. Inspect the actual upstream time policy first.
- Dataset f/a/c are float64, m is bool, sq is string. Missing f is Parquet null and becomes
  NaN in memory. Missing age may be null or known; null age is not zero. Per-feature coverage
  is in [0,1], distinct from number of eligible model rows or missingness frequency.
- `fc__<family>` is a minimum across all family features. It can penalize an unused member;
  not a substitute for projected per-feature rules. No fc predictor in default proposals.

Revision-sensitive source behavior (R12): active branch computes candle VWAP as
quote_volume/base_volume when quote volume exists and base volume >0; main baseline
sets candle VWAP to None. Therefore vwap_distance_1m in CORE14 is trade-statistics-independent
only on the active branch with usable candle fields. No new implementation is requested.
For HISTORIAN_EXPORT natural gaps, gap knowledge time uses `gap.known_at` or gap.end;
partial-batch minute coverage is 0.5 for a known overlapping gap and 1.0 otherwise.
Other input sources retain their own batch-cutoff gap-knowledge semantics. These implemented
policies are lineage-sensitive; source_cutoff is not globally reinterpreted. Phase 4 must
verify the actual reader/feature revision and historical-availability policy before freeze.

These are implemented semantics, not a claim that the current historical exports pass
PIT coverage. Keep source/code/config lineage separate from empirical receipts.

## 2. Complete inventory and decisions

| Family / count | Exact implemented value suffixes | Formula / material issue | V1 disposition and rationale |
|---|---|---|---|
| Return / 4 | `return_1m`, `return_5m`, `return_15m`, `return_60m` | Log latest/prior close; exact endpoints and full minute-window coverage required to emit finite value. A missing member can retain age of latest bar. | CORE14/21 proposed. Direction/return state and risk context hypothesis; R03/X07. Missing windows are permitted only by fallback contract. |
| Volatility / 3 | `vol_5m`, `vol_15m`, `vol_60m` | Population stdev of adjacent closed-minute close log returns; selected h bars yield at most h−1 returns. Partial windows can emit finite values. | CORE14/21 proposed for all tasks, strongest conceptual rationale for risk; R03/X07. c/a rules required; not realized-risk persistence. |
| Range / 1 | `range_1m` | `(high-low)/close` on latest bar. No forward bars; zero is legitimate. | CORE14/21 and fallback essential input proposed; recent price dispersion anchor hypothesis, R03. |
| Liquidity / 3 | `log_quote_volume_1m`, `volume_ratio_5m`, `vwap_distance_1m` | log1p quote volume; latest base volume divided by mean of observed selected five-minute volumes; `(close-vwap)/vwap`. Ratio can exist over partial window; zero denominator means missing, not zero. | CORE14/21 proposed. Quote volume is fallback essential input; relative state/VWAP and liquidity hypothesis, R03. Inputs from current closed candle do not equal next-minute execution proxy. |
| Flow / 3 | `imbalance_1m`, `imbalance_5m`, `imbalance_15m` | `(buy-sell)/(buy+sell)` from available taker volumes; observed zero total yields 0, no observations yields missing. Partial window can be finite. | CORE14/21 proposed; R03 supports measurement, directional pressure usefulness is a research hypothesis, not validated order-book OFI or alpha. |
| Trade activity / 7 | `log_agg_event_count_1m`, `log_underlying_trade_count_1m`, `underlying_per_agg_event_1m`, `log_mean_agg_quantity_1m`, `log_mean_agg_notional_1m`, `quantity_range_ratio_1m`, `notional_range_ratio_1m` | log1p aggregate events/underlying native trades; underlying count per event; log1p mean aggregate quantity/notional; `(max-min)/mean`. Not quantiles/CV or individual fills. Undefined denominator remains missing. | CORE21 proposed conditional alternative. CORE14 excludes it without requiring new dataset. Counts/sizes may reflect batching and nominal scale; R03. Need joint availability of seven members, not assumption that PT1M coverage proves all. |
| Funding / 2 | `funding_rate`, `funding_age_seconds` | Last known settled payment rate and seconds since funding_time. Sparse record c maps to 0.75; value-age duplicates companion age. | Existing-feature challenger DEFERRED from default V1. If reopened, propose only f__funding_rate, keep age health-only, and review sparse coverage/cadence. R03; source/availability evidence missing, no dense c>=0.95 rule. |
| Open interest / 5 | `open_interest`, `oi_age_seconds`, `oi_change_5m`, `oi_change_15m`, `oi_change_60m` | Latest sample preferred at equal time by finer resolution; latest/prior −1 against same-resolution last-known prior <= cutoff. Age tracks latest, not elapsed prior interval. | DEFERRED for V1 default: raw level scale/contract-unit concern, duplicated value-age, sparse/short native history and unbounded prior elapsed-time concern. R03/X06. No upsampling 5m into fictitious native 1m. |
| Market context / 6 | `ctx_ETHUSDT_return_5m`, `ctx_ETHUSDT_return_15m`, `ctx_ETHUSDT_return_60m`, `ctx_SOLUSDT_return_5m`, `ctx_SOLUSDT_return_15m`, `ctx_SOLUSDT_return_60m` | Log latest/prior context closes using last-known endpoints; unlike target return does not enforce both exact endpoints. c covers nominal window; age is latest endpoint only. | DEFERRED from default V1; do not claim ETH/SOL leads BTC based on generic cross-market paper. Reopen explicitly as last-known proxy or implement versioned exact-window feature in V2. R03/X08. Current BTC processing priority does not justify fabricate context. |
| Calendar / 4 | `tod_sin`, `tod_cos`, `dow_sin`, `dow_cos` | Deterministic cyclic UTC decision-time encoding, age 0, c 1. Already implemented; not a timestamp/ID shortcut automatically forbidden. | Optional existing-feature challenger DEFERRED to contain V1 experiment scope. X07 motivates hypothesis, venue/sample applicability weak. Reopening needs no Historian work, but predeclared experiment/version. |

Counts: 4+3+1+3+3+7+2+5+6+4 = 38. Every family has implementation-backed
disposition; deferred implemented columns are not reported as unavailable implementation.

### 2.1. Role-specific r2 selection and difficulty

CORE14/CORE21 dispositions in the inventory describe PRIMARY candidates. FALLBACK uses
ROBUST8 only: vol_5m/15m/60m, range_1m, log_quote_volume_1m, volume_ratio_5m,
imbalance_1m/5m plus their m/a/c. Returns, vwap_distance_1m, imbalance_15m and trade
activity are not fallback predictors. They can still cause matching primary degradation.

| Feature choice / request | Current feasibility / difficulty | Material problems |
|---|---|---|
| Existing 14 primary values; optional seven trade values | Implemented; low projection complexity, medium validation | Candle-VWAP revision; joint coverage; statistics availability; features not yet empirically useful |
| Existing eight fallback values +32-column expansion | Implemented; low-medium projection, medium pipeline work | Volatility needs at least two adjacent returns; partial means/flows can be biased; delayed anchors; weaker signed context |
| Existing masks/ages/coverage as fallback predictors | Implemented; medium preprocessing/audit | Preserve actual health through imputation; age null vs 0; source/era shortcut learning |
| New trailing risk, richer rolling/OI/context/moment/basis/metadata features | Not active V1; medium-high by item | Exact PIT/window/source/schema and parity work; see owner-specific PE-V2/H-V2 tables |

Full processing/model lifecycle and execution difficulty are in
[dual-pipeline design](dual-pipeline-design.md). Changing feature derivation/window behavior
is not allowed as a silent r2 config change: unimplemented formulas go to V2, not V1 columns.

## 3. Model-specific usefulness, compatibility and uncertainty

### Core price/liquidity/flow

Return/volatility/range are scale-relative. Quote volume is log-scaled but remains sensitive
to nominal price and market-growth regime; volume ratio/distance/imbalance are relative but
depend on observed-window coverage. These concerns do not force a new feature version before
V1 can run. Linear models use fold-local scaling; tree models use native numeric/NaN policy.
No stationarity guarantee is made by a log transform.

For direction/return, pressure and momentum inputs are plausible hypotheses, not confirmed
signal. For risk, volatility/range/activity are plausible hypotheses; returns/imbalance retain
signed market context. Including short and longer windows is a compact starting choice.
Phase 4 may remove a family/window per model/horizon before metrics with recorded reasons;
subsequent ablation must follow a declared development-only protocol.

### Trade activity versus aggTrades

`trades` here means the PT1M namespace of aggregate-event statistics, not keeping raw
individual-trade or aggTrade files in Phase-3.5 output. Aggregate event count differs from
underlying native trade count, obtained when source ID ranges support it. Candle trade_count
alone does not reproduce aggregate size extrema/means or all seven feature values.

Thus Historian may read bounded aggTrade archives to compute reusable statistics, then
remove recoverable scratch according to its existing lifecycle. CORE21 consumes only the
statistics-derived values/health. CORE14 training can start without making that entire
statistics history a universal feature requirement; canonical 3.5 acceptance remains governed
by its own spec and is not silently weakened here.

### Sparse and context inputs

Funding and OI must not be bundled as one mandatory derivatives switch. Sparse batch c=0.75
is a categorical mapping, not “25% of funding payments absent.” Funding prediction input
and future payment accounting in strategy/backtest are independent responsibilities.

Nominal OI changes can compare observations farther apart than h minutes; context returns
can use a stale prior endpoint even if latest age is recent. Existing companions cannot prove
both endpoint ages/effective intervals. Excluding these from default V1 is a bounded design
choice, not an assertion current implementation violates its documented last-known semantics.

Raw OI and value-age fields are rejected for these default contracts due to redundancy/scale
and weak necessity. They are not globally illegal; a future documented challenger can review
them, with proper units/source availability/version and development evidence.

## 4. Health, diagnostics and forbidden columns

Primary uses selected CORE14/21 f values; corresponding m/a/c are required assessor inputs.
Fallback uses ROBUST8 f/m/a/c predictors and validates their domain. Health predictors can
learn source/era artifacts, so Phase 4 must report material time/coverage segments; do not
select a calendar or health threshold from locked OOS.

`fc__return`, `fc__volatility`, `fc__range`, `fc__liquidity`, `fc__flow`,
`fc__trade_activity`, `fc__funding`, `fc__open_interest`, `fc__market_context`,
`fc__calendar` are diagnostic-only in these proposals. All `sq__*` are audit-only.
No `quality_tier`, `gap_profile`, instrument ID, base/variant/scenario ID, trace/lineage,
target, entry/exit/execution-price, label_end_time or future outcome is a predictor.
Decision_time/anchor_time validate availability/anchor but are not numeric predictors.

Schema mismatch, inconsistent masks/nonfinite observed values, negative known ages,
coverage outside [0,1], future/missing anchor and model/artifact failures are invalid
inputs/errors, not training examples “repaired” by zero-fill or automatic fallback.
No new rule allows a model to ignore global source/domain invariants.

## 5. RiskPersistence: useful idea, not a valid current mapping

Label risk is `sqrt(sum(r_i^2))` across h future adjacent log returns from h+1
minute execution-proxy prices, default minute VWAP. `vol_h` is population stdev of
at most h−1 past close returns. They differ in window length, aggregation and price proxy;
both being dimensionless does not make them interchangeable. A multiplier sqrt(h) does
not recover the exact trailing target analogue in general.

For V1, record exact RiskPersistence as DEFERRED and retain TrainMedianRisk, Ridge,
Elastic Net, LightGBM/XGBoost candidates. Requesting persistence without a valid explicit
mapping remains `RISK_PERSISTENCE_FEATURE_INVALID`. Do not silently use median under the
persistence name. PE-V2-01 proposes a real trailing-risk feature using existing 1m candles;
it needs PredictEngine feature/window/version work, **not a Historian change**.

## 6. Development confirmation required before freeze

Minimum useful checks for selected inputs only:

1. Actual record availability after PIT/source precedence, actual schema/config versions.
2. Counts pass/fail proposed rules jointly by role/horizon and material time segment.
3. Missing/age/coverage summaries sufficient to distinguish 120/300-second policy limits;
   flags for large persistent missing/stale segments, not a perfection audit of every hole.
4. CORE21 incremental eligible population vs CORE14; if no meaningful trade coverage,
   choose CORE14 or defer CORE21 with evidence rather than fake/impute primary values.
5. Fallback counts/support and actual conditions. No need to simulate gaps in canonical
   Phase 3.5 export; later research augmentation must be separated/versioned if requested.

No check above reads targets or establishes predictive usefulness. Fold support, ablation,
calibration, cost-aware results and production conditions are Phase 4–6 gates.
