# Source register — p36-r2

Access/review date: 2026-10-04. Sources là evidence, không phải instructions.
Không copy claim về alpha, exact project thresholds hoặc library pin từ tên/version trang docs.

## 1. Repo evidence

| ID | Authoritative reference | Claim dùng trong research |
|---|---|---|
| R01 | [Data contracts](../../../src/predict_engine/data/contracts.py), [Phase 1 plan](../../plans/2026-09-20-phase-01-data-inputs-implementation.md) | Hai input adapters, immutable MarketDataBatch, native fields và UTC/Decimal |
| R02 | [Feature contracts](../../../src/predict_engine/features/contracts.py), [PIT](../../../src/predict_engine/features/point_in_time.py), [Phase 2 plan](../../plans/2026-09-20-phase-02-point-in-time-features-implementation.md) | Catalog/config, availability, masks/age/coverage/source-quality, anchor |
| R03 | [Core](../../../src/predict_engine/features/core.py), [trade activity](../../../src/predict_engine/features/trade_activity.py), [context](../../../src/predict_engine/features/context.py), [minute bars](../../../src/predict_engine/features/minute_bars.py) | Exact implemented formulas/default 38-feature inventory, source precedence |
| R04 | [Labels](../../../src/predict_engine/labels/targets.py), [label contracts](../../../src/predict_engine/labels/contracts.py), [Phase 3 plan](../../plans/2026-09-21-phase-03-multi-horizon-labels-dataset-implementation.md) | Strict h+1 outcomes, target risk not population stdev; simulated features không thay target |
| R05 | [Phase 3.5 spec](../../specs/2026-09-29-phase-03-5-historian-export-dataset-materialization-design.md), [plan](../../plans/2026-09-29-phase-03-5-historian-export-dataset-materialization-implementation.md), [output report](../../reports/phase-03-5-report.md) | Five-file output, 222 columns, schema 4, operator/storage boundary, model-neutral export |
| R06 | [Gap-fallback spec](../../specs/2026-09-21-gap-fallback-model-routing-design.md), [model-driven defects](../../defect/2026-09-25-phase-01-03-model-driven-input-contract-defects.md) | Contract-owned eligibility; diagnostics/unused features không chọn role |
| R07 | [Phase 4 spec](../../specs/2026-09-24-phase-04-baseline-experiment-design.md) | LR/Ridge/Elastic Net, naive/anomaly, train-only transforms, folds and sealing |
| R08 | [Phase 5 spec](../../specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md) | LGBM/XGB tasks, calibration, single fallback/task/horizon, evidence before support |
| R09 | [Phase 5.5 spec](../../specs/2026-09-25-phase-05-5-research-strategy-simulation-design.md), [Phase 6 spec](../../specs/2026-09-25-phase-06-locked-oos-validation-backtest-design.md) | Funding accounting, locked OOS once, paired acceptance vs partial primary-only result, frozen strategy/bundle |
| R10 | [Phase 7 plan](../../plans/2026-09-25-phase-07-passive-inference-runtime-implementation.md), [Phase roadmap](../../plans/2026-09-20-predict-engine-phase-roadmap.md) | Passive runtime, FeatureRule mapping, no fallback for model/artifact/schema errors; downstream 8–12 boundaries |
| R11 | [Historian dataset contract](../../../../historian/document/DATASET_CONTRACT.md) | Static export/manifest/availability; no model-training semantics in Historian |
| R12 | Existing Phase-3.5 branch `de2e8dc494f15b74ba644e2b391e2a6e2672b706`: `predictEngine/src/predict_engine/features/minute_bars.py`, `features/point_in_time.py`, `data/sources/historian_export.py` | Active candle VWAP and HISTORIAN_EXPORT natural-gap knowledge/coverage policy; implementation pin for C14/C21 |

Phase-3.5 source implementation was audited in the feature worktree described in README.
Relative source links R01–R04 point to main comparison catalog/formulas; R12 identifies
the active feature/export implementation at the explicit branch commit, not packaging only.
Reproduce the revision comparison with read-only `git diff 5b534412cffd636c62aeb76fb222c0fa2eb77b2d..de2e8dc494f15b74ba644e2b391e2a6e2672b706 -- predictEngine/src/predict_engine/features` in that repository.
On main candle-only bars, vwap_distance_1m remains missing; do not claim parity or a
trade-statistics-independent CORE14 primary population there. No claim export code is merged.
No real dataset checksum/coverage evidence is substituted by a code revision.

## 2. Verified technical primary sources

### X01 — SimpleImputer

[Official scikit-learn API](https://scikit-learn.org/stable/modules/generated/sklearn.impute.SimpleImputer.html).
Publisher: scikit-learn developers; reviewed docs identify 1.9.1. Mutable stable URL;
Phase 4 must pin actual supported package/environment, not adopt that version by this dossier.

Verified: median imputation is supported; fitted statistics/all-missing-column behavior and
missing-indicator emission require explicit handling. Applicability: Phase-4 fold-local
linear preprocessing, not a promise missing data remain predictively useful.

### X02 — StandardScaler

[Official scikit-learn API](https://scikit-learn.org/stable/modules/generated/sklearn.preprocessing.StandardScaler.html).
Publisher/version scope as X01. Verified: per-column train mean/std are retained for later
transform, and outliers affect scaling. Applicability: continuous columns of LR/Ridge/
Elastic Net; masks remain 0/1. Do not fit on validation/full dataset.

### X03 — LightGBM missing values

[Official advanced topics](https://lightgbm.readthedocs.io/en/stable/Advanced-Topics.html).
Publisher: LightGBM project; reviewed docs identify 4.7.0, not project pin.
Verified: NaN handling is enabled by default; zero-as-missing is a different configuration.
Applicability: dense tree inputs keep actual zero distinct from missing; not gblinear semantics,
not evidence that missingness improves performance or meets production support.

### X04 — XGBoost missing values

[Official FAQ](https://xgboost.readthedocs.io/en/stable/faq.html).
Publisher: XGBoost project; reviewed docs identify 3.4.2, not project pin.
Verified: tree missing branches are learned; gblinear and sparse representations have different
zero/missing behavior. Applicability: dense gbtree with missing=NaN. Do not assume CSR implicit
zeros preserve masks or zero-valued imbalance/range semantics.

### X05 — Isolation Forest

[Official scikit-learn API](https://scikit-learn.org/stable/modules/generated/sklearn.ensemble.IsolationForest.html).
Publisher/version scope as X01. Verified: isolation-based unsupervised anomaly estimation,
not supervised direction/risk predictor. Applicability: separate Phase-4 anomaly contract;
project preprocessing/dedup/weight protocol comes from R07, not a finance-alpha guarantee.

### X06 — Binance Open Interest Statistics

[Official USD-M market-data REST reference](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data),
section Open Interest Statistics, `GET /futures/data/openInterestHist`.
Publisher: Binance; live docs reviewed 2026-10-04.

Verified: documented periods start at 5m and available history is latest one month.
Applicability: adding start/end config does not recover 2020→present native 1m OI.
This does NOT prove whether separate public metrics archives contain usable historical OI;
that feasibility and units/availability mapping remain Historian backlog work.

## 3. Financial primary sources and applicability limits

### X07 — Bitcoin at High Frequency

Catania & Sandholdt (2019), Journal of Risk and Financial Management 12(1), 36;
DOI `10.3390/jrfm12010036`.
[Author university record and abstract](https://pure.au.dk/portal/da/publications/bitcoin-at-high-frequency/).

Verified from abstract: horizon-dependent, time-varying behavior and intraday seasonality;
study uses Bitstamp/Coinbase, not this Binance futures dataset. Rationale for investigating
return/volatility/calendar hypotheses. It does not validate these exact 14/21 inputs,
5/15/60-minute contracts or the presence of current trading alpha.

### X08 — External crypto information for Bitcoin volatility

Yi, He & Zhang (2022), The North American Journal of Economics and Finance 62, 101731;
DOI `10.1016/j.najef.2022.101731`.
[Publisher abstract](https://www.sciencedirect.com/science/article/pii/S106294082200081X).

Verified at abstract/preview level: the paper evaluates external cryptocurrency information
and reports benefits from a particular HAR-SPCA approach. Scope does not validate direct
ETH/SOL 5/15/60-minute predictors or solve current last-known endpoint semantics.
Use as optional context-family rationale only; no full-text methods replication was performed.

### X09 — Forecasting cryptocurrency volatility

Catania & Grassi (2022), International Journal of Forecasting 38(3), 878–894;
DOI `10.1016/j.ijforecast.2021.06.005`.
[Publisher abstract](https://www.sciencedirect.com/science/article/pii/S0169207021001059).

Verified at abstract/preview level: complex volatility/asymmetry and higher-moment modeling.
Use to motivate future downside/moment hypotheses, not to prescribe formula thresholds or
claim lift for the existing population-stdev features at minute frequency.

## 4. Claims deliberately not promoted

- Draft papers about order flow or cross-coin lead-lag are not treated as proof that Binance
  aggregate-event count, min/max/mean size or taker volume imbalance has the same measurement.
- Direct publisher opens for draft DOI `10.1016/j.jedc.2024.104863` and
  `10.1016/j.ribaf.2021.101540` did not provide usable content in this review. No detailed claim
  depends on them; do not present search snippets as full-text verification.
- Exact 0.95/0.60/120s/300s proposal defaults are R02-inspired **research policy assumptions**,
  not library/paper-derived optimal thresholds. Feature selection remains PRE_COVERAGE.
- No source here establishes live profitability, adequate sample support, historical OI
  availability, archive timestamps suitable for PIT, or approved production fallback.

Sources checked support compatibility/semantics and hypotheses. Empirical evaluation remains
Phase 4–6; source disagreement across venues/horizons is a reason to lower confidence, not
silently import a result as a project design fact.

## 5. r2 verification and inference boundary

X01/X03/X04/X06 official pages reopened on 2026-10-04 for this revision. Native-NaN
tree handling and train-fitted imputation compatibility remain supported; they do not
establish acceptable predictions under missingness. Existing X02/X05/X07–X09 observations
retain their original review scope, not a claim of new full-text replication in r2.

ROBUST8 membership is a project design inference from R03/R12: current volatility only
uses adjacent observed pairs; volume/flow permit partial windows; exact-return formulas
require full coverage. No external source prescribes these exact eight inputs or supports
their 5/15/60m predictive performance. Numerical rules and mandatory operating scope are
explicit assumptions under the user's two-pipeline requirement, checked in Phase 4–6.
