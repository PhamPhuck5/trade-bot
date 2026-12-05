# Cost-aware actions and model research V2

Date: 2026-12-06 Asia/Saigon. Authorized by the user's request to try other models,
reconsider the action space, remove fixed 25%-of-capital allocation and rebuild
the research decision logic when appropriate. This is a new research version,
not a change to immutable Phase 5/5.5/6 publications or live admission.

## Problem and observable success

The previous h5 development replay earned 47.64 USDT before costs but paid
290.74 fees and 58.15 slippage at score threshold .10. Thresholds >=.30 never
traded. An arbitrary score and a discrete -1/0/+1 target do not express the
economic value of keeping, adding, reducing or closing an existing holding.
The 25% allocation was a separate diagnostic assumption, not a frozen strategy.

Success means an implemented, tested, executed comparison, with actual outputs
even if every candidate loses or stays in cash. No positive return is promised.
Attribution must separate prediction quality from decision/accounting changes.

## Scope and constraints

- Existing checked dataset `0aa3e6db161885506c93509b` and Phase-4 nine expanding
  folds. Preserve locked OOS start and state; use DevelopmentReader only.
- BTCUSDT USD-M perpetual; candidate horizons 5,15,60 minutes. No leverage or
  borrowing: absolute gross exposure <=1x equity is a safety ceiling, not sizing.
- Initial 1000 USDT, fee .0005/side, adverse slippage .0001/side; stress .0003.
- Original historical funding time/rate/mark is an ex-post settlement cashflow;
  retain received_time in lineage and never backdate it into a predictor.
- New work lives in `research_actions_v2`; do not loosen V1 admission, rewrite
  old receipts or interpret development results as locked-OOS profitability.
- Existing data, predictions and other chats' scratch remain untouched.

## Decision module

Forecast is a statistical return expectation plus horizon risk and availability,
not a BUY/SELL command. Account state includes current units, mark, equity and
peak equity. Choose a continuous target exposure x, not a fixed trade allocation:

    U(x) = mu*x - .5*lambda*sigma^2*x^2
           - (fee+slippage)*1.25*abs(x-current_exposure)
           - ((fee+slippage)+carry_reserve)*abs(x)

`carry_reserve = .0001*horizon_minutes/480` is an explicit conservative research
assumption, not a claim that future funding is known. Future exit costs are
reserved. Keeping an existing position does not pay another entry fee.

Risk ceiling is min(max_gross=1, daily_vol_target*sqrt(h/1440)/sigma), multiplied
by max(0,1-drawdown/drawdown_stop). sigma floor .0001. Optimize exactly over the
concave piecewise-quadratic objective: endpoints, 0, current exposure and any
stationary point in each sign interval. The explicit HOLD candidate is retained
only when it is inside the risk constraints. Do not invent a target grid.

Predeclared profiles:

| name | risk aversion | daily volatility target | drawdown stop |
|---|---:|---:|---:|
| conservative | 80 | .01 | .05 |
| balanced | 20 | .02 | .10 |
| opportunistic | 5 | .04 | .20 |

Actions are explained changes in position: WAIT, HOLD, OPEN_LONG/SHORT,
ADD_LONG/SHORT, REDUCE_LONG/SHORT, CLOSE_LONG/SHORT and REVERSE. Size is derived
from target exposure and account state. Valid but low-edge forecasts may HOLD;
stale forecasts beyond their horizon close exposure. A drawdown stop is latched
until that simulation account resets, and closes at the next observed fill.

## Execution and accounting

Unit holdings persist between fills; weighted average entry supports adding,
partial reduction and reversal. Fees charge actual executed turnover. Fill on
the next completed 1-minute VWAP, with adverse slippage. Respect original
availability; never fill using the decision bar before its completion.

Process marks, pending fills and historical funding deterministically. Do not
resize on every mark automatically. Keep capital/positions across model/fold
updates in a continuous run; close only at account end, an action, risk stop or
staleness. Independent monthly scenarios reset capital and positions.

Mark-to-market equity = wallet + units*(mark-average_entry). For a flat account,
initial + sum(-delta_units*fill_price-fee) + funding equals final wallet. Audit
all actions, fills, costs, sizes, exposure and equity. Fractional units are a
research approximation; no claim of order-book/partial-fill or liquidation fidelity.

Forecasts with available_time after decision_time are invalid, not delayed into
a different decision. If an explicit account end has no observable terminal
execution bar, do not retrospectively close at the last earlier price: retain
the live position, last-known equity and an incomplete result (current final
equity/net may be unavailable). Funding uses [start,end) and the quantity after
fills at an identical timestamp.

## Model experiment

Use only f__ and m__ columns plus a__/c__ for return_1m,vol_5m,range_1m,
log_quote_volume_1m. No label, entry/exit price, timestamp, IDs or source keys in X.
Evaluate Ridge, HistGradientBoosting and LightGBM mean+quantile forecasts. Risk is
separately estimated from past realized-risk labels; forecasts can be shrunk and
bias-corrected using only an inner chronological holdout from that fold's train.

Training is deterministic 5-minute UTC sampling, max 60000 rows per horizon,
uniformly subsampled if necessary. Validation predictions remain every minute.
Use last 14 train days as inner holdout with the existing 61-minute purge and
strict label_end_time cutoff. Learn imputation/scaling/calibration only there or
in the earlier inner train, as appropriate. Final model refits use only outer
train; freeze processing/config before outer validation. Fixed seed 42, one CPU
thread; save fit/calibration counts, cutoffs, parameters, environment and hashes.

Train selection also preserves prior embargo windows and the 61-minute gap.
Prediction features cover each full outer validation window; do not create an
artificial 61-minute forecast outage at every fold boundary just because a
label ends outside that fold. Score forecasting diagnostics only where labels
have matured inside their evaluation bound. Those future labels never enter
model fitting or action selection. Use anchor_time/health for prediction
eligibility, not future execution/outcome prices. Financial comparison ends at
2026-08-01 00:00 Asia/Saigon, matching the previous complete-funding report; the
last validation window is consequently partial and must be labeled as such.

Ridge alpha=100; train-only median imputation with missing indicators and scaling.
HGB squared_error: 80 iterations, rate .05, 15 leaves, min leaf 100, L2=10,
max_bins=63, no automatic random validation. LightGBM mean plus .1/.9 quantiles:
100 rounds, rate .05, 15 leaves, depth 5, min leaf 100, L2=10, one thread.
Shared risk head can use HGB on log(max(realized_risk,1e-8)); retain the larger
of its prediction, an inner residual floor, and calibrated quantile width where
available. Report interval coverage as empirical, not a formal risk guarantee.

Compare the three models/horizons under all three risk profiles. Include cash,
passive long, and a fixed-allocation reference only to attribute changes. Report
all trials, not just the best. Select no production winner from these already
researched development folds. If an adaptive model selector is included, its
choice must use strictly prior/inner evidence, never the outer fold being scored.

## Evaluation and delivery

Report net PnL, drawdown, turnover, costs, exposure distribution, action counts,
trade count, risk-stop/staleness events, and results by month/fold. Cash/no-trade
is not an eligible profitable trading strategy. Require nonzero-trade evidence,
cost stress, fold stability and complete accounting before calling a candidate
promising; this never substitutes for untouched OOS and paper validation.

Deliver a separate local report and machine-readable results under the original
chat's `outputs/action-model-v2`. Preserve the previous report for comparison.

## Primary references

- https://web.stanford.edu/~boyd/papers/cvx_portfolio.html (return/risk/trading costs)
- https://scikit-learn.org/1.7/modules/generated/sklearn.ensemble.HistGradientBoostingRegressor.html
- https://lightgbm.readthedocs.io/en/stable/Parameters.html

## Development replay execution

Run from the `predictEngine` directory. The four checked inputs are the
published dataset, the Phase-4 handoff, the original Historian export and
the previous capital report. The additional seal is from the prior h5
generation.

```powershell
$RunRoot = 'C:/Users/ADMIN/Documents/Codex/2026-12-05/referenced-chatgpt-conversation-this-is-an'
$env:OMP_NUM_THREADS = '1'
$env:OPENBLAS_NUM_THREADS = '1'
$env:MKL_NUM_THREADS = '1'
.venv/Scripts/python.exe -m predict_engine.research_actions_v2 `
  --dataset 'D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b' `
  --phase04 'D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea' `
  --historian 'D:/AIproject/historian/exports/198d7990-de7b-4866-b472-a33c206e8b01' `
  --prior "$RunRoot/outputs/local-capital-backtest/results.json" `
  --additional-seal 'D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220/oos-seal.json' `
  --cache "$RunRoot/work/action-model-v2" `
  --output "$RunRoot/outputs/action-model-v2"
```

The run used `--fit-only` first, followed by the full command using the same
cache. Set a new output directory for additional replays. The guarded reader
projected one development-only pass in 14-day chunks, wrote one Parquet
file per horizon, and kept execution observations in a separate projection.
The fit checkpoints contain one prediction Parquet and one SHA-256 receipt
per model, horizon and fold. Their keys cover the checked development
projection, fold manifest, configuration, data and model code, and package
environment.

Each available validation minute receives predictions from its own fold.
Eligibility uses a feature anchor no later than the decision and no more
than 120 seconds old, plus an available feature quality tier. A missing source
row produces no forecast. Forecast diagnostics require a healthy input and
strict label maturity at the evaluation cutoff. Forecasts and diagnostics are
stored for all nine complete Phase-4 windows, with a separate mask for the
financial window. The ninth financial fold stops July 31 at 17:00 UTC.
V2 processing uses the frozen dataset's forward VWAP return before costs.
The fitted risk output is already in horizon-return units. Ridge scaling and
median imputation, temporal bias and shrinkage and LightGBM interval offsets
use only the prescribed training populations.

V2, cash, passive long and the fixed-allocation controls share the
same checked 175,140 minute VWAP observations and the same fee, adverse
slippage and historical funding assumptions. The fixed control follows the
optimizer's direction on its own state, uses a 25% target on fresh
entries/reversals, and retains units for same-direction actions. The
control still exits on closures, stale signals and drawdown stops. The
passive reference starts with an explicit 1× opening order. It retains
units subject to a reduction-only correction when gross exposure drifts
past 1×. The cash reference stays flat. The older frozen report applies its
original threshold and fold-boundary liquidation conventions.

The four BTCUSDT funding shards match the dataset's original Historian
manifest. They contain 366 April–July settlement slots, 365 of which enter
the replay window. Source settlement time, price, rate and receipt time
are preserved in the audit. Settlement events are supplied only after
forecasts have been computed. The fixed fee is a research assumption.
Fractional BTC and completed-minute VWAP are execution approximations.
Exchange queue, partial fills, lot constraints, actual fee tier and
liquidation are outside this replay.

The deliverables are `report.html` in Vietnamese, `equity.png`,
`results.json`, `audit-traces.json` and `period-metrics.csv`. Account
equity and funding are independently reconstructed from signed fill deltas.
Cash and zero-trade outcomes are excluded from profitable-strategy counts.
Neither OOS nor paper or live operation is part of this evaluation.

### Observed outcome

All 81 forecast units completed with 20,160 outer rows per unit. Outer
training samples ranged from 25,908 to 58,080 rows. The elapsed sum over
model fit and prediction units was 336.76 seconds, plus 110.23 seconds
for 27 shared risk fits. The full financial replay used the existing
prediction cache and took 923.29 seconds, including all cost-stress and
month-reset scenarios and representative trace capture. For each horizon,
70,056 of the 175,139 finance-window minutes were rejected by the V2
feature health check. Every minute had a source feature row.

The nine five-minute V2 combinations made no trades. Seventeen of the
eighteen trading combinations lost money. The sole net-positive
continuous combination was LightGBM at 60 minutes with the opportunistic
profile. Net PnL was +17.35 USDT after 34.97 in fees, 6.99 in slippage and
0.22 in funding outflow. Maximum drawdown was 3.42%, with 406 fills and
36 completed directional trades. It earned +10.53 USDT under 3 bp
slippage. The forecast-matched 25% control for the same profile earned
+10.85 and +12.84 respectively, with drawdown of 0.97% and 0.93%.
Continuous sizing led that match at base cost and trailed at stressed
cost. Only two folds contributed completed trades for the continuous
positive combination. Fold 4 lost 11.03 USDT and fold 7 gained 28.38
USDT. The concentration limits how far the result can inform selection.
Cash ended at 1,000 USDT. Passive long ended at 918.40 USDT.

The SHA-256 identities of the delivered files follow. Both source seals
retained SHA-256 `7958c8f4004fff549069302f838669d9f2695902914e90a2a0f58cec58938a99`.

| File | SHA-256 |
|---|---|
| `results.json` | `140c0e3e5093dfc5869d9a9be49145bf5011f8d63ae09426dae9421384e62acc` |
| `report.html` | `1361e703e6302daa20290c1b21bc2124664ebcb5ab88e27cc94b76a2ede81fc4` |
| `equity.png` | `b6b2c973f7a1148feef7f1f26c4abb13649f94efcbe5b692e8141d8a8c71abb8` |
| `period-metrics.csv` | `373ee634434661b3000f3987fbf2c049406f02d05877cdf5252c532fd75263ae` |
| `audit-traces.json` | `043dc15bb029901493d7495bb2d9e10dda32232feade22155841db734c64039d` |
