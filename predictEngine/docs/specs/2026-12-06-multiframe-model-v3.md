# Multiframe model experiment V3

User steering on 2026-12-06: prioritize substantially richer multiframe/long-history
features and stronger models that can be loaded for inference. Do not spend this
research stage on incidental hardening/review loops; record those for later.
Ridge is a historical reference, not a new candidate. Existing V2 results stay intact.

## Deliverable and scope

Implement and execute a local research comparison, including actual richer feature
values, fitted models, reloadable inference artifacts and portfolio outcomes.
Keep the existing continuous position/cost accounting; do not restore fixed 25% sizing.
Use a distinct `predict_engine.research_multiframe_v3` namespace and a new config.
Outputs: original chat `outputs/multiframe-model-v3`; cache: `work/multiframe-model-v3`.
No source-data rewrites, existing artifact overwrites, OOS opening, exchange orders,
remote deployment, merge or push. Actual financial outcomes may all be negative.

The current frozen feature dataset has 38 values plus masks/quality metadata and
lookback <=60 minutes, not a ready 7-day feature matrix. Historian exports contain
authoritative 1-minute candles/statistics for BTC, ETH and SOL; the derived-candle
repository already defines aggregation. Reuse that closed-bar meaning to build a
separate rich feature pack, rather than claiming higher frames already exist in the
export. Do not start Docker or rebuild Historian to get these research inputs.

## Inputs and time

Source dataset and Phase-4 handoff remain `0aa3e6db161885506c93509b` and
`62cc731ed40ac53f86d513ea`; use their verified manifests and nine expanding folds.
Historian export `198d7990-de7b-4866-b472-a33c206e8b01` supplies checked candles,
statistics and ex-post funding. Use only projected market rows before the locked
OOS start; a Parquet predicate must precede materializing any market values from
an overlapping monthly file. Keep import/receipt timestamps in lineage. Historical
market reenactment assumes a completed minute is available at its completion;
this does not prove real feed latency. Funding with October receipt must not enter
April-July predictors; keep actual funding solely in settlement cashflows.

Financial interval stays 2026-04-01 02:01Z through 2026-07-31 17:00Z. Decisions
on five-minute UTC boundaries (first eligible boundary after start), fills/marks
on completed one-minute VWAPs. Source features and label clocks are separate.
Use guarded development VWAP observations for consistent execution and targets.

Forecast horizons are 60, 240 and 1440 minutes: use next-minute entry VWAP and
horizon+1-minute exit VWAP, arithmetic forward return, and root-sum-squared
adjacent completed-minute proxy-price log returns (VWAP in this dataset) for realized risk. Keep the 60-minute label
formula comparable to labels/targets.py. Vectorize longer labels; no giant
sliding-window materialization. Training labels must finish strictly before the
fold cutoff. Use a conservative 1441-minute purge for all new horizons and the
existing prior embargo windows. Inner tail is the last 14 outer-train days with
the same purge. Labels are never eligibility criteria for validation forecasts.
Only matured labels inside the diagnostic bound are scored. Financial data plus
24h label support remains before the locked OOS; do not read sealed rows.

## Feature pack

Use completed history at 1,5,15,60,240,1440 and 10080-minute scales. Build useful
features, not duplicate columns merely to inflate the count. Include trailing
returns, realized variation/volatility, ranges/body/wicks, relative volume and
trade intensity, VWAP distance, taker flow where genuinely observed, trend/EMA
distances, volatility compression, breakout/location and BTC-relative ETH/SOL
momentum/correlation. Explicitly report actual feature names/count, coverage,
history footprint and source fields. Retain missing masks; do not fabricate OI,
aggregate-trade statistics or market observations. No outcome prices/labels,
timestamp IDs or future-completed higher-frame bars in predictors.

Tree models see the rich static pack including lag/state features. The temporal
model consumes three completed-bar sequences: 96x1m, 96x15m and 42x4h (up to
7 days), with cross-asset OHLCV/flow transformations and masks, plus static features.
Keep base arrays and gather windows per batch; never allocate N x sequence x all
features. All imputation/normalization is fitted before validation. Five-minute
training cadence matches inference cadence; retain all eligible training rows
(a documented deterministic cap only if memory actually requires it).

## Models and serving

Candidates: a larger regularized LightGBM, GPU XGBoost, and a multi-resolution
causal TCN. No Ridge fit or grid search. Freeze one sensible config per family,
save it, and use only the inner time tail for iteration/epoch selection and
bias/shrinkage/uncertainty calibration. Final fits use outer train only.

Suggested bounded capacities: LightGBM mean up to 600 trees, 63 leaves, depth8,
rate .03, leaf100, L2=10, subsample/feature fraction .8; uncertainty quantile/risk
heads may use smaller tree counts. XGBoost hist/cuda up to 800 trees, depth6,
rate .03, child30, L2=10, row/column fraction .8. Early stop on inner tail,
then refit with selected count. TCN: three 32-channel residual causal branches,
kernel3 with dilation1/2/4/8, temporal pooling plus static MLP and joint mean/log-risk
heads for three horizons. Dropout .1, AdamW lr1e-3, <=12 epochs, inner early-stop
patience3, batch128/256 as memory permits. Seed42, bounded CPU threads. These are
starting declared configs, not mandatory parameters if a concrete measured fit
or serving constraint requires adjustment; record the reason before outer scoring.

For each family save native model/checkpoint, preprocessing and exact feature
order/config. Provide a local load-and-predict interface/CLI, not a new HTTP/OMS
service. Verify reload reproduces offline predictions on actual development
examples; measure CPU inference latency, model size and memory on this machine.
GPU training must still allow CPU inference. TCN weights-only loading, no hidden
dependency on training data or future outcomes. Report concrete serving limits.

## Economic evaluation and effort budget

Use the tested research_actions_v2 Forecast/MarketBar/FundingPayment/PolicyConfig
and simulate. Initial1000 USDT, fee .0005/side, slip .0001/side; stress .0003/side
with explicit recalculated decision costs. Same three conservative/balanced/
opportunistic profiles as V2. Executed gross <=1x, temporary mark drift corrected
at next executable bar. Dynamic OPEN/ADD/REDUCE/HOLD/CLOSE/REVERSE remains default.
Report all 27 model/horizon/profile configurations, cash/passive, old V2 reference,
continuous and independent monthly outcomes, costs/DD/trades/actions/size and
stress. An optional strong LightGBM60 short-feature ablation is useful only if
it is cheap relative to the main run. Do not let ablations block the main result.
No-trade is not profitable strategy evidence. Development selection is exploratory.

Required checks are narrow and meaningful: future-price perturbation cannot change
past features; closed higher-frame alignment; label maturity/purge; actual model
fit and reload parity; signed fill/funding accounting. Reuse existing verified
accounting and original V2 test evidence. Do not restart broad review, cache
hardening or edge-case sweeps. Record incidental issues in a deferred-work file,
linked from the report. Correct anything that actually corrupts the current run.

Freeze/capture producer, preprocessing, config and source hashes before expensive
fits; checkpoint models/predictions per fold so report fixes do not retrain.
Limit reads and memory: about 3.5GB RAM is currently free, GPU RTX4050 has6GB.
XGBoost CUDA training was actually smoke-tested; PyTorch2.11.0+cu128 is installing.

Deliver a Vietnamese HTML report, standalone chart, compact results JSON,
representative auditable fills/actions, feature inventory and inference examples.
Show every candidate, not only the best, and distinguish fit/run verification,
historical assumptions and unknown live/paper readiness. Commit research source,
tests/config/docs locally; preserve existing V2 output unchanged.
