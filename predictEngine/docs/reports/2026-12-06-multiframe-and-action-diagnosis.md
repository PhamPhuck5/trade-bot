# Multiframe experiment and prediction/action diagnosis

Research date: 2026-12-06 Asia/Saigon. No deployment, production selection or OOS
opening. User explicitly deferred incidental hardening and broad review loops.

## Completed multiframe experiment

- Checked BTC/ETH/SOL source supplies 304,860 completed minutes per asset.
- 404 static features at 1/5/15/60/240/1440/10080-minute scales; three causal
  sequence branches have 27 observed-value channels each plus missing masks.
- 60,971 five-minute development decisions. Nine expanding folds train from
  25,632 through 57,804 eligible decisions, with a 1441-minute purge.
- All 63 native bundles were fitted and CPU-reload checked: 27 LightGBM, 27
  XGBoost and nine joint multiresolution TCN. TCN predicts60/240/1440m jointly.
- Same execution accounting, initial1000 USDT, fee.0005/side, adverse slip.0001
  (stress.0003), observed funding, 1m marks and5m decisions. All27 configurations
  lost after costs; least negative was XGBoost60 conservative at-30.15290168 USDT.
- Independent actual-history request reconstruction matched404 features and all
  three sequence tensors. Warm CPU inference: about0.14–0.21ms LightGBM,
  0.85–1.04ms XGBoost,4.36ms jointTCN. Raw seven-day request build about0.86s.
- Final focused command `.venv/Scripts/python.exe -m pytest tests/research_multiframe_v3 -q`
  passed6tests in42.93s. No broad legacy suite or hardening sweep was repeated.

## Diagnosis requested by the user

Read-only analysis reconstructed raw OOF outputs from the saved native weights,
separated calibration and action effects, and preserved all original outputs.
No models were retrained for this diagnosis and no existing policy was changed.

- All9 raw and calibrated return forecast groups had worse squared error than
  zero-return predictions. Calibrated return MSE was about2–33% worse than zero.
  Risk forecasts retained information: actual/predicted risk correlation0.37–0.72.
- Calibration slope was zero in27/81fold–horizon blocks; TCN60 had5/9. The
  output then equals a past mean offset, not a varying conditional prediction.
- Original endpoint classes use±15bps. AlwaysFLAT alone achieved86.13796% on
  5m matured financial-window rows. Endpoint direction is not account-state
  action utility and says nothing about a stop reached before the endpoint.
- A deterministic probe produced the sameUP label and+0.20% endpoint return for
  two synthetic paths, while actual account PnL was+0.7983 and-61.1273 USDT due
  to an adverse excursion and drawdown exit.
- A neutral-refreshed60m forecast held for239minutes in a minimal replay. Real
  XGBoost60 conservative episodes lasted14580,915,37910minutes. The last is26.33days.
- The optimizer buffers current turnover cost1.25× but uses an unbuffered future
  exit cost, creating aHOLD preference for small neutral positions. Fresh
  forecast availability also refreshes the expiry even when economic edge is absent.
- Controlled XGBoost60 conservative: original-30.1529; raw return/same risk and
  actor-14.7106; matched held-exit cost only-21.4851; no-edge original-horizon
  close-22.5501; raw return plus held-exit change-13.9448USDT. Actual execution
  fees/slippage/funding stayed unchanged. None of40non-oracle interventions was profitable.
- Three deliberately future-informed endpoint-oracle sanity cases are labelled
  as lookahead diagnostics and excluded from strategy comparisons. They are not
  admissible strategies or performance estimates.

The current bottleneck is return prediction/calibration, with a separate decision
design mismatch. Next research should align learned outputs with net LONG/SHORT
payoffs, path risk and planned exits; distinguish data freshness from usable
signal validity; and compareHOLD/REDUCE/CLOSE with consistent costs. Do not infer
that merely increasing model capacity or dropping calibration will solve it.

## Artifacts

Chat root: `C:/Users/ADMIN/Documents/Codex/2026-12-05/referenced-chatgpt-conversation-this-is-an`.
V3 artifacts under`outputs/multiframe-model-v3`: report-vi.html, results.json,
feature-inventory.json, serving-audit.json, models/, serving-code/ and serving.md.
Diagnosis under`outputs/prediction-action-diagnosis`: report-vi.html, diagnosis.png,
prediction-metrics.json, risk-metrics.json, label-audit.json, action-comparisons.json,
combined-comparisons.json, policy-probe.json, representative-original-trades.json,
and exact diagnostic scripts in code/. Source receipts include SHA256 files.

Deferred issues remain in`docs/research/action-model-v2-deferred.md` and output
deferred files. Minute VWAP/fractionalBTC, real feed latency, venue sizing rules,
and native research package admission remain limitations, not verified live behavior.
