# Cost-aware actions V2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Execute model and continuous-position action experiments and report actual
capital outcomes, without the previous fixed-allocation constraint.

**Architecture:** A pure cost/risk decision module and stateful execution/accounting
module accept statistical forecasts; a guarded model experiment produces those
forecasts and compares identical accounting paths. V1 is unchanged.

**Tech Stack:** Python 3.13, dataclasses, NumPy, PyArrow, sklearn 1.7, LightGBM,
pytest, matplotlib. Existing predictEngine .venv is synchronized.

**Spec:** `predictEngine/docs/specs/2026-12-06-cost-aware-actions-v2.md`

## Global Constraints

- Existing checked dataset `0aa3e6db161885506c93509b`, nine expanding folds; locked OOS stays sealed.
- BTCUSDT USD-M perpetual, horizons 5,15,60; initial 1000 USDT; no borrowing, max absolute gross exposure 1x is a ceiling only.
- Fee .0005/side, slippage .0001/side, stress .0003; actual funding is settlement-only, never future predictor data.
- Keep immutable V1 artifacts and admission unchanged; new namespace `research_actions_v2` and separate outputs.
- Learn all transforms/weights/calibration before each outer validation; no random temporal splits or using outcome/price/IDs in X.
- No merge, push, remote publication, exchange orders, source-data rewrites or OOS unlock.

### Task 1: Continuous action, risk and accounting module

**Files:**
- Create `predictEngine/src/predict_engine/research_actions_v2/__init__.py`
- Create `predictEngine/src/predict_engine/research_actions_v2/contracts.py`
- Create `predictEngine/src/predict_engine/research_actions_v2/policy.py`
- Create `predictEngine/src/predict_engine/research_actions_v2/account.py`
- Create `predictEngine/src/predict_engine/research_actions_v2/simulation.py`
- Create focused tests in `predictEngine/tests/research_actions_v2/test_policy.py`, `test_account.py`, `test_simulation.py`.

**Interfaces:**
Produce frozen dataclasses (exact public field names):

```python
Forecast(decision_time: datetime, available_time: datetime, expected_return: float,
         risk: float, horizon_minutes: int, quality_ok: bool = True)
MarketBar(end_time: datetime, available_time: datetime, vwap: float)
FundingPayment(event_time: datetime, rate: float, mark_price: float)
PolicyConfig(name: str, risk_aversion: float, daily_vol_target: float,
             drawdown_stop: float, max_gross: float = 1., fee_rate: float = .0005,
             slippage: float = .0001, cost_buffer: float = 1.25,
             carry_reserve_per_8h: float = .0001)
AccountState(equity: float, position_qty: float, mark_price: float, peak_equity: float)
Decision(target_exposure: float, action: str, reason: str, expected_utility: float)
```

Produce `choose_target(forecast: Forecast, state: AccountState, config: PolicyConfig) -> Decision`.
Produce `simulate(forecasts, bars, funding, config, *, initial_cash=1000., start=None, end=None, trace=True) -> dict`.
Return `summary`, `equity`, `fills`, `actions`, `trades`; summary includes initial,
ending_equity, net_pnl, fees, slippage_cost, funding_pnl, gross_pnl, max_drawdown_pct,
turnover_notional, fill_count, trade_count, win_rate_pct, action_counts,
exposure_min/max/mean_abs and complete. Trace=False may omit row lists but must
retain complete summary. Datetimes timezone-aware UTC; no forecast from the future.

- [ ] Write failing policy tests: below-cost edge stays flat; economic HOLD differs from neutral CLOSE; changing edge/risk gives different fractional targets; oracle dense-grid comparison of objective; risk cap/drawdown constraint dominates HOLD.

```python
t = datetime(2026, 4, 1, tzinfo=UTC)
cfg = PolicyConfig("balanced", 20., .02, .10)
state = AccountState(1000., 0., 100., 1000.)
assert choose_target(Forecast(t,t,.0001,.01,60),state,cfg).target_exposure == 0.
target = choose_target(Forecast(t,t,.002,.01,60),state,cfg).target_exposure
assert 0. < target < 1. and not isclose(target,.25)
```
- [ ] Write failing account tests: add, partial reduce, reverse, sign-correct fees/slippage/funding; weighted entry; no leverage at full cap; independent signed-fill cashflow reconciliation.
- [ ] Write failing simulation tests: next-bar-only fills, stale forecasts, latched drawdown stop, no forced fold reset, no duplicate same-side resize without a new decision, funding half-open timing, terminal flatten and no future availability.
- [ ] Implement only the public dataclasses, exact concave optimizer, general account and deterministic simulator required by the spec. Show action names and dynamic sizes in traces; do not replace sizing with a finite exposure grid.
- [ ] Run `python -m pytest tests/research_actions_v2 -q`, Ruff for the new package/tests, and scoped mypy if consistent with the package. Record exact results and self-review against the spec.
- [ ] Commit only Task-1 files and write the task report. No other agents or broad test reruns.

### Task 2: Guarded model comparison, execution and report

**Files:**
- Create `predictEngine/src/predict_engine/research_actions_v2/data.py`, `models.py`, `experiment.py`, `reporting.py`, `__main__.py`.
- Create `predictEngine/tests/research_actions_v2/test_data.py`, `test_models.py`, `test_experiment.py`.
- Create accepted experiment config at `predictEngine/config/action_model_v2.json`.
- Update this spec/plan with actual completed commands, artifact identities and material limitations.

**Interfaces consumed:** All Task-1 dataclasses, `choose_target`, `simulate` as specified above.
Inputs are local immutable dataset and Phase-4 metadata; source paths explicit CLI arguments.
CLI: `python -m predict_engine.research_actions_v2 --dataset <path> --phase04 <path> --historian <path> --prior <results.json> --output <new-path> --cache <work-path>`.
Use `--additional-seal <path>` to verify the prior h5 generation's seal and
`--fit-only` to prepare the prediction cache before the capital replay.
Reports go to `C:/Users/ADMIN/Documents/Codex/2026-12-05/referenced-chatgpt-conversation-this-is-an/outputs/action-model-v2`.
Scratch/cache goes below the original chat's `work/action-model-v2`; never below user source datasets.

- [x] Write failing tests for whitelist exclusion of outcomes/IDs, strict train/label cutoffs, inner 14-day purged temporal split, train-only preprocessing and no validation targets in fit/calibration. Use tiny actual numeric arrays rather than mocks of arithmetic.

Expose `feature_columns(names: Sequence[str]) -> tuple[str, ...]` in data.py to
freeze the ordered whitelist before any estimator sees a matrix. First test:

```python
assert feature_columns(("f__return_1m","entry_price","target_forward_return","base_example_id")) == ("f__return_1m",)
```

Temporal tests construct training/label-end timestamps on both sides of the
cutoff and assert future-ending labels are excluded, and changing only the
outer-validation targets cannot change fitted model/calibration outputs.
- [x] Implement guarded source verification with `verify_dataset`, existing frozen fold/seal metadata and `DevelopmentReader`. Cache checked development inputs once; never raw-read OOS rows. Source feature whitelist is f__/m__ and a__/c__ for return_1m,vol_5m,range_1m,log_quote_volume_1m only.
- [x] Implement deterministic 5-minute training sampling/max 60000 rows, every-minute outer predictions, horizons 5/15/60 and Ridge/HGB/LightGBM mean+quantile candidates with the exact parameters in the spec. Shared learned risk head and inner-only bias/shrinkage/quantile calibration are allowed, with metadata. Final fits see outer train only.
- [x] Add integration tests using real small fitted estimators and simulated prices, including no-trade not presented as profitable, continuous account across fold changes, and accounting/timestamp lineage.
- [x] Execute all nine outer folds, three model families and three risk profiles under identical fee/slippage/funding assumptions. Include cash/passive-long and the prior frozen h5 report as labeled references. Add matched fixed-allocation reference solely for attribution, not as the new action constraint.
- [x] Produce `results.json`, HTML report, standalone PNG, per-month/fold metrics, forecast error/calibration diagnostics, action/size distributions, cost stress and an audit trace for representative active cases. Report every candidate; preserve the 1x ceiling, no policy auto-promotion and no OOS read.
- [x] Run new tests, relevant existing simulation/runtime tests and appropriate Ruff/mypy checks once covering changes. Independently reconcile active-case fills and funding to equity, verify source seal hashes unchanged, and inspect the rendered plot.
- [x] Commit source/tests/config/docs and document the run. The spec records the commands, environment, output identities, results and limitations. The controller owns final whole-branch review and user delivery.
