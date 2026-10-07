# predictEngine Phase 5.5 Research Strategy Simulation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement deterministic development-only event study and stateful execution replay, freeze eligible policies, and persist honest partial/rejected real-data evidence for the accepted 2026 snapshot.

**Architecture:** Typed immutable development inputs feed a pure signal policy, event-driven ledger/accounting engine, event study, fold metrics and deterministic selector. A checked Phase 5 research adapter constructs development OOF inputs independently of the production loader; CLI publishes content-addressed artifacts and never opens locked OOS.

**Tech Stack:** Existing Python 3.13, Pydantic 2, PyArrow, NumPy, pytest, Ruff, strict mypy; no new runtime dependencies.

**Spec:** [Original Phase 5.5 design](../specs/2026-09-25-phase-05-5-research-strategy-simulation-design.md). Authoritative main SHA-256: `6b08d5201d406aef5c720e40b6b55dd24d1a362969519e295998d4160e0f56c1`. Copy the existing main file verbatim into this branch to preserve its r2 amendment; do not rewrite main's spec.

## Global Constraints

- OOS remains `SEALED/NOT_EVALUATED`; prediction, execution, funding, source, selector and report boundaries reject any materialized event reaching the sealed boundary with `LOCKED_OOS_ACCESS_DENIED`.
- No network/DB/exchange/Historian client, broker credentials or orders. Input lineage uses opaque identifiers/checksums, never URL/query/cursor/retry or archive conventions.
- Per-horizon discrete position; spot `{0,+1}`, derivatives `{-1,0,+1}`; immutable universe weights `1/N`, no leverage, stacking, compounding or renormalization.
- Shared threshold across instruments and roles; predeclared grid `(0.10,0.20,0.30,0.40,0.50)`; positive integer cadence, default 1 minute.
- Canonical `next_minute_vwap_v1`: decision t fills bar [t,t+1m) when complete; delay stress shifts whole minute bars. No close fallback or forward-filled fill.
- Expiry is decision+horizon+1 minute (plus explicit execution delay); valid updates reset expiry, failures hold only until existing expiry. Never auto-route failed primary to fallback or unsupported gap to primary.
- Cost = abs(q_after-q_before) * round_trip_bps / 2 / 10,000; base 10 bps. Label safety margin 5 bps is not charged. Constant-notional market PnL and equity starting 1.0.
- Funding = -q * rate on held interval; missing required payment evidence is `FUNDING_DATA_UNAVAILABLE`, never implicit zero. Predictor funding is not payment data.
- Development OOF only; all roles and transitions required for full paired handoff. Natural and simulated scenarios are separate paths; never combine variants into capital.
- Selection: highest median fold daily net return, then equivalence-tolerant lower drawdown, lower turnover, higher threshold, canonical config. Persist losers and failed support.
- Immutable eight-file publication per spec ?11, canonical JSON and versioned typed Parquet, checksums, content addressing, no overwrite.
- Stable failures and outcomes use exact spec ?12 strings. Contract violations raise `SimulationError.code`; expected research outcomes are persisted.
- Preserve original data/models/config/gates; no Phase 5 retraining or retrospective promotion. Use explicit diagnostic status if upstream bundle is rejected or evidence missing.

## Execution rulings

1. User requested implementation of the existing design; no replacement design or renewed design approval is needed.
2. No implementation plan existed. This new plan implements the unchanged original spec.
3. Real h5 has predictive PASS but resource-rejected bundle. Research-only checked OOF replay is diagnostic and never creates an eligible Phase 6 handoff from this source. h15/h60 fail predictive prerequisite.
4. Funding predictor columns are insufficient payment evidence. Default perpetual run requires funding; missing payment coverage must invalidate net economic eligibility while retaining explicit omissions/diagnostics.
5. Within a path, holding interval is [successful fill time, successful closing fill time). At a shared timestamp mark prior exposure, execute fills, then accrue funding on resulting exposure. This gives deterministic half-open funding semantics.
6. Fold fusion constants must come only from that fold's training rows, using the unchanged Phase 5 fixed-half formula. Accepted UNCALIBRATED roles retain raw Direction probabilities; CALIBRATED roles use prior-fold-only cross-calibrated OOF with explicit warmup handling. Do not use final models or full-development calibration/constants to reconstruct early OOF.
7. Current source/data range starts 2026; reuse accepted snapshot/folds and report scope. Do not download full history or regenerate dataset.

---

### Task 1: Typed simulation contracts, guarded inputs and signal policy

**Files:**
- Create `src/predict_engine/simulation/__init__.py`, `contracts.py`, `inputs.py`, `policy.py`.
- Create `tests/unit/simulation/test_contracts_policy.py`, `test_inputs.py`.

**Interfaces:**
- `SimulationError(code: str)` exposes .code.
- Frozen typed models: `SimulationConfig`, `PolicyConfig`, `PredictionEvent`, `ExecutionBar`, `FundingEvent`, `FundingCoverage`, `DevelopmentFold`, `ReplayInputs`, `InputLineage`.
- `SimulationConfig`: horizon, universe tuple, threshold_grid, cadence_minutes=1, execution_delay_minutes=0, round_trip_cost_bps=10, funding_required=True, selection/support bounds and numeric tolerance, version strings. Default support: 5 folds, 5 calendar days/fold, 100 predictions/fold, 10 completed trades/fold, coverage .05, 100 predictions/mandatory instrument or fallback condition. Default equivalence tolerance 1e-12, accounting atol 1e-10. Freeze before metrics.
- `PredictionEvent`: decision_time, available_time, fold_id, instrument, market_type, horizon_minutes, path_id, role, status, fused_score (optional), condition tuple, warnings tuple, base_example_id, variant_id; no mutable transport config.
- `ExecutionBar`: instrument, bar_start, available_time, vwap optional; canonical duration one minute. `FundingEvent`: instrument, event_time, available_time, rate, opaque source_ref. `FundingCoverage`: instrument, start, end, complete, opaque source_ref.
- `DevelopmentFold`: fold_id, train_end, validation_start, validation_end, sealed_start. `ReplayInputs`: fold, horizon/path, predictions, bars, funding, funding_coverage, lineage.
- `validate_inputs(inputs: ReplayInputs) -> None`: deterministic order, duplicates, fold membership, future availability, horizon/path agreement, finite numbers, UTC/minute-aligned decisions, protected end, known universe. Empty inputs are support outcomes downstream.
- `target_intent(event: PredictionEvent, threshold: float) -> int | None`: None means hold-to-existing-expiry, zero is a valid flatten. Unsupported market is explicit outcome. SUSPICIOUS warning stays attached.

- [ ] Write tests first. Example:
```python
def test_derivative_threshold_and_spot_negative(signal):
    assert target_intent(signal(score=.2), .2) == 1
    assert target_intent(signal(score=-.2), .2) == -1
    assert target_intent(signal(score=-.2, market_type="spot"), .2) == 0
    assert target_intent(signal(status="NO_PREDICTION", score=None), .2) is None
```
Also test failure statuses with a stale/non-null score cannot open, malformed policy/NaN rejected, locked-OOS input bars/funding rejected, swapped paths/duplicate decisions rejected, future prediction availability => FUTURE_FILL_LEAKAGE_DETECTED. Frozen UTC domain models must follow existing FrozenModel conventions.
- [ ] Run focused tests and retain RED evidence before creating production modules.
- [ ] Implement these exact interfaces, minimal validation and documented stable failures.
- [ ] Run focused GREEN, Ruff and mypy on package; commit only Task 1 files.
```powershell
uv run --no-sync pytest tests/unit/simulation/test_contracts_policy.py tests/unit/simulation/test_inputs.py -q
uv run --no-sync ruff check src/predict_engine/simulation tests/unit/simulation
uv run --no-sync mypy src/predict_engine/simulation
git add src/predict_engine/simulation tests/unit/simulation
git commit -m "feat(predict-engine): add guarded strategy simulation inputs"
```

### Task 2: Stateful execution accounting and independent event study

**Files:**
- Create `simulation/accounting.py`, `ledger.py`, `simulator.py`, `event_study.py`.
- Create `tests/unit/simulation/test_accounting.py`, `test_simulator.py`, `test_event_study.py`.

**Interfaces:**
- `simulate(inputs: ReplayInputs, policy: PolicyConfig) -> ReplayResult`; define typed result in accounting/ledger: append-only ledger rows, valuation/equity rows, omissions/reason counts, accounting reconciliation and completion/support status.
- `event_study(inputs: ReplayInputs, policy: PolicyConfig) -> EventStudyResult`: exact entry bar at decision+delay and exit bar at decision+horizon+delay, never sum overlapping returns into equity.
- Ledger rows retain fold/path/horizon/instrument/time, q_before/q_after, cause, role/condition/warnings, execution price, turnover, cost, market/funding/net PnL, expiry. Equity rows retain event_time, equity, all PnL components and reason.
- Costs/valuation use finite validated values; reconciliation ensures equity=1+sum(market-cost+funding), exposure invariant and no stack.
- Missing fill logs EXECUTION_PRICE_MISSING and cannot fabricate execution. Missing valuation while exposure held makes segment incomplete. Do not skip missing minute bars to trade on an unrelated later price. Expiry missing fill may retry flatten at next actual eligible bar, with affected interval marked incomplete. Missing funding coverage prevents net economic eligibility; retain calculable pre-funding diagnostics with explicit incomplete status.
- Fold paths start flat and close at final eligible development valuation; terminal missing fill is incomplete, not a fictitious flat. No position crosses fold/OOS boundaries.
- Cadence decisions are anchored to validation_start; no-prediction never resets expiry. Event queues process pending fills without future predictions influencing prior timestamps.
- EventStudyResult preserves per-event signed gross/net return, hit outside costs, score buckets and parallel instrument/role/quality/condition slices, coverage/abstention, explicit missing evidence. Extended diagnostic fields may be added to PredictionEvent with backward-compatible defaults if needed (quality_tier, gap_profile, market_bucket).

- [ ] RED tests: 0?+1?0 exactly .001 cost; +1?-1 .001 reversal cost; two instruments keep .5 weights with missing peer; neutral flatten, failure hold then expiry, reset expiry, same-time ordering, no short spot, finite reconciliation, positive funding signs, delayed bar use, missing fill/funding/terminal valuation; independent overlapping event study never returns an equity curve.
```python
def test_turnover_cost_has_no_label_margin():
    assert execution_cost(0., 1., round_trip_bps=10.) == .0005
    assert execution_cost(1., -1., round_trip_bps=10.) == .001
```
- [ ] Implement pure deterministic accounting/replay from Task 1 inputs; do not import model internals.
- [ ] GREEN focused tests, all simulation tests, Ruff/mypy; commit Task 2 files and narrowly required shared contract extensions.
```powershell
uv run --no-sync pytest tests/unit/simulation -q
uv run --no-sync ruff check src/predict_engine/simulation tests/unit/simulation
uv run --no-sync mypy src/predict_engine/simulation
git commit -m "feat(predict-engine): replay research positions and execution accounting"
```

### Task 3: Fold metrics, deterministic selection and immutable policy artifacts

**Files:**
- Create `simulation/metrics.py`, `selection.py`, `artifacts.py`, `runner.py`.
- Create `tests/unit/simulation/test_selection_artifacts.py`, `tests/integration/test_strategy_simulation.py`.

**Interfaces:**
- `run_simulation(inputs: tuple[ReplayInputs, ...], config: SimulationConfig, output_root: Path, lineage: dict[str, Any]) -> Path`.
- `candidate_metrics` calculates per-fold daily net return, drawdown, turnover, completed trades, distinct dates/predictions, coverage, per-instrument and required fallback condition support, role-transition durations and gaps.
- `select_policy(metrics, config)` applies configured support and deterministic equivalence/tie order. Missing/incomplete economic evidence never becomes a zero return/winner.
- Natural and each simulated path reported separately; candidate aggregate cannot mix scenarios as one capital path. Aggregate selection evidence preserves path labels and all mandatory support.
- Upstream diagnostic/rejected source never yields eligible Phase 6 policy even if strategy metrics pass; can choose an explicitly diagnostic best supported candidate only when economic evidence complete, else selected_policy=None.
- Writer emits exact spec eight files: strategy_policy_manifest.json, policy_candidate_metrics.parquet, event_study_metrics.parquet, development_ledger.parquet, development_equity.parquet, accounting_reconciliation.json, omissions.jsonl, checksums.json. Selected policy manifest includes candidate grid, winner/reason or rejection, schemas/versions/checksums, data/fold/bundle identities, role processing/calibration/generated-interface refs, code/environment lineage and sealed state.
- Content ID derived from canonical identity/config/lineage and complete logical outputs. Atomic sibling staging rename; existing content-addressed final raises ARTIFACT_ALREADY_EXISTS, including checksum tamper/save/load/replay tests. Empty Parquets have explicit schemas.
- `load_policy_artifact(root: Path)` verifies contained nonsymlink refs/checksums and sealed state; replay code is reused for Phase 6 but no OOS reader exists here.

- [ ] RED tests full tie ordering, tolerance nontransitivity handled using max score equivalence set, larger threshold final tie, support failures persisted (fold/days/trades/predictions/coverage/instrument/condition), bad accounting invalid, immutable identity changes, tamper/overwrite/OOS denied, role transition evidence and simulation separation.
```python
def test_replay_publication_roundtrip(inputs, config, tmp_path):
    root = run_simulation(inputs, config, tmp_path, {"code_revision": "test"})
    loaded = load_policy_artifact(root)
    assert loaded["locked_oos_state"] == "SEALED/NOT_EVALUATED"
    assert set(p.name for p in root.iterdir()) == EXPECTED_EIGHT_FILES
```
- [ ] Implement metrics, selector and writer; no invented policy thresholds beyond frozen grid.
- [ ] GREEN simulation unit/integration tests, Ruff/mypy; commit Task 3.
```powershell
uv run --no-sync pytest tests/unit/simulation tests/integration/test_strategy_simulation.py -q
uv run --no-sync ruff check src/predict_engine/simulation tests/unit/simulation tests/integration/test_strategy_simulation.py
uv run --no-sync mypy src/predict_engine/simulation
git commit -m "feat(predict-engine): freeze development strategy policy evidence"
```

### Task 4: Checked Phase 5 research handoff and OOF fusion replay

**Files:**
- Create `simulation/handoff.py`, `replay_source.py`.
- Create `tests/unit/simulation/test_handoff_replay_source.py`.
- Add focused real-artifact verifier `scripts/verify_phase055_acceptance.py` (not training).

**Interfaces:**
- `load_research_handoff(dataset_root: Path, phase04_root: Path, phase05_root: Path) -> ResearchHandoff` checks accepted immutable publications, generation completion/lineage/config/shared folds/OOS, paired task/role/contract/processing/calibration input identities. Preserve h5 resource rejection and h15/h60 task-gate reasons.
- `prepare_replay(handoff, config: SimulationConfig) -> tuple[ReplayInputs,...]`: read only selected-family/retained seed development OOF. Select canonical seed deterministically from source frozen config; no final/in-fold model predictions.
- Fold anomaly reuses checksum-verified accepted Phase 4 scores from that fold with exact input/variant/role joins; if recomputed, use only that fold detector and role-specific payload. Fold fusion policy statistics use training population only, unchanged fixed-half formula. Direction uses raw OOF when accepted calibration status is UNCALIBRATED, prior-fold cross-calibrated OOF only for accepted CALIBRATED roles; record warmup statuses and validate timestamps/ref hashes.
- Raw/calibrated prediction/fused score evidence references are retained in lineage/inputs; do not cross-join variant or role processing. Check prediction IDs/targets/weights against exact development source population.
- Strict outcome entry_price/exit_price observations may supply execution bars only after confirming equal prices for duplicated observation time/instrument; never synthesize missing minute prices or use predictor funding as payment events.
- Use original/natural path separately from each simulated scenario/variant. Unknown/unsupported decision emits NO_PREDICTION rather than silent drop; actual natural role uses checked task-owned assess_inputs intersection. Valid fallback conditions share canonical threshold; keep primary?fallback?primary evidence.
- Declared payment funding dataset can be provided separately via immutable typed artifact, checksum/timestamp/coverage/lineage verification. Missing default required funding persists FUNDING_DATA_UNAVAILABLE. No DB/network/source transport implementation.
- Block sealed rows before materialization through existing DevelopmentReader. Do not iterate whole dataset to score labels after seal.
- Process one fold/path at a time; respect original 3-GiB/one-thread bound and external D artifact storage budget. Cache reuse is checksum-verified; never mutate Phase 5 artifacts.
- Real verifier independently checks ledger/equity arithmetic, timestamps, turnover/cost/funding, held-position bounds, selected grid, source checksums and no OOS, without claiming new model quality.

- [ ] RED fixture tests changed artifact/checksum/fold/contract/calibration/processing swaps fail; final-model prediction source rejected; unsupported horizon outcomes; development-only scan; synthetic variant capital separation; missing funding retained; source rejected stays diagnostic; per-fold stats cannot use future validation targets.
- [ ] Implement adapter and development OOF fusion replay, using existing Phase 4/5 helpers only where their temporal/identity semantics match. Keep external input boundary explicit.
- [ ] GREEN focused tests and existing simulation suite, Ruff/mypy; commit Task 4.
```powershell
uv run --no-sync pytest tests/unit/simulation tests/integration/test_strategy_simulation.py -q
uv run --no-sync ruff check src/predict_engine/simulation scripts/verify_phase055_acceptance.py tests/unit/simulation
uv run --no-sync mypy src/predict_engine/simulation
git commit -m "feat(predict-engine): verify and replay Phase 5 development OOF"
```

### Task 5: CLI, real development run, verification and handoff report

**Files:**
- Create `simulation/cli.py`, `config/phase055_2026_v1.json`.
- Modify `pyproject.toml` script entry; synchronize uv.lock with offline uv when project metadata changes.
- Create `tests/unit/simulation/test_cli.py`.
- Create `docs/acceptance/2026-10-07-phase-05-5-strategy-simulation.md`, `docs/reports/phase-05-5-report.md`; update README only for Phase 5.5 handoff.

**Interfaces:**
- CLI `predict-engine-simulate --dataset ... --phase04 ... --phase05 ... --config ... --output-root ...`, stages preflight/run/replay. JSON receipt includes exact persisted status and artifact path; failures use stable codes/nonzero exit.
- Default config freezes h5, grid/support/cost/funding policy before any new metrics; h15/h60 may preflight and persist upstream task-pair rejection rather than fabricate bundles.
- Stages never promote Phase 5 source; no HPO/model train/OOS stage. CLI callable via `python -m predict_engine.simulation.cli`.
- Real run uses existing snapshot and completed generation, artifacts outside Git under `D:/AIproject/predict-engine/simulations`; bounded worker timeout/storage logs explicit. Missing funding/resource-ineligible upstream must yield honest diagnostic/partial acceptance, not production/Phase 6 readiness.

- [ ] RED CLI tests help/args/config errors, guarded preflight, JSON status, run/replay roundtrip, OOS and tampered source failures.
- [ ] Implement CLI/config and docs based on actual run evidence.
- [ ] Execute real development replay only after focused GREEN and config freeze. Preserve original generation/dataset/spec/OOS checksums before/after. Persist resource outcomes if limits prevent completion; don't weaken gates.
- [ ] Run independent artifact verifier, then full PredictEngine pytest once, Ruff/mypy, uv build; broad branch review/fix round and handoff. Public report distinguishes implemented/fixture-verified behavior, actual development evidence, and unmet upstream/funding gates.
```powershell
uv run --no-sync python -m predict_engine.simulation.cli --help
uv run --no-sync pytest -q --basetemp C:/Users/ADMIN/AppData/Local/Temp/pe55-final-20261007
uv run --no-sync ruff check src tests scripts/verify_phase055_acceptance.py
uv run --no-sync mypy src
uv build --offline
git commit -m "feat(predict-engine): run and report Phase 5.5 research simulation"
```
