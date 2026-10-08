# predictEngine Phase 6 Locked-OOS Validation and Backtest Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the complete frozen Phase6 engine, prove eligible fixture execution/replay, and record honest metadata-only blocked real preflight without consuming the current ineligible locked period.

**Architecture:** Checked immutable refs and explicit configs freeze EvaluationManifest before an atomic consumption receipt authorizes OOS. Native candidates and independently frozen Phase4 comparators feed paired metrics, shared Phase5.5 accounting, daily bootstrap, canonical raw stress and immutable reports. Public acceptance distinguishes engine/fixture verification from actual locked evaluation.

**Tech Stack:** Existing Python3.13/Pydantic2/Arrow/NumPy/SciPy/sklearn/joblib/matplotlib/pytest/Ruff/strict mypy; no new runtime dependencies. Windows/exFAT-safe publication; operator1CPU/nativecaps1/3GiB/1800sec.

**Spec:** [Original Phase6 design](../specs/2026-09-25-phase-06-locked-oos-validation-backtest-design.md), authoritative main SHA256 `a1911807686d97d5fbc8113ba3bc9872475ee1b625144df66646771fb7c8ea44`, copied verbatim. Never rewrite main or original specs/plans. Base completed Phase5.5 `f02c0b94c7a0121ce43e1d87f24c28520f9ce7eb`.

## Global Constraints

- preflight validates all IDs/checksums/support without reading locked rows;
- No HPO/retrain candidate/refit candidate calibrator/retune fusion/threshold/supported conditions after unlock. Comparator fitting is only predeclared Phase4 reference config on purged eligible development before unlock.
- horizon lấy từ manifests, không hard-code `(5, 15, 60)`;
- global OOS time boundary giống nhau cho candidates/comparators;
- `UNAVAILABLE` không trở thành model prediction;
- same `base_example_id` variants dùng chung strict outcome;
- primary failure/artifact failure/schema mismatch không kích hoạt fallback;
- PRODUCTION_CANDIDATE bundles and selected eligible immutable Phase5.5 policies are prerequisites for canonical OOS; no diagnostic source promotion.
- ValidationGateConfig must be explicit, no hidden defaults; missing field -> VALIDATION_GATE_CONFIG_INCOMPLETE before unlock.
- Exact identical manifest replay links original receipt, no new selection. Changed generation cannot reuse consumed period as independent locked evidence.
- Consumption is a separate immutable registry receipt, never edit upstream dataset/seal/model/policy files.
- Shared simulation authorization is typed, receipt/manifest/source/policy-bound. No allow_oos bool, fake later sealed timestamp, global guard disable or DevelopmentReader weakening. Default development remains sealed.
- Event study and capital replay separate. Fixed universe1/N, constant-notional/no leverage/compounding/renormalization; existing cost/funding/fill/expiry/terminal semantics. No cross-horizon/scenario capital mixing.
- Missing pair/support/funding/fill stays explicit unavailable/incomplete, never zero. Flat arithmetic zero cannot bypass support/trade gates.
- Minute-row or overlapping-event Sharpe is forbidden. Bootstrap DAILY returns with frozen block/seed/confidence/replicates.
- Every supported fallback condition AND mandatory bounded-delay/partial-window class gets support/status. Empty/missing sets cannot vacuously pass; PRIMARY_ONLY_VALIDATED is partial.
- Raw stress only hide/stale/partially mask real available observations, rerun FeaturePipeline, preserve targets/execution bars. No synthesized market values/source-network failures/direct feature masks claiming canonical raw stress.
- No Historian/exchange/broker clients/network/orders/auto-promotion. Lineage stores opaque IDs/SHA/schema/event ranges, not transport internals.
- Exact17-file Phase6 publication spec15, canonical JSON/versioned Parquet, contained nonsymlink refs/checksums, no overwrite. Preflight rejection is separate receipt/report, no fake empty OOS artifacts.
- Report numbers/visuals derive from persisted rows, failed/inconclusive gates visible. Success is at most OOS_VALIDATED_CANDIDATE.
- Reuse accepted2026-only sources, no dataset/history export/repair/Phase5 gate override. Current real inputs block before comparator fit/unlock/OOS scanner.

## Declared execution choices

1. Existing design execution is authorized. New plan is needed; no replacement spec or renewed design approval.
2. Complete engine with eligible controlled fixtures; current real source has no eligible candidate/policy, so real execution ends preflight.
3. Registry checks overlapping instrument/time scopes independently of mutable dataset/evaluation ID under global exclusive lock. Crash/uncertain owner fails closed; never remove another owner's lock. Exact same manifest replay only; changed consumed generation is historical-only.
4. Discriminated OOS window/lineage preserves ACTUAL seal/start/end and verified consumed receipt. Decisions/payment events half-open; permitted availability/terminal coverage may equal end. No row beyond end; existing strict development guards unchanged.
5. Explicit operator gates before metrics:20calendar days,100paired examples,10trades,100mandatory-slice examples,relative predictive loss lift0.01,net delta0,maxdrawdown0.20,maxturnover10000,maxworst-slice degradation0.20,maxcalibration degradation0.05,replay tolerance1e-10,stress degradation0.50,bootstrap confidence0.95/block5days/200replicates/seed42,annualization365. Fixture low minima are explicit too; no hidden defaults/tuning.
6. Capture native raw before frozen calibration. Primary-under-degradation adapter diagnostic-only; no live support expansion. Baseline owns frozen fitted processing pipeline.
7. Mandatory raw stress needs verified local MarketDataBatch snapshot/lookbacks; absence blocks preflight. Freeze/report raw kind/family mapping/collateral masking; never alter observed values to isolate a family.
8. Admit only eligible policies compatible with frozen accounting/interface semantics; no upgrade of historical diagnostic Phase5.5 artifact.

## Task ownership and shared types

New production modules are `src/predict_engine/validation/`. Domain models inherit FrozenModel/UTC. Arrow arguments use existing Any convention with exact runtime schemas. EvaluationError exposes stable spec16 code. Task1 owns shared contracts/config/test factories; Task2 preflight/lifecycle; Task3 frozen/native/source/shared boundary; Task4 metrics/gates; Task5 stress; Task6 runner/writer/report/CLI/real acceptance. Narrow compatible shared extensions require tests/review.

### Task 1: Frozen configs, manifest identity and typed evidence

**Files:** Create validation/__init__.py, validation/contracts.py, config/phase06_2026_v1.json, tests/validation/support.py, tests/validation/test_contracts.py.

**Interfaces:**
- EvaluationError(code:str); stable spec16 translation at public boundaries.
- ArtifactRef(artifact_id,sha256,kind,schema_version): opaque ID/digest, no paths/URLs; local roots supplied separately as dict[str,Path].
- ValidationGateConfig all explicit numeric fields declared above, positive support/bootstrap and finite ranges; from_payload translates missing/invalid config to stable code. SliceConfig declares mandatory instrument/role/contract/condition/class/period/market-bucket slices and frozen point-in-time bucket boundaries. StressScenario/StressConfig freezes IDs/kind/families/raw-kind mapping/burst/cost multiplier/delay/funding/failure scenarios.
- EvaluationRequest includes source refs, manifest-derived horizons/universe, code/environment checksums, gates/slices/stress, opaque raw/funding refs, enabled/deferred comparators and experiment counts. Optional horizons means discover from manifest, never guess.
- FrozenComparatorSet includes per-horizon/task/role exact Phase4 selected baseline config/contract/processing/artifact refs/training cutoff; RiskPersistence stays explicitly deferred.
- EvaluationManifest every spec6 field, evaluation_id canonical hash excluding ID. LockedOOSReceipt immutable identity/evaluation/window/source/checksums/timestamp/prior-new state/consumed scope. CheckedEvaluation request+verified metadata/root resolver, no OOS tables. PreflightResult ordered issues/status/checked IDs/SEALED state.
- EvaluationPrediction full identity/time/horizon/task/comparator/path/role/contract/condition/class/global diagnostics, target_direction or target_value, weight, raw/calibrated probabilities, raw/inverse/evaluated regression, fused score/anomaly/status/reasons/latency. Unavailable values null, no fake prediction.
- EvaluationResult contains manifest/receipt/named tables/decisions/omissions/replay provenance. Task3 owns typed shared replay authorization/window extension.

- [ ] RED missing gates/NaN/ranges/nonUTC/path-bearing refs/empty mandatory class/config identity tests.
```python
def test_gate_config_has_no_hidden_defaults(explicit_gate_payload):
    payload = dict(explicit_gate_payload)
    payload.pop("bootstrap_block_days")
    with pytest.raises(EvaluationError, match="VALIDATION_GATE_CONFIG_INCOMPLETE"):
        ValidationGateConfig.from_payload(payload)
```
- [ ] Run uv run --no-sync pytest tests/validation/test_contracts.py -q; retain RED.
- [ ] Implement types/factories/config and identity; computed burstgrid sorted/dedup1,5,15,60,2*max_horizon at freeze.
```python
def evaluation_id(payload:dict[str,Any])->str:
    identity = {k:v for k,v in payload.items() if k != "evaluation_id"}
    return sha256(_json_bytes(identity)).hexdigest()
```
- [ ] GREEN contracts/Ruff validation+tests/mypy validation; commit assigned files.

### Task 2: Checked preflight, manifest freeze and atomic OOS lifecycle

**Files:** Create validation/preflight.py, validation/lifecycle.py, tests/validation/test_preflight_lifecycle.py.

**Interfaces:**
- preflight(request:EvaluationRequest,roots:dict[str,Path],*,current_revision:str,environment_checksum:str,revision_clean:bool)->PreflightResult: validates dataset/fold/Phase4/Phase5/policy/raw/funding identities, generated interfaces/paired processing/calibration/classes/config. Hash bytes/footer/schema allowed, no OOS scanner/inference/comparator fit. Aggregate independent prerequisite issues; blocked retains sealed state.
- checked_evaluation(result,request,roots)->CheckedEvaluation refuses blocked result; freeze_manifest(checked:CheckedEvaluation,comparators:FrozenComparatorSet)->EvaluationManifest validates all comparator checksums/config/contracts/training cutoff and frozen candidate/policy/config. Missing -> COMPARATOR_NOT_FROZEN.
- unlock(manifest:EvaluationManifest,registry:Path,*,current_revision:str,environment_checksum:str,revision_clean:bool)->LockedOOSReceipt: exclusive registry lock protects overlap check/atomic no-overwrite durable receipt; upstream seal unchanged. Failure after publication remains consumed.
- authorize_replay(manifest:EvaluationManifest,registry:Path)->LockedOOSReceipt: exact manifest/artifacts and original receipt; changed generation -> LOCKED_OOS_ALREADY_CONSUMED. Historical provenance conveys no new canonical authorization.
- verify_receipt(manifest,receipt,registry)->None before any OOS access or Task3 capability. Safe contained nonsymlink checked refs; no traversal.

- [ ] RED metadata-only tests scanner/fit/inference spy, reject diagnostic/no-selected policy, checksum/contract/processing/calibration/interface swaps, missing raw stress/config/class support, dirty code/env, missing comparator.
```python
def test_preflight_no_locked_rows(ineligible_request,roots,monkeypatch):
    monkeypatch.setattr(ds,"dataset",forbidden_locked_scanner)
    result = preflight(ineligible_request,roots,current_revision="fixture",environment_checksum=ENV_SHA,revision_clean=True)
    assert result.status == "BLOCKED"
    assert result.locked_oos_state == "SEALED/NOT_EVALUATED"
```
- [ ] RED lifecycle first receipt/exact replay/changed candidate-policy-gate-dataset ID/overlap/concurrent claims/interrupted publication/exFAT fallback; input seals byte-identical.
- [ ] Implement ordered issues/checked metadata/freeze; canonical manifest only eligible with actual frozen comparators.
```python
if not revision_clean or current_revision != manifest.code_revision:
    raise EvaluationError("DIRTY_REVISION_NOT_CANONICAL")
if environment_checksum != manifest.environment_checksum:
    raise EvaluationError("ENVIRONMENT_CHECKSUM_MISMATCH")
```
- [ ] Implement exclusive owned registry lock and staged fsync/no-overwrite receipt before scan; fail-closed crash handling, no removal of other locks.
- [ ] GREEN Task1+2 tests/Ruff/mypy; commit assigned files, no real fit/OOS read.

### Task 3: Frozen comparators, native paired prediction and authorized replay

**Files:** Create validation/comparators.py, validation/predictions.py, validation/source.py, tests/validation/test_predictions_source.py, tests/validation/test_replay_boundary.py; narrowly modify simulation/contracts.py, inputs.py, simulator.py, event_study.py, metrics.py and required existing guard tests.

**Interfaces:**
- freeze_comparators(checked:CheckedEvaluation,output_root:Path)->FrozenComparatorSet: DevelopmentReader only, purge label crossing locked boundary, exact Phase4 selected reference baseline per task/horizon/role. No baseline sweep or candidate fit/HPO. fit_predict_baseline on development returns fitted pipeline; persist joblib+metadata/checksums/cutoff/fitted processing refs. load_comparators(refs,roots) and predict_comparator(frozen,rows) inference-only preserve classes/raw/evaluated risk.
- read_oos(checked:CheckedEvaluation,manifest:EvaluationManifest,receipt:LockedOOSReceipt,registry:Path)->Any: verify_receipt first; bounded Arrow scan only actual half-open OOS decision window, strict observed labels/outcomes/availability/keys/variant equality/weights. No full to_pylist or DevelopmentReader relaxation.
- predict_candidate(loaded:LoadedHorizon,rows:Any,manifest:EvaluationManifest,*,comparator_id:str="candidate",diagnostic_primary:bool=False)->tuple[EvaluationPrediction,...]: task-owned assessment intersection; capture raw before frozen calibration; final frozen anomaly/fusion per role. Only predeclared diagnostic adapter uses primary-under-degradation raw native; canonical primary errors never route fallback. Persist no-prediction and processing/interface lineage.
- paired_predictions(checked,manifest,receipt,registry,comparators)->tuple[EvaluationPrediction,...]: identical strict examples/outcomes/weights for native/ref and declared direction/return ablations. Paired key base/variant/horizon/task/role/path; missing output explicit. No-prediction comparator has zero exposure, not fake predictive output.
- authorized_replay_inputs(checked,manifest,receipt,registry,predictions,*,path_id,horizon_minutes)->ReplayInputs: observed VWAP duplicate agreement/availability, verified optional funding (missing required incomplete), exact universe/frozen policy. Actual OOS window/receipt lineage.
- Shared LockedReplayWindow/EvaluationLineage discriminated from DevelopmentFold/InputLineage. simulate/event_study/fold_metrics/validate_inputs optional typed ReplayAuthorization created after manifest/receipt verification; default locked input denied. Authorization actual source/window/receipt/policy-bound, no invented sealed_start. Common boundary helper for all input/output/computed-time checks; development publications/readers unchanged.

- [ ] RED comparator freeze/predict-only fitspy, fitted-state/contract swaps, tiny actual native six-role package/load integration, raw/calibrated/risk scales, paired assessment/failure-no-fallback/unsupported conditions/missing pairs.
- [ ] RED authorized scanner denied without/tampered/different-source-window-policy receipt, half-open decisions/permitted endpoints, duplicates/variant outcomes. All previous development sealed/computed-time tests still reject.
```python
def test_shared_accounting_identical(dev_inputs,policy,authorized_equivalent):
    expected = simulate(dev_inputs,policy)
    actual = simulate(authorized_equivalent.inputs,policy,authorization=authorized_equivalent.authorization)
    assert actual.ledger == expected.ledger
    assert actual.net_pnl == expected.net_pnl
```
- [ ] Implement comparator persistence/predict-only state and verified OOS/native adapters. Native fixtures use real package_horizon/load_horizon and small fitted models, not mocked predictions for native execution.
- [ ] Implement typed boundary variants/helper and narrow shared guards/signatures; accounting operations and weights unchanged. Funding source gets separate verified OOS-scoped reader, never weaken development funding reader.
- [ ] GREEN simulation+validation and focused inherited dataset/model guards/Ruff/mypy; commit scoped files. No actual rejected-source load/unlock.

### Task 4: Paired predictive/economic slices, daily uncertainty and gates

**Files:** Create validation/metrics.py, validation/gates.py, tests/validation/test_metrics_gates.py.

**Interfaces:**
- predictive_metrics(predictions:tuple[EvaluationPrediction,...],manifest:EvaluationManifest)->Any: exact typed rows task/horizon/comparator/role/contract/path/slice counts/weighted support/status/raw-calibrated metrics. Direction weighted logloss/Brier/ECE/reliability/confusion/macroF1/balanced accuracy; return MAE/RMSE/bias/Spearman/sign/buckets; evaluated nonnegative risk MAE/RMSE/bias/residual/tails/interval coverage where defined. Exact outcome pairing, missing-pair reasons; zero-support rows null/INSUFFICIENT_SLICE_SUPPORT.
- economic_metrics(inputs:ReplayInputs,replay:ReplayResult,policy:PolicyConfig,manifest:EvaluationManifest,*,authorization:ReplayAuthorization|None=None)->dict[str,Any]: reuse fold_metrics daily allocation, gross/net/drawdown duration/turnover/exposure/trade counts/hit/avg/profitfactor where denominator supported/cost decomposition/cost-gross ratio. Sharpe/Sortino DAILY net, explicit annualization/count, null on unsupported denominator/incomplete funding. Instrument contributions/LOIO keep original universe weights; horizon/path separate.
- block_bootstrap(daily:tuple[float,...],gates:ValidationGateConfig)->dict[str,Any]: frozen seeded time blocks on paired candidate-baseline daily deltas; CI/effect/support/dispersion/worst period/majority wins. Deflated Sharpe only with valid declared experiment count/moments/support, else unavailable. PBO stays backlog.
- gate_horizon(manifest,horizon_minutes:int,predictive:Any,economic:dict[str,Any],conditions:Any,stress:Any)->dict[str,Any]: paired primary lift/basecost positive net+delta/calibration/drawdown/turnover/reconciliation/allmandatoryslices; fallback every supported condition AND mandatory class adequate/noncat/stress. Primarypass+fullfallbackpass OOS_VALIDATED_CANDIDATE; pass+fallbackfail/inconclusive PRIMARY_ONLY_VALIDATED; primaryfail rejects; insufficient primary OOS support OOS_INCONCLUSIVE. All subgate reasons retained, no vacuous missing class pass.

- [ ] RED weighted hand calculations/raw calibration/missing pair/zero denominator/slice poisoning/counts, daily-before-Sharpe, deterministic bootstrap/CI, funding unknown, complete primary/fallback status matrix/empty conditions/same condition ID separate classes.
```python
@pytest.mark.parametrize("primary,fallback,expected",[(True,True,"OOS_VALIDATED_CANDIDATE"),(True,False,"PRIMARY_ONLY_VALIDATED"),(False,True,"HORIZON_BUNDLE_REJECTED"),(False,False,"HORIZON_BUNDLE_REJECTED")])
def test_status_matrix(primary,fallback,expected,gate_fixture):
    assert gate_horizon(**gate_fixture(primary,fallback))["status"] == expected
```
- [ ] Implement reusable existing weighted helpers, paired/slice/daily reductions/explicit gates. No policy selector or changed thresholds.
- [ ] GREEN Task4+validation tests/Ruff/mypy; commit files.

### Task 5: Canonical raw-observation stress and comparator matrix

**Files:** Create validation/stress.py, tests/validation/test_stress.py.

**Interfaces:**
- load_raw_snapshot(ref:ArtifactRef,roots:dict[str,Path],manifest:EvaluationManifest)->tuple[MarketDataBatch,...]: local canonical manifest/checksums/JSONL normalized batches, exact source IDs/universe/schema/time/sourcecutoff/lookbacks; no transport.
- transform_observations(batches:tuple[MarketDataBatch,...],scenario:StressScenario,as_of:datetime)->tuple[MarketDataBatch,...]: remove/withhold only declared real available records/windows/kinds. Stale retains earlier records, withholds updates; partial masks declared observations; no arithmetic market-value edit. Freeze/report collateral mapping when families share kinds. Outcome/payment/execution sources remain separate unchanged.
- rebuild_stress_rows(batches,base_rows:Any,scenario,manifest)->Any: PointInTimeView.ingest -> FeaturePipeline.build with frozen FeatureSetConfig -> existing feature flattening joined exact immutable base IDs/outcomes. Deterministic point-in-time period/market bucket and scenario/path identity. Compare targets/entry/exit unchanged; no direct feature-mask substitute.
- run_stress(checked,manifest,receipt,registry,comparators,canonical_rows:Any)->tuple[Any,Any]: stress_results and contracted_degradation_comparison per isolated path/horizon/condition/class. Fallback/native primary-under-degradation/reference/no-entry; equal-condition and natural weighting separate. Cost0grossdiagnostic/1/1.5/2, delay0/1/2, funding-present/missing only observed supply; missing evidence explicit. Inject model/artifact/schema/task/anomaly/fill/funding failures without immutable mutation, no primary-error fallback.

- [ ] RED actual normalized MarketDataBatch fixtures canonical pipeline rerun/availability/family kinds/collateral effects/unchanged outcomes/stale vs missing/burstgrid sorted2maxh/unsupported no increased exposure/no source-network simulation.
```python
def test_stress_unchanged_outcomes(raw_fixture,base_rows,scenario,manifest):
    stressed = rebuild_stress_rows(raw_fixture,base_rows,scenario,manifest)
    for name in ("target_direction","target_forward_return","target_realized_risk","entry_price","exit_price"):
        assert stressed[name].to_pylist() == base_rows[name].to_pylist()
```
- [ ] RED matrix every condition/class receives status, no empty fallback/no fake no-entry predictive metric, natural/scenario capital separation, controlled cost/delay, gross cannot satisfy basecost gate, failures never fallback.
- [ ] Implement typed raw reader/transformation/rebuild and frozen stress/matrix orchestration; no invented observations/outcomes.
- [ ] GREEN Task5+validation/simulation integration/Ruff/mypy; commit files.

### Task 6: Canonical runner, immutable reporting/CLI and real preflight handoff

**Files:** Create validation/runner.py, validation/artifacts.py, validation/reporting.py, validation/cli.py, tests/validation/test_runner_artifacts_cli.py, tests/integration/test_locked_oos_validation.py, docs/acceptance/2026-10-08-phase-06-locked-oos-validation.md, docs/reports/phase-06-report.md; modify pyproject entrypoint/README for Phase6 only; offline lock/sync as required.

**Interfaces:**
- run_evaluation(request:EvaluationRequest,roots:dict[str,Path],registry:Path,output_root:Path,*,current_revision:str,environment_checksum:str,revision_clean:bool,replay_artifact:Path|None=None)->Path: ordered preflight -> freezecomparators -> freeze manifest -> atomically consume/authorize exact replay -> checked OOS/nativepaired -> shared eventstudy/replay -> metrics/stress/matrix/gates -> immutable publication. Block before fit/read/unlock. Replay reuses frozen comparators/receipt, no fit/selection; verify logical outputs under frozen tolerance/code/env; changed consumed generation not new locked.
- write_evaluation(result:EvaluationResult,output_root:Path)->Path and load_evaluation(root:Path)->EvaluationResult: exact17files/schema metadata, canonical logical+byte checksums/content identity, immutable atomic/safecontainedreader/nooverwrite. Charts inline SVG or embedded dataimage in report.html, not undeclared extra files; all charts/tables carry evaluationID/assumptions and derive persisted rows.
- write_preflight_receipt(result:PreflightResult,request,output_root)->Path: immutable status/issues/checkedrefs/sealedstate, no fabricated EvaluationManifest/OOS metrics.
- Installed predict-engine-validate and python -m predict_engine.validation.cli; stages preflight/run/replay; explicit --dataset --phase04 --phase05 --policy --config --registry --output-root --raw-snapshot --funding-artifact --artifact; optional manifest-derived horizon request. JSON receipt status/path/issues, stable failure nonzero, argparse misuse2. Local roots outside opaque lineage.
- Exactspec17files: evaluation_manifest.json, locked_oos_receipt.json, oos_predictions.parquet, predictive_metrics.parquet, event_study_metrics.parquet, backtest_ledger.parquet, equity_daily.parquet, contracted_degradation_comparison.parquet, stress_results.parquet, gate_decisions.json, omissions.jsonl, model_card.md, data_card.md, backtest_report.md, cv_reproducibility_note.md, report.html, checksums.json.

- [ ] RED eligible actual-nativefixture end-to-end/17files/tamper/receipt/replay/consumedperiod/report-table-chart reconciliation/candidatefitspy/funding/class support/inferencefailure CLI tests.
```python
def test_first_unlock_then_exact_replay(eligible_fixture,tmp_path):
    first = run_evaluation(**eligible_fixture,output_root=tmp_path)
    replay = run_evaluation(**eligible_fixture,replay_artifact=first,output_root=tmp_path/"replay")
    assert load_evaluation(replay).receipt.receipt_id == load_evaluation(first).receipt.receipt_id
    assert load_evaluation(replay).provenance == "EXACT_REPLAY"
```
Fixture supplies request/roots/registry/revision/environment/cleanliness; destinations explicit.
- [ ] Implement runner/publication/cards/plots/CLI. CV distinguishes development/firstlocked/exactreplay/postselection/live-fill unknown; reports show all failed/inconclusive/support omissions.
- [ ] GREEN all validation/simulation/integration/Ruff/mypy, installedhelp/offlinebuild before realmetadata preflight.
- [ ] Commit implementation before realpreflight for clean code/environment lineage. Check current D: dataset/Phase4/Phase5/Phase5.5 metadata into separate D:/AIproject/predict-engine/validation/.operations/phase06-20261008 under1CPU/nativecaps1/3GiB/1800sec, before/after originalsource/spec/seal/manifests SHA and scanner-not-created evidence. No eligible candidate/policy/rawsnapshot/comparators -> blocked, no OOS consumption, no fit or fabricated full package.
- [ ] Publicacceptance/report actual evidence distinguishes full engine fixtures versus realpreflight blockade/2026scope/missing funding/rawstress/prerequisites; no profitability/production/Phase6 validation claim.
- [ ] StablefinalHEAD inheritedfullpytestonce, fullRuff/mypy/offlinebuild, mostcapable broadbranchreview, onefinalfixwave/scopedre-review thenhandoff. No commits/source/index edits during fullfixturetest.
```powershell
uv run --no-sync pytest -q --basetemp C:/Users/ADMIN/AppData/Local/Temp/pe06-final-20261008
uv run --no-sync ruff check src tests
uv run --no-sync mypy src
uv build --offline
```
