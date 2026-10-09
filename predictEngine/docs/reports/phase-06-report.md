# Phase 6 frozen evaluation operator handoff

Phase 6 implements checked preflight, development-only frozen references, immutable OOS
consumption, paired frozen native inference, shared Phase 5.5 accounting, raw-observation stress,
daily uncertainty, support-aware gates, immutable reporting and exact replay.
See [acceptance](../acceptance/2026-10-08-phase-06-locked-oos-validation.md) for actual evidence.
The current real inputs stop at preflight; no real OOS has been read or consumed.

## Operator interface

Installed `predict-engine-validate` and `python -m predict_engine.validation.cli` expose
`preflight`, `run`, `replay`. They require explicit local dataset, Phase 4, Phase 5, policy,
config, registry and output roots. Optional inputs include checked raw snapshot, funding artifact,
manifest-derived horizons, an exact replay artifact and an opaque-ID-to-local-path roots JSON.
Argument misuse exits 2; blocked/contract failures exit nonzero with stable JSON status/code.

```powershell
predict-engine-validate --stage preflight `
  --dataset D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b `
  --phase04 D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea `
  --phase05 D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220 `
  --policy D:/AIproject/predict-engine/simulations/69691f09e61d8857373b59927aa0fea8b0650add8740e57c581fceea1d7b4ce4 `
  --config config/phase06_2026_v1.json `
  --registry D:/AIproject/predict-engine/validation/registry `
  --output-root D:/AIproject/predict-engine/validation/preflight
```

`config/phase06_2026_v1.json` freezes explicit gate values and grids. Its empty source-specific
period/bucket/raw-family/scenario declarations are intentionally incomplete; it is not a canonical
run-ready request. An eligible run needs a complete frozen EvaluationRequest plus local roots,
eligible native bundles/policies, all required metadata, raw observations and declared search counts.
No CLI option promotes the current rejected sources or waives their prerequisites.

First execution orders preflight → unconsumed-scope check → exact selected comparator fit on purged
development → manifest freeze → immutable receipt → OOS/native replay → metrics/stress/gates →
publication. Exact replay rehydrates only the already fitted references and original receipt,
checks unchanged manifest and logical outputs, and cannot count as new independent evidence.
Comparator binaries/processing are immutable siblings of publications under the request-derived
`.comparators-<request-checksum>` directory; copied publications need those checked roots supplied.

Wheel-installed canonical execution additionally supplies `--source-root <predictEngine checkout>`
and `--environment-lock <uv.lock>`. Runtime module bytes must match that clean checkout, and Git
revision discovery uses it rather than the current directory. Raw source/rebuild adapters require
typed `RawOOSAuthorization` from a verified receipt; generic pure masking helpers grant no OOS access.
Condition/class economic rows represent independent constant-notional subset replays with original
universe weights, while full natural fallback aggregate economics has its own gate. Expected failure
or intentionally absent funding/fill scenarios certify observed behavior with null economics; they
cannot substitute for finite economic degradation evidence in an ordinary cost/delay scenario.

## Evidence semantics

All horizons, universe, contracts, calibrated/native outputs, policy, slices, scenarios and gates
come from frozen inputs. Primary model/artifact/schema failures cannot activate fallback. Missing
paired output, support, strict outcome tails or required funding stays explicit. Fallback gates
check every supported condition and every mandatory operating class for direction, return and risk.
Natural and simulated capital paths and horizons remain separate, with fixed original weights.

Daily returns come from shared accounting before Sharpe/Sortino or seeded moving-block bootstrap.
Deflated Sharpe requires valid support and declared search statistics; multiple trials without
cross-trial Sharpe variance are explicitly unavailable, not estimated from daily return variance.
The formula follows [Bailey and López de Prado](https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf).
Frozen development residual intervals are descriptive uncertainty, not formal risk calibration.
Their bounds and weighted OOS coverage are reported when supplied. Combined research execution
cost is known; separate fee/spread/slippage components remain unavailable without source evidence.

Raw stress removes/withholds real available observations and rebuilds FeaturePipeline. It preserves
strict labels and entry/exit prices, reports shared raw-kind collateral effects, and does not
synthesize markets or source-service failures. Raw hiding can remove an anchor and produce explicit
NO_PREDICTION before model assessment. Each declared scenario has its own replay and status.

## Publication and reports

The immutable evaluation directory contains exactly the 17 files specified by the original design:
manifest, original consumption receipt, seven versioned Parquet tables, decisions, omissions,
four Markdown cards/notes, HTML and checksums. Contained nonsymlink reads verify byte and logical
checksums, manifest/receipt identity and schema metadata. Publication never overwrites a result.
Preflight rejection creates a separate receipt/report without fake empty evaluation tables.

HTML SVG visuals and tables are derived from persisted rows, carry evaluation identity and research
assumptions, and retain unavailable/failed/inconclusive values. Event studies do not form a capital
curve. Cards distinguish development, first locked OOS, exact replay, post-selection analysis and
the absence of observed live-fill evidence. At most an eligible result can be
OOS_VALIDATED_CANDIDATE; PRIMARY_ONLY_VALIDATED remains partial. No status deploys production.

## Verification and decisions

The acceptance document separates controlled native engine verification from blocked real inputs.
Final suite/review evidence and executor rulings are recorded below. The branch is retained
for review; integration into another branch requires a separate instruction.

## Final verification

Final code `728b025326f30d5d8db8d20a3a4f6ab0cdee1e2d`: **718 tests PASS** in 1493.80 seconds. Full Ruff, strict mypy (103 files), offline wheel/sdist build and installed CLI pass. Actual wheel preflight from a non-Git directory verifies explicit source-root and environment-lock.

The single fresh whole-branch review found nine Important issues and no Critical. All nine were fixed in one RED→GREEN pass; genuine six-native first/exact-replay verification passed in 890.06 seconds, complete validation/simulation coverage passed 359 tests, active receipt-bound raw/funding cases passed, and final whole-suite verification passed as above. No second reviewer was dispatched, following executing-plans; final fixes are verified by regressions and the green full suite, not by an additional independent approval.

Real preflight was repeated at this clean fixed revision. It still returned BLOCKED, SEALED/NOT_EVALUATED, zero scanner/fit/load/comparator-fit attempts, no registry, and unchanged source/seal/spec SHA. Audit: `D:/AIproject/predict-engine/validation/.operations/phase06-20261010/metadata-check-01/audit.json`. Actual worker affinity `[0]`; peak RSS 329,678,848 bytes; elapsed 233.60 seconds under 3 GiB/1800 seconds. Receipt: `preflight-b5f974033c961eac060f21dcd2ec4f3b7d342b81ecb4daa0991087fa234dfb04`.

Phase 6 engine implementation and controlled verification are complete. Actual locked-OOS validation remains blocked by upstream eligibility/config/raw prerequisites; no profitability or production claim follows. Branch/worktree retained; no merge or push.

## Review fixes

# Single final fix pass

Review base f02c0b9, reviewed HEAD b73b28a. All nine Important findings stand. No Critical.

| Finding | Correction | Evidence |
|---|---|---|
| I1 reference availability | Actual AVAILABLE_RAW_UNCALIBRATED references use frozen raw probabilities; no calibrator invented | Three task-shaped RED→GREEN tests; actual native metric support asserted in integration |
| I2 source paths | Shared Phase5.5 path_identity used in record/pair identity; only natural source stream is copied to execution/failure scenarios; canonical raw rebuild deduplicates strict base outcomes | Meaningful same-decision original/sim RED→GREEN; genuine per-comparator capital stream regression PASS65.42s; first/replay integration passed |
| I3 fallback economics | Persist independent constant-notional natural fallback subset replays for every condition/class and aggregate; pairs, trades, completeness, drawdown, turnover, reconciliation and net comparison gated | Negative/incomplete economic proof RED→GREEN; actual authorized native producer comparison asserted |
| I4 failure injection | Non-mutating actual booster error, artifact loader, schema removal, missing task and unsafe anomaly response with real frozen fusion; unsupported source observations withheld; fill/funding suppressed through source-owned replay proof after fixed midpoint | Five real-native boundary tests RED→GREEN34.46s; actual held-position/exposure behavior uses shared simulator; integration passed |
| I5 marginal support | Marginal condition/class rows deduplicated independently; intersections retained as diagnostic rows | 101-per-marginal / 1-cross-cell RED→GREEN |
| I6 intentional absence | EXPECTED_UNAVAILABLE behavior verdict requires actual accounting reason, null PnL/degradation and incomplete economics; economic scenarios still need finite degradation | Active perpetual shared accounting RED→GREEN; authorized observed payment vs missing funding and canonical raw tests2PASS81.75s |
| I7 raw access | Typed receipt-bound private raw capability; exact frozen ref/physical path/batch refs; frozen scenario and strict outcome binding; generic pure rebuild separate | Direct pre-unlock RED→GREEN; source-copy/undeclared-scenario rejection; genuine authorized rebuild |
| I8 pre-unlock output | Owned concrete evaluation-directory reservation spans unlock through atomic publication; never overwrites or removes another owner's token | Unlock spy RED→GREEN |
| I9 installed CLI | Explicit environment-lock + source-root; installed runtime source bytes must match the clean checkout; Git discovery scoped to that checkout | Ancestor lookup RED→GREEN; actual offline wheel install from non-Git cwd2PASS |

Full covering validation/simulation milestone359PASS658.63s. Focused metric/publication/wheel24PASS20.39s. Full Ruff and mypy103files pass; offline wheel/sdist build pass. Final whole suite: 718 PASS. No second reviewer is dispatched, per executing-plans.

Additional integration-discovered fix: explicit unavailable reference counterparts for both roles remain in predictive output, but capital projection merges only those identical no-prediction identities into one UNAVAILABLE event. Conflicting available outputs still reject. Meaningful projection regression RED→GREEN. This does not erase metric support or expand allocation.


## Executor rulings

- Ruling: implement the existing authorized Phase6 design through a new plan, preserving original specs/main; no renewed design/worktree/execution-choice permission needed. User explicitly requests execution after completedPhase5.5. If wrong, implementation scope needs review/rework; main edits/conflict remain untouched.
- Ruling: Phase6 eligibility prerequisites constrain real canonical unlock, not software implementation/controlled fixture tests. Current real artifacts must fail checked preflight before fit/scan/consume; never promote research sources. If wrong, Phase6 could be overstated as real validation, prevented by explicit engine-versus-blocked evidence.
- Ruling: consumption registry protects overlapping source instrument/time scopes independently of mutable dataset/evaluation ID; globally exclusive owned lock and immutable original receipt, failclosed on crash/uncertainowner. If wrong, valid replay may be blocked or overlap could consume twice; concurrent/overlap/changed-ID regression required.
- Ruling: shared simulation gains typed verified-receipt-bound OOS window/lineage/authorization, preserving actual original boundaries and every default development sealed guard; no fake laterseal/boolean bypass. If wrong, capability checks could leak locked rows or alter endpoint accounting; default plus tamper/boundary/exact-ledger tests required.
- Ruling: freeze explicit conservative operator gate values listed in plan before metrics; fixture minima explicit separately, no hiddendefaults or retrospectivetuning. If wrong, valid candidates may be rejected and need new independent future evidence, not changed consumed-period gates.
- Ruling: capture raw candidate output before calibration and isolate primary-under-degradation diagnostics; refit only exact Phase4 selected config with its own fitted processing before unlock. If wrong, paired/comparator semantics or frozen inference can be invalid; native fixture and fitspy tests required.
- Ruling: canonical stress requires checked raw MarketDataBatch snapshot and FeaturePipeline rebuild; freeze kind-family/collateral masking and leave outcomes/execution unchanged. Missing raw blocks canonical preflight. If wrong, stress coverage can be more conservative or incomplete, explicitly reported rather than fabricate values.
- Ruling: historical diagnostic Phase5.5 artifact remains producer-bound and ineligible; current source/policy gates are not repaired by Phase6. If wrong, evaluation availability shrinks but prevents uncertified policy/OOS claims.
- Ruling: split preflight readiness into checked eligible SOURCES_READY before comparator refit and fully FROZEN_READY at freeze_manifest. Initial preflight verifies selected Phase4 configs and source/policy/raw prerequisites; finalfreeze requires actual frozen comparator refs/checksums/cutoff. If wrong, fit could precede a necessary guard; tests prove no real fit for ineligible sources and no unlock without comparators.
- Ruling: canonical mandatory partial-window class uses inherited assessor identifier partial_core_window, replacing new declaration partial_window in Phase6 config/schema/factories, with matching regression; original design describes semantic partial-window class and inherited Phase4/model artifacts are authority. Task2 may narrowly correct related Task1 files alongside metadata binding. If wrong, class identity compatibility or coverage could be altered; require matching actual assessor/support metadata and preserve same semantic gate, never rename upstream artifacts.
- Ruling: freeze_manifest attaches private nonserialized resolver provenance bound to the exact canonical manifest ID after fresh preflight; unlock/replay/receipt verification rehash required refs through it and reject structural/deserialized payloads without fresh checked freeze. Exact replay rechecks metadata and re-freezes only the already persisted comparator set, never fits/refits; Task6 rehydrates this authority before access. This preserves public signatures/opaque immutable lineage while validating actual bytes. If wrong, valid persisted replay may be overblocked or mutable private state could authorize substitutions; exact-ID/provenance/artifact-swap/deserialization/no-refit regressions required.
- Ruling: Task3 may narrowly extend EvaluationPrediction with optional typed processing_ref/transform_ref/interface_ref/calibration_ref/fusion_ref (and anomaly_ref where actual frozen anomaly used), filled only from authenticated horizon/comparator evidence; structured lineage never goes into reasons. No prior Phase6 prediction publication exists and other domain identities/serialization remain unchanged. If wrong, schema/consumer compatibility or missing-baseline reference semantics could regress; actual native/reference/no-prediction serialization and handoff tests required, null only for genuinely unprovided artifact with explicit status.
- Ruling: replay_authorization may accept optional scenario_id only for an exact frozen StressScenario; allow strictly derived cost/delay/funding controls while selected threshold/support/universe stay fixed. Inputs require private source/payload proof issued by authorized_replay_inputs after receipt and observed outcomes/bar checks; structural ReplayInputs or arbitrary modified policy never authorize. This supports spec12.2 without OOS bypass and keeps Task5 stressrunner separate. If wrong, stress could be overblocked or unapproved policy/input changes authorized; undeclaredscenario/threshold/weight/source/payload swaps and valid frozenvariants tests required.
- Ruling: canonical Phase6 preflight/freeze requires explicitly enabled candidate/baseline/direction_only/return_only comparator categories plus the frozen degradation matrix; spec6.2 makes ablations mandatory, not optional emitted-after-unlock choices. Task3 may narrowly extend preflight and eligible test declarations to enforce this before fit/unlock; emit only declared comparisons and keep original specs/plans unchanged. If wrong, metadata fixtures or valid declarations may be overblocked; missing-ablation prefit rejection and complete declared-set/native paired output tests required.
- Ruling: preserve immutable observed strict targets/prices and predictions for decisions inside the half-open locked window, but any label_end_time greater than locked_oos.end receives OUTCOME_OUTSIDE_EVALUATION_WINDOW and is excluded from scored predictive pairs across candidate/reference/ablations; label_end_time equal to end is permitted. Outcome-tail unavailability is not a model failure or fallback trigger. Accounting/bar/payment capability remains the actual window and event-study beyond-end is unavailable. Spec preserves observed outcomes and one global boundary; choosing conservative scoring avoids extending evaluated evidence. If wrong, valid observed tail examples are conservatively excluded and support reduced by at most the horizon tail; report counts/status and paired boundary regressions expose the cost, no upstream labels rewritten.
- Ruling: Task3 may narrowly adapt existing simulation/runner.py with an explicit development-only isinstance(InputLineage) guard before source_status/upstream-ref access introduced by the ReplayInputs lineage union. EvaluationLineage must be rejected with LOCKED_OOS_ACCESS_DENIED; existing development serialization and behavior remain identical, no OOS enablement in that runner and no Task6 runner implementation. This resolves actual strictmypy six union-attribute errors with runtime boundary enforcement rather than casts. If wrong, valid development inputs could be rejected or guarded source semantics changed; focused development runner/sealed tests and full impacted mypy expose regressions.


- Raw source adapters require explicit typed authorization. Pure masking/rebuild helpers cannot read locked sources or publish canonical evidence. Cost if wrong: existing direct callers must migrate to the capability API; copied sources need fresh checked authority.
- Marginal condition/class evidence is gated; intersections remain visible diagnostics. Cost if wrong: a narrow unconfigured cross-cell catastrophe could need an explicit mandatory slice in a future generation, not post-OOS tuning.
- Condition/class economic replays are predeclared independent subsets with the original fixed universe; full fallback aggregate must be positive and meet paired net delta. Cost if wrong: sparse conditions may be conservatively inconclusive or subset analysis may differ from full-path attribution; no reweighting or portfolio claim.
- Failure activation uses the fixed locked-window midpoint. Existing pending pre-failure fills preserve shared accounting; failure-affected fills cannot increase/reverse exposure. Expected absence checks keep null economics. Cost if wrong: a particular failure timing is not covered; future timing grids require a new predeclared generation.
- Wheel canonical execution needs a matching clean source checkout and explicit lock input. Cost if wrong: standalone installations without reproducibility sources cannot authorize evaluation; no unrelated cwd revision is trusted.


## Deferred minors

- Structural ConsumedScope interval validator; actual receipt validation already rejects reversed intervals.
- Duplicate/universe receipt shape consistency; exact manifest matching already rejects substitutions.
- Direct nonzero development-versus-authorized-OOS terminal/reversal equality fixture; shared accounting and active funding are covered separately.
- Fixed cross-run per-table Arrow schemas; versioned metadata/digests are verified, inferred/empty table shapes remain a downstream limitation.

## Review scope rulings

The reviewer did not re-run real-source eligibility/resource evidence or the full suite. Those are verified operator/controller receipts, not reviewer assertions. Month-scale multi-instrument runtime/memory remains unbenchmarked; fixture timing is not an SLA. Numerical gates remain the approved explicit values, never retuned after unlock. Live fills/capacity/brokers/profitability/deployment/portfolio promotion remain outside this phase. RiskPersistence/PBO/formal regime remain deferred. Deliberate private-authority forgery is outside the local capability model; ordinary public raw calls now require a genuine receipt-bound capability. Crash-after-consumption remains fail-closed; known destination conflicts are denied before unlock. Cosmetic chart additions were not expanded. Closing bookkeeping is now complete. Costs if these scope decisions are wrong: new independent benchmark/design/security/live evidence is needed before broader claims, not relabeling the current consumed or blocked period.
