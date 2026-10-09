# Phase 6 review and final fix record

Historical review below applies to b73b28a before the final fix pass. All nine Important findings were addressed at 728b025 and verified by RED→GREEN regressions and the final 718-test green suite. No second independent review was performed.

# Phase 6 final branch review

Reviewed base `f02c0b94c7a0121ce43e1d87f24c28520f9ce7eb` through head `b73b28a62ceb592879bcda9497d8479e5d804e51`. This is the single whole-branch review requested by the executor. Source, index, HEAD, and branch remained unchanged. Only this report was written. No subagents, real-source reads, fitting, unlocks, or broad suite runs were performed.

## Verified implementation properties

- `validation/source.py:118` binds shared replay authorization to the private source proof, payload digest, receipt, actual window, universe, horizon, and selected policy. The shared simulation diff preserves existing accounting operations and adds bounded authorization; it does not change fixed weights, costs, fills, funding, expiry, or terminal arithmetic.
- `validation/lifecycle.py:43` uses an exclusive owner-token registry lock and durable no-overwrite receipt publication. Overlap ignores mutable dataset identifiers. `validation/runner.py:68` checks consumption before comparator fitting; the replay branch rehydrates existing comparator references and does not call the fitter.
- The baseline capital signal in `validation/predictions.py:458` uses the reference direction probabilities, reference return and risk predictions, and the frozen candidate anomaly/fusion policy. `validation/runner.py:130` normalizes comparator IDs for capital replay; it does not replace reference values with candidate scores. No separate baseline-score substitution was found.
- Reports read the persisted JSON/Parquet files in `validation/reporting.py:79`; the publication reader checks the exact 17 names, byte digests, table logical digests, receipt identity, and manifest identity. The public documents distinguish controlled fixture execution from blocked real inputs.

## Critical

None identified.

## Important

### 1. Real reference predictions are never eligible for paired metrics

**Evidence:** `predictEngine/src/predict_engine/validation/predictions.py:412` emits all available reference tasks with `prediction_status="AVAILABLE_RAW_UNCALIBRATED"`; direction receives only `raw_probabilities`. The later reference fusion update at line 470 does not change either property. `validation/metrics.py:36` requires exactly `prediction_status == "AVAILABLE"`, and additionally calibrated probabilities for direction. Both `predictive_metrics` and `stress.degradation_matrix` use this predicate.

**Effect:** Every real candidate/reference pair is discarded, including return and risk pairs. An otherwise eligible run always has zero primary paired support and cannot validate. Reference fallback support is also always zero. The successful native integration currently proves publication/replay equality, not nonzero real reference metric support.

**Focused proof:** A read-only Python invocation constructed the producer's actual status/value shape for each of the three tasks, using existing typed fixture factories. Candidate combined rows returned `paired_examples=0` with `MISSING_PAIRED_PREDICTION` for direction, forward return, and realized risk.

**Fix:** Score frozen uncalibrated references using their native probabilities on the reference side without inventing a fitted calibrator. Define and use an availability/evaluated-value contract shared by the producer, paired metrics, and matrix. Add a native producer-to-metrics assertion covering all three tasks and fallback support.

### 2. Existing simulated variants are assigned to the natural capital path

**Evidence:** Phase 3 serialization in `datasets/artifacts.py:132` retains `feature_variant_id`, `variant_kind`, and `missingness_scenario_id`, but has no `path_id`. `validation/predictions.py:119` defaults every such row to `natural`, including `simulated_gap`, which `validation/source.py:217` explicitly admits. `authorized_replay_inputs` then selects every direction record on that path; `simulation/inputs.py:24,91` rejects duplicate `(decision_time, instrument)` keys. The existing Phase 5.5 `simulation/replay_source.py:119` already distinguishes natural and simulated paths. The new integration fixture at `tests/integration/test_locked_oos_validation.py:19` removes alternate OOS variants before calling the runner.

**Effect:** A legitimate dataset containing a natural example and simulated variants for the same decision is consumed, then fails replay with `PREDICTION_ORDER_INVALID`. With noncoincident simulated decisions, simulated evidence is instead mislabeled natural. Raw stress rebuilding likewise puts all source variants on one scenario path.

**Fix:** Derive stable, separate paths from immutable variant/scenario identity before prediction, pairing, metrics, and capital replay. Define the canonical source population for each raw stress path so the same base decision is not replayed multiple times. Exercise the runner with an original plus simulated variant at the same decision; do not remove those inputs to make the fixture pass.

### 3. Fallback validation has no economic gate or condition-level economic evidence

**Evidence:** `validation/stress.py:286` computes only predictive loss and calibration in the degradation matrix. Its returned rows contain no economic result/support/completeness. `validation/runner.py:298` passes only `primary_economics` to `gate_horizon`; the condition rows at line 299 come from that predictive matrix. `validation/gates.py:136` checks condition/class support, predictive degradation, and calibration, followed by scenario-wide stress. It never checks natural fallback net results, paired economic degradation, executed-trade support, or missing fill/funding per supported condition/class.

**Effect:** Once finding 1 is fixed, catastrophic or incomplete natural fallback economics can receive full `OOS_VALIDATED_CANDIDATE`; a healthy primary or aggregate stress result can hide it. This violates design sections 11.3 and 14.2 and the explicit request to check negative/missing fallback economics.

**Focused proof:** With passing primary evidence and predictive condition/class evidence, `gate_horizon` returned `OOS_VALIDATED_CANDIDATE` even when every supplied condition row additionally declared `net_pnl=-1000` and `economic_complete=False`. Those properties are ignored; the actual matrix producer does not emit them at all.

**Fix:** Produce paired natural fallback economic evidence and explicit support/completeness for each required condition and class, plus the required aggregate natural-gap comparison. Gate these persisted results independently from primary and whole-scenario economics, retaining fixed universe weights and separating event-study and capital semantics.

### 4. Failure scenarios do not inject their declared failures

**Evidence:** `validation/stress.py:405` handles every failure code by replacing all already-computed task outputs with null/no-prediction records. At line 445, `failed_closed` merely verifies those assigned values; lines 450 and 470 then force `PASS` and zero degradation. The code never invokes a native exception, missing/corrupt artifact, schema mismatch, missing task, or unsafe anomaly at its actual boundary. `EXECUTION_PRICE_MISSING` and `FUNDING_DATA_UNAVAILABLE` use the same prediction rewrite and do not remove a fill or payment/coverage input.

**Effect:** The canonical report claims all failure scenarios passed without exercising the behavior it claims to test. A broken failure-to-fallback route or missing-input accounting behavior would still pass. Since all predictions are erased for the whole period, the evidence also avoids failure while a position is already open and the required hold/expiry behavior.

**Fix:** Use bounded, non-mutating injection adapters at the real model/artifact/schema/task/anomaly/execution/funding boundaries, invoke the real downstream route/accounting logic, and check the observed stable reason and exposure behavior. Persist unavailable/inconclusive evidence if a scenario is not implemented; do not report a successful injection from assigned expected outputs.

### 5. Class/condition gates still require adequately supported Cartesian intersections

**Evidence:** `validation/stress.py:318` emits condition × mandatory-class cells and computes support separately for each cell. `validation/gates.py:142` includes every nonempty cell matching a condition/class; line 160 requires every one of those cells to have `status="PASS"`. The support check using `max` does not remove this extra quality requirement.

**Focused proof:** Constructed 100 bounded-delay-only examples, 100 partial-window-only examples, and one example carrying both classes, with identical valid candidate/reference outputs for all three tasks and `min_slice_examples=100`. Each required marginal has 101 paired examples. Matrix diagonal cells had 101/PASS; cross cells had 1/INSUFFICIENT. All marginal support subgates passed, but every quality subgate failed and the result was `PRIMARY_ONLY_VALIDATED`.

**Effect:** Adding one healthy multi-class observation changes adequately supported independent class evidence into failure. This contradicts the recorded ruling that condition and mandatory-class gates are independent and must not introduce a Cartesian support requirement.

**Fix:** Compute deduplicated marginal evidence for each declared condition and each mandatory class and gate those rows. Keep intersection diagnostics separate unless explicitly frozen as mandatory slices. Do not simply ignore potentially poor intersection rows without preserving their diagnostics.

### 6. Correct required-funding-missing behavior necessarily fails full validation

**Evidence:** `validation/source.py:392` intentionally removes funding events and coverage for `required_missing`. With active perpetual exposure, the unchanged simulator marks net evidence unavailable (`simulation/simulator.py:158`), so stress gets `net_pnl=None`. `validation/stress.py:439` cannot calculate degradation, produces `OOS_INCONCLUSIVE` at line 457, and `validation/gates.py:180` requires every declared scenario to have `PASS` plus finite degradation. Required-missing is a mandatory configured funding scenario.

**Effect:** Even with complete observed funding in the canonical run and correct fail-closed behavior in the intentionally missing scenario, an actively trading perpetual candidate cannot achieve full validation. The scenario tests absence handling, yet its acceptance requires an economic number that must remain unavailable. This is separate from finding 4: the `kind="funding"` path really does suppress coverage.

**Fix:** Separate expected failure-behavior checks from economic degradation checks in the frozen scenario result/gate contract. For required missing funding, verify explicit unavailable net evidence and proper accounting/exposure handling; retain null net/degradation rather than inventing zero. Add an active perpetual acceptance case with observed canonical funding and intentionally suppressed stress funding.

### 7. The public raw-snapshot reader bypasses receipt and frozen-source binding

**Evidence:** `validation/stress.py:41` accepts `ref`, `roots`, and `manifest`, reads every normalized batch, and returns OOS records without requiring or verifying a receipt. A legitimate frozen manifest already exists before `unlock`. The only manifest-specific lookup is the dataset ID; the supplied raw ref need not equal `manifest.request.raw_snapshot`, and batch refs are resolved against caller-supplied roots rather than the manifest's captured file proof. `rebuild_stress_rows` at line 140 also accepts an arbitrary `StressScenario` without verifying membership/equality in the frozen configuration.

**Effect:** A direct use of these public adapters can read locked raw OOS before consumption or rebuild with another self-checksummed same-dataset snapshot/undeclared scenario. The normal runner calls `verify_receipt` first, but that does not make these independently exposed boundaries receipt-bound, unlike `read_oos` and the shared replay APIs.

**Fix:** Make raw OOS access require a freshly verified receipt-bound capability, resolve the exact frozen raw/batch refs through its captured provenance, and authenticate scenario identity before rebuilding. Keep generic pure masking helpers separate from the canonical authorized raw-reader/rebuilder API. Add direct pre-unlock, source substitution, and undeclared-scenario rejection tests.

### 8. Publication conflicts are checked only after OOS consumption and evaluation

**Evidence:** `validation/runner.py:70` freezes comparators, line 72 consumes the period, and line 341 finally invokes `write_evaluation`. The actual `<output_root>/<evaluation_id>` existence/safety check is only in `validation/artifacts.py:87`. Neither the preflight nor the pre-unlock runner checks/reserves that destination after the manifest identity is known. The comparator-directory check concerns a different path.

**Effect:** An already occupied final destination causes `ARTIFACT_ALREADY_EXISTS` only after receipt consumption and all OOS work. The original design section 7.1 explicitly makes output-directory eligibility a pre-unlock condition. The final no-overwrite protection is correct, but its timing does not protect the one-time evaluation from a known publication conflict.

**Fix:** Validate output-root safety and validate/reserve the concrete final destination before `unlock`, while retaining the final atomic no-overwrite check. Add a runner ordering test proving destination conflict causes no unlock/OOS scan.

### 9. A wheel-installed CLI cannot calculate its environment identity

**Evidence:** `validation/cli.py:24` always reads `Path(__file__).resolve().parents[3] / "uv.lock"`; `main` calls it unconditionally at line 178, even when `--environment-checksum` is supplied. `predictEngine/pyproject.toml:42` packages only `src/predict_engine`, not a lock file at that relative installed location.

**Focused proof:** Evaluated the function with the ordinary installed module location `.venv/Lib/site-packages/predict_engine/validation/cli.py`. It attempted `.venv/Lib/uv.lock` and raised `FileNotFoundError`. `--help` exits before this code, so installed-help verification does not cover the defect.

**Effect:** A normally wheel-installed `predict-engine-validate --stage preflight/run/replay ...` fails before preflight despite valid inputs. The editable checkout invocation happens to work.

**Fix:** Provide an explicit, authenticated environment-lock input or ship/resolve reproducibility metadata using a supported installed-package mechanism, and validate the actual running code revision without depending on an unrelated working directory. Test a real installed invocation through environment discovery, not only argument help.

## Minor / retained predecessor concerns

- `validation/contracts.py:310`: `ConsumedScope` still accepts a reversed interval structurally, but `lifecycle._validate_receipt` rejects it before registry use. Retain as optional local schema consistency, not a demonstrated consumption bypass.
- `validation/lifecycle.py:83`: duplicate scopes or unequal universes across scopes remain structurally possible, but exact-manifest matching rejects them. Retain the predecessor's consistency-hardening classification.
- The predecessor's active accounting-equivalence fixture concern is partially addressed by `tests/validation/test_metrics_gates.py:258`, which exercises actual active shared cost/funding/daily accounting. The direct development-versus-authorized-OOS equivalence test still uses an empty prediction stream. A nonzero-exposure equality assertion covering terminal endpoint/reversal remains useful; the reviewed simulator diff itself does not alter accounting.
- Table schemas in `validation/artifacts.py:52,173` are inferred from current rows and verified by metadata/digest, not against fixed per-table Arrow schemas. Empty tables become only an empty `status` column. This makes schema version 1 less useful for downstream consumers. Freeze explicit per-table schemas before relying on cross-run schema compatibility.

## Verification performed and limitations

Read the official plan, design, progress rulings, predecessor Task 1–3 reviews, the production validation modules, the whole shared-simulation diff, targeted inherited assessment/population/baseline/fusion/dataset code, and relevant new tests. The initial combined tool output was truncated; relevant omitted sections were recovered in narrower reads. Examined paths for source/receipt authorization, replay rehydration, observed outcome tail exclusion, funding, fixed-weight accounting, report derivation, and native/reference capital fusion.

Two compact read-only Python invocations using `python -B` established findings 1, 3, 5, and 9; their outputs are described above. These did not fit models, read any real dataset, write bytecode, or run a suite. The executor's reported native first/replay and static checks are not restated as independent reviewer test results. The stable full suite was already running and was not duplicated. No final-suite success is claimed here.

The previously fixed native seed/family, task-calibration binding, explicit unavailable reference output, per-event reauthentication, and quadratic reference/ablation joins were inspected in the current source. Their fixes remain present. DSR correctly leaves cross-trial variance unavailable rather than substituting daily variance. Outcome-tail examples remain present and excluded from paired scoring. Missing targets are rejected by the canonical source reader rather than converted into scores. No trading-profitability claim follows from these observations.

## Declined to judge

- Actual real-source eligibility, source-export history, and economic quality: the supplied sources are explicitly ineligible and must not be loaded; this review did not access them.
- The reported operator CPU/RSS/time/scanner spies and before/after original-source SHA evidence: treated as executor evidence, not independently rerun against real inputs.
- Whole-suite final pass status: a run was already in progress; duplicating it was prohibited and unnecessary for this code review.
- Absolute runtime/memory feasibility for a month-scale multi-instrument OOS/stress report: no real-source benchmark was authorized; inspected algorithmic paths but did not extrapolate fixture timings into a measured guarantee.
- Whether the chosen frozen numerical gate thresholds are economically optimal: they are explicit approved operator choices, not parameters this review may retune.
- Live fills, capacity, broker behavior, profitability, runtime deployment, champion promotion, and cross-horizon portfolio management: explicitly outside Phase 6 and not claimed by the implementation.
- RiskPersistence, PBO, and a formal regime model: explicitly deferred by the design; their absence is not a finding.
- Strong protection against a caller deliberately forging Python private objects or rewriting both immutable source bytes and all authenticated authority state: outside the stated local capability model. Finding 7 concerns ordinary public adapter calls and does not require such forgery.
- Automatic recovery/refitting after a crash following receipt publication: fail-closed consumption is an explicit ruling; I did not demand automatic recovery that could create another selection run. Finding 8 concerns a known, checkable conflict before consumption.
- Cosmetic chart polish and speculative additional financial metrics beyond the declared contract: no extra scope requested. Persisted-number derivation was reviewed.
- Final acceptance/report bookkeeping that intentionally remains pending until suite/review completion: explicitly planned closure work, not a missing implementation finding.

## Assessment

**Ready to merge: No — needs the Important fixes.** The controlled end-to-end run demonstrates immutable publication and deterministic replay, but it does not currently establish a usable successful eligible validation path. Real reference evidence is systematically discarded; other paths can either overreject sound evidence or accept missing fallback/failure evidence. Address the confirmed boundary and metric/gate issues with focused producer-to-consumer regressions, then perform the single planned scoped fix review.

## Final fix evidence

Final code `728b025326f30d5d8db8d20a3a4f6ab0cdee1e2d`: **718 tests PASS** in 1493.80 seconds. Full Ruff, strict mypy (103 files), offline wheel/sdist build and installed CLI pass. Actual wheel preflight from a non-Git directory verifies explicit source-root and environment-lock.

The single fresh whole-branch review found nine Important issues and no Critical. All nine were fixed in one RED→GREEN pass; genuine six-native first/exact-replay verification passed in 890.06 seconds, complete validation/simulation coverage passed 359 tests, active receipt-bound raw/funding cases passed, and final whole-suite verification passed as above. No second reviewer was dispatched, following executing-plans; final fixes are verified by regressions and the green full suite, not by an additional independent approval.

Real preflight was repeated at this clean fixed revision. It still returned BLOCKED, SEALED/NOT_EVALUATED, zero scanner/fit/load/comparator-fit attempts, no registry, and unchanged source/seal/spec SHA. Audit: `D:/AIproject/predict-engine/validation/.operations/phase06-20261010/metadata-check-01/audit.json`. Actual worker affinity `[0]`; peak RSS 329,678,848 bytes; elapsed 233.60 seconds under 3 GiB/1800 seconds. Receipt: `preflight-b5f974033c961eac060f21dcd2ec4f3b7d342b81ecb4daa0991087fa234dfb04`.

Phase 6 engine implementation and controlled verification are complete. Actual locked-OOS validation remains blocked by upstream eligibility/config/raw prerequisites; no profitability or production claim follows. Branch/worktree retained; no merge or push.

# Single final fix pass

Review base f02c0b9, reviewed HEAD b73b28a. All nine Important findings stand. No Critical.

| Finding | Correction | Evidence |
|---|---|---|
| I1 reference availability | Actual AVAILABLE_RAW_UNCALIBRATED references use frozen raw probabilities; no calibrator invented | Three task-shaped RED→GREEN tests; actual native metric support asserted in integration |
| I2 source paths | Shared Phase5.5 path_identity used in record/pair identity; only natural source stream is copied to execution/failure scenarios; canonical raw rebuild deduplicates strict base outcomes | Meaningful same-decision original/sim RED→GREEN; genuine per-comparator capital stream regression PASS65.42s; first/replay integration pending |
| I3 fallback economics | Persist independent constant-notional natural fallback subset replays for every condition/class and aggregate; pairs, trades, completeness, drawdown, turnover, reconciliation and net comparison gated | Negative/incomplete economic proof RED→GREEN; actual authorized native producer comparison asserted |
| I4 failure injection | Non-mutating actual booster error, artifact loader, schema removal, missing task and unsafe anomaly response with real frozen fusion; unsupported source observations withheld; fill/funding suppressed through source-owned replay proof after fixed midpoint | Five real-native boundary tests RED→GREEN34.46s; actual held-position/exposure behavior uses shared simulator; integration pending |
| I5 marginal support | Marginal condition/class rows deduplicated independently; intersections retained as diagnostic rows | 101-per-marginal / 1-cross-cell RED→GREEN |
| I6 intentional absence | EXPECTED_UNAVAILABLE behavior verdict requires actual accounting reason, null PnL/degradation and incomplete economics; economic scenarios still need finite degradation | Active perpetual shared accounting RED→GREEN; authorized observed payment vs missing funding and canonical raw tests2PASS81.75s |
| I7 raw access | Typed receipt-bound private raw capability; exact frozen ref/physical path/batch refs; frozen scenario and strict outcome binding; generic pure rebuild separate | Direct pre-unlock RED→GREEN; source-copy/undeclared-scenario rejection; genuine authorized rebuild |
| I8 pre-unlock output | Owned concrete evaluation-directory reservation spans unlock through atomic publication; never overwrites or removes another owner's token | Unlock spy RED→GREEN |
| I9 installed CLI | Explicit environment-lock + source-root; installed runtime source bytes must match the clean checkout; Git discovery scoped to that checkout | Ancestor lookup RED→GREEN; actual offline wheel install from non-Git cwd2PASS |

Full covering validation/simulation milestone359PASS658.63s. Focused metric/publication/wheel24PASS20.39s. Full Ruff and mypy103files pass; offline wheel/sdist build pass. Final whole suite still required after stable commit. No second reviewer is dispatched, per executing-plans.

Additional integration-discovered fix: explicit unavailable reference counterparts for both roles remain in predictive output, but capital projection merges only those identical no-prediction identities into one UNAVAILABLE event. Conflicting available outputs still reject. Meaningful projection regression RED→GREEN. This does not erase metric support or expand allocation.

Decisions and costs:
- Raw source adapters require explicit typed authorization. Pure masking/rebuild helpers cannot read locked sources or publish canonical evidence. Cost if wrong: existing direct callers must migrate to the capability API; copied sources need fresh checked authority.
- Marginal condition/class evidence is gated; intersections remain visible diagnostics. Cost if wrong: a narrow unconfigured cross-cell catastrophe could need an explicit mandatory slice in a future generation, not post-OOS tuning.
- Condition/class economic replays are predeclared independent subsets with the original fixed universe; full fallback aggregate must be positive and meet paired net delta. Cost if wrong: sparse conditions may be conservatively inconclusive or subset analysis may differ from full-path attribution; no reweighting or portfolio claim.
- Failure activation uses the fixed locked-window midpoint. Existing pending pre-failure fills preserve shared accounting; failure-affected fills cannot increase/reverse exposure. Expected absence checks keep null economics. Cost if wrong: a particular failure timing is not covered; future timing grids require a new predeclared generation.
- Wheel canonical execution needs a matching clean source checkout and explicit lock input. Cost if wrong: standalone installations without reproducibility sources cannot authorize evaluation; no unrelated cwd revision is trusted.

Deferred Minor findings: structural ConsumedScope interval validation; duplicate/universe receipt shape consistency (actual matching rejects); direct nonzero dev-versus-OOS terminal/reversal equality fixture; fixed cross-run Arrow table schemas. Do not fix them during this single Important fix pass.
