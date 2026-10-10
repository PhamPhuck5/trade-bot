# Phase 7 — passive inference runtime

Date: 2026-10-10. Branch: `feature/predict-engine-phase-07-runtime`.
Base: completed Phase-6 HEAD `11e0e85`. Implementation, fresh review and one fix pass complete;
real candidate admission remains **BLOCKED**.

## Verified prior work and reuse

There was no runtime package or completed Phase-7 task commit at the start of this work.
The implementation reuses canonical input contracts, PIT feature builders, role-owned native
identity processing, model loading, calibration, anomaly exports and fusion from earlier phases.
It does not redo their research/training or repair immutable publications.

## Runtime behavior

The public in-process API and local `describe`/`predict` CLI publish canonical per-task contracts
and deterministic materialization requirements. Exact task/role projection preserves separate
processing/model/calibration/uncertainty identities. Registry configuration follows admission,
requirement publication and feature execution; only identical pure pipeline specs are cached.

Malformed values/masks/ages/coverage or schema mismatch are structural failures, never fallback
triggers. Valid contracted partial-window/bounded-delay classes must belong to the validated
horizon intersection and every fallback task must pass. Healthy input recovers primary on the
next request. Selected-role anomaly runs before the three selected models and frozen fusion.

The effective PIT cutoff never exceeds receipt time under tolerated future clock skew. Other
horizons survive bundle/input/model/programming failures. Audit is optional best-effort append-only
JSONL; records include final written status, fingerprint, detailed assessments and artifact lineage.

## Admission and empirical limit

Activation descriptor JSON binds a Phase-5 bundle to Phase-6 evaluation metadata and the frozen
feature-config manifest. Admission verifies candidate digest, receipt identity/lineage, gate
status and local artifact checksums before native estimator loading. Describe does not load
estimators or market/dataset/prediction tables. Predict loads only the selected role.

PRIMARY_ONLY_VALIDATED requires explicit restricted diagnostic policy and exposes no fallback.
It does not certify paired V1 serving. The real Phase-5 generation has no eligible bundles,
Phase-5.5 has no eligible selected policy, and Phase-6 real preflight is BLOCKED with OOS sealed.
The empty runtime example deliberately activates no real bundle. Controlled synthetic admission
metadata tests software behavior, not OOS performance or deployment readiness.

## Verification so far

- Inherited feature baseline: 67 PASS.
- Task 1 contracts: 15 PASS; Task 2 admission/requirements: 11 PASS; Task 3 features/parity:
  21 PASS; Task 4 gates/router: 12 PASS; Task 5 service: 13 PASS; Task 6 audit/service: 17 PASS.
- First complete Phase-7 focused run: 83 PASS, including actual six-native task/fusion/anomaly
  output parity for both roles, CLI, API replay and source transport parity.
- Additional RED→GREEN regressions cover sparse funding history, candle insufficiency for
  trade activity, canonical condition serialization and registered task-specific pipelines.
- Final current-code Phase-7 matrix: **88 PASS** in 146.18s, no skips.
- Full strict mypy: 116 source files PASS. Ruff PASS. Offline wheel/sdist build and editable
  CLI smoke PASS. Before review: **806 PASS** in 2547.74s (42m27s), no skips.

The installed-wheel smoke also passes from a separate environment with asserted wheel module
origin and locked dependencies bridged from the existing environment. Fresh offline dependency
resolution is limited by absent cached LightGBM index metadata, not by a failed package build.
An initial full-suite run was interrupted too early; the retained diagnostic rerun identifies
the inherited Phase-6 57-scenario first/exact-replay test, previously measured at about 890s.

Execution ledger, task briefs, review, fix diffs and complete logs are preserved in the
[local execution archive](../../.operations/phase07-20261010/phase07-execution-record.zip)
inside this retained worktree (git-ignored). SHA-256:
`9509629bc6eaccf9802faa17bd09c1d03b5bff5df61a503f630404f8e34dd715`.
Archive CRC, 32 entries, 814-test outcome and 116 final source digests were verified before
deleting only this plan's scratch workspace; sibling plan workspaces are preserved.

## Final closure

Final code `cb184e330a47026f9b0e50b13119d95d879fee8b`: **814 PASS** in **2280.69s (38m)**,
no skips. Full Ruff and strict mypy (116 source files), rebuilt offline wheel/sdist, CLI help,
and installed-wheel smoke with asserted origin/source digest PASS. Locked dependencies are
bridged for that installed-wheel check; fresh offline installation remains unverified.

One fresh review found I1 and no Critical/Minor findings. The loader could use changed native
metadata/weights at first use under previously admitted lineage. The fix verifies admitted
references before and after lazy loading, binds native header/binary to the original model
version and caches only after verification. Eight actual-file/service regressions cover both
roles and metadata/model changes before or during load; mismatches return artifact failure,
do not retry another role, and preserve another valid horizon. All eight failed first and pass
after the fix. The initial replacement fixture needed byte-exact LF writing on Windows;
text newline translation was corrected before the valid RED run.

No second independent review was dispatched: the one fix pass is verified by regressions and
the final full suite. See [historical review and fix record](../acceptance/2026-10-10-phase-07-review-and-fix-record.md).
No deferred Minor findings. Branch/worktree retained; no merge/push or real OOS activity.

## Execution rulings and costs

1. Preserve implemented canonical contracts/uppercase roles/IDs, with pipeline bindings alongside:
   changing trained semantics would require new generations; wrong adaptation would cause adapter mismatch.
2. Bind admission to receipt metadata, with explicit primary-only diagnostics and real inputs BLOCKED:
   wrong binding would admit an unvalidated candidate, covered by negative loader tests.
3. Preserve material-class sets/intersections, including combinations, rather than invent conditions:
   wrong mapping would change availability, covered by routing regressions.
4. Isolate programming faults as explicit INTERNAL_RUNTIME_ERROR with traceback; adapter errors stay typed:
   wrong isolation could require log inspection, covered by two-horizon regression.
5. Runtime bundle_paths point to activation descriptor JSON, because plain directories lack Phase-6
   binding: callers must migrate configuration paths; README/CLI tests document the change.
6. One internal result builder replaces duplicate sample-only public helpers: undocumented helper
   imports are unsupported; public API fields/behavior are verified.
7. The completed stable-snapshot full command was recorded without repeating solely for task-done:
   stale evidence would be the cost; source did not change during that run. I1 subsequently triggered
   a new complete 814-test verification on the fixed code.

All fourteen review scope rulings are retained in the archived ledger and historical review.
Real quality/profitability/OOS/deployment, real-data reconstruction, and retraining/calibration/
uncertainty fitting/unlock/re-evaluation are not certified by this software task: their cost is
separate authorized empirical work. Coherent hostile publications, syscall-level hostile writers,
and malicious private Python state are outside trusted-local scope: no adversarial security
guarantee follows from the identity fix. New providers/market_v2/non-native transforms and
family-coverage-only contract redesign need new versioned implementations; formal intervals or
numeric uncertainty correction are not implied by descriptive metadata lineage. Best-effort audit
does not certify transactional/multiprocess/crash/rotation/retention guarantees; traces can be lost.
Production throughput/scheduling/resource/network integration needs independent evidence, with no
live SLA here. Standalone offline installation/cross-machine portability needs dependency cache
metadata. The reviewer did not independently rerun heavyweight controller tests, so that independent
test scope remains narrow. Dormant fallback files were retained in immutable publications, costing
disk space/admission hashing while avoiding unauthorized receipt-breaking repair.
