# Phase 7 — passive inference runtime

Date: 2026-10-10. Branch: `feature/predict-engine-phase-07-runtime`.
Base: completed Phase-6 HEAD `11e0e85`. Implementation/full verification complete; fresh review pending;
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
  CLI smoke PASS. Full suite: **806 PASS** in 2547.74s (42m27s), no skips; fresh review pending.

The installed-wheel smoke also passes from a separate environment with asserted wheel module
origin and locked dependencies bridged from the existing environment. Fresh offline dependency
resolution is limited by absent cached LightGBM index metadata, not by a failed package build.
An initial full-suite run was interrupted too early; the retained diagnostic rerun identifies
the inherited Phase-6 57-scenario first/exact-replay test, previously measured at about 890s.

Execution ledger and complete logs are scoped to this plan's `.superpowers/sdd` directory.
