# Phase 5 artifact handoff

[Real-data acceptance](../acceptance/2026-10-07-phase-05-gbdt-research.md) records the exact scope,
producer, checksums, gates and measurements. The January-to-September 2026 snapshot was reused
without changing the accepted Phase 4 folds or fetching full history.

## Result

Generation `230e7ba05b273b73106f0220` is RESEARCH_COMPLETE_NO_ELIGIBLE_BUNDLES.
All 18 task/horizon/role units, 36 family studies and 540 trials completed. Thirteen predictive
units PASS; five are rejected. Horizon 5 has complete passing predictive pairs but fails frozen
single-row latency and coordinator RSS limits. Horizon 15 lacks a passing primary return model;
horizon 60 lacks passing direction/return pairs. No eligible production bundle was published.

## Artifact map

Root: `D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220`.

| Path | Purpose |
|---|---|
| identity.json, lineage.json, config.json | Frozen data/code/lock/config identities and environment |
| fold-manifest.json, oos-seal.json | Reused Phase 4 development folds and sealed OOS boundary |
| contracts.json, processing.json | Immutable role-owned contracts, typed orders and processing IDs |
| checkpoints/study-*, trial-*, fit-*, final-*, unit-* | Checksummed immutable resumable outcomes, native models, fit resources and OOF |
| analysis/<task>-h<horizon>-<role>/selection.json | Both family comparisons, gates, conditions, seed evidence and selection |
| analysis/.../metrics.json, plots and explanation artifacts | Group/fold diagnostics, native importance/contributions, permutation and rank variability |
| analysis/.../cross-calibrated-oof.parquet | Chronological direction calibration OOF, including explicit warmup |
| bundles/horizon-e858fdce... | Rejected h5 native/JSON artifact with durable resource receipt; production loader refuses it |
| summary.json, report.md, checksums.json, completion.json | Final research result; completion published only after MLflow/report finalization |

Local MLflow parent: `89ee90b00b024293aa7301e86f2a7ca2`. Study/trial/fit receipts preserve lineage,
fold support, early-stop/final rounds, seed and resource measurements without excessive tiny-file
fold-run duplication. Completed fits are reused on resume; corrupted checkpoints fail closed.

## Model and integration boundaries

LightGBM/XGBoost use CPU native models with ordered dense float64 inputs and native NaNs.
There is no imputer/scaler copied between roles. Each primary/fallback task owns its processing,
input contract, fitted model, calibrator/residual summary and supported-condition evidence.
Direction uses DOWN/FLAT/UP; return remains signed simple return; risk uses log1p/expm1/clamp.
HPO early stopping uses only a nested purged development-train tail, never outer validation.

Fusion is deterministic/versioned per horizon. It requires all three tasks for both roles,
a common eligible population, nonempty supported-condition intersection and exported Phase 4
anomaly gates. SUSPICIOUS preserves score with a warning; UNSAFE blocks it. Typed payload
interfaces contain model inputs/health fields without Historian/exchange transport details.
Model errors or incompatible contracts do not silently route to fallback.

The h5 artifact is evidence for reviewing the resource failure. Its receipt/manifest is
RESOURCE_BUDGET_EXCEEDED and `load_horizon` returns FUSION_UNAVAILABLE. Moving that directory or
loading individual native models does not make it an eligible bundle. h5 primary direction is
UNCALIBRATED and cannot provide sizing confidence even though its raw predictive gate passes.

## Verification and downstream use

Independent direct native replay checks 237 first/middle/last-fold fits, both families and all
retained seeds. It verifies original development identities/targets/weights, prediction parity,
weighted losses and paired Phase 4 reference losses. Dataset/OOS hashes remain unchanged.
External verification receipts are in `D:/AIproject/predict-engine/candidates/verifications`;
see acceptance for exact names and command. The committed test suite covers isolation, leakage,
condition refit lifecycle, checkpoint failure/resume, tracking finalization, role-processing
ownership, native serialization and golden bundle/fusion parity.

No eligible Phase 6 candidate is available from this execution. Phase 6 alone owns locked OOS
and cost-aware backtesting; Phase 5.5 research simulation was not executed in this task.
