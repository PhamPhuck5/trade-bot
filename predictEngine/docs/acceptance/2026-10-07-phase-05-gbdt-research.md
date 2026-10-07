# Phase 5 real-data research acceptance

Run dates: 2026-10-06 to 2026-10-07 (Asia/Saigon).
Implementation and research execution are complete. The research result is
**RESEARCH_COMPLETE_NO_ELIGIBLE_BUNDLES**, not a production promotion.
All 18 units and both families ran; 13 units PASS, three fail candidate gates and two fail
condition eligibility. Horizon 5 fails the frozen resource gate. Horizons 15 and 60 lack required
passing task pairs. Locked OOS remains **SEALED/NOT_EVALUATED**.

## Authority and execution scope

The user requested execution of the original
[Phase 5 design](../specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md),
including its r2 independent primary/fallback processing requirements. The authoritative main
working-copy spec SHA at execution/recheck is
`257524b34a9b32cda73250fda7ea773c87a38fd3503f3e71e614f83e69127201`.
The branch's inherited spec snapshot is older (SHA
`0b0bfd3d4de4b800e05a7725ea9120c6802546fee03e58c4408cc508a5916eed`);
the original specs/plans were deliberately left untouched. Implementation includes role-owned
processing IDs, ordered typed inputs, transform checksums and calibration/state ownership from r2.
The two agent-created replacement design/plan files were removed as requested.

Phase 3.5 exported only the snapshot beginning January 2026. This execution reuses accepted
Phase 4 dataset/contracts/folds/baselines; it does not claim full history. Dataset
`0aa3e6db161885506c93509b` has 1,065,336 rows and 151,396,242 Parquet bytes.
Decision timestamps run from `2026-01-01T01:00:00Z` through `2026-09-04T15:31:00Z`.
BTCUSDT is the target; ETHUSDT/SOLUSDT are context; horizons are 5/15/60 minutes.
Funding/OI remain missing under the accepted point-in-time source semantics.

Accepted Phase 4 experiment: `62cc731ed40ac53f86d513ea`.
Protocol: nine expanding development folds, initial train 90 days, validation/step 14 days,
61-minute purge/gap/embargo, minimum eight evaluable folds, last 30 days sealed OOS.
There was no fold replanning, budget reduction or post-metric gate relaxation.

## Frozen lineage and evidence

- Branch: `feature/predict-engine-phase-05-gbdt`, based on Phase 4 `f9e46bc`.
- Fitting producer: `ae50b5a3bb0f7b02e76613c96faff0fbd9bbe1fa`, clean code, no patch.
- Generation: `230e7ba05b273b73106f0220`.
- Root: `D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220`.
- MLflow parent: `89ee90b00b024293aa7301e86f2a7ca2`.
- Config ID: `1fa440e938e271933477089f80034c1fa86762adae06370a90df9d730c19b7cf`.
- Dataset SHA: `8057d3d1fce26662484faed1206f5391a779165c55ea7bf0161f619d9000b978`.
- Fold manifest SHA: `a7671902736b3ff402076b132c1104dd80d43840cacffb0c653ee04c24e91934`.
- Baseline manifest SHA: `1e6ca3fd1b3870868a9fa966e1c094177d3683a1d1a269b56cf282661b53fe74`.
- Lock SHA: `6eab97312661c8a8270f843fd2204b31d81566063f45f2d0d896d815a16ddd86`.
- Completion checksum-manifest SHA: `192bf930de61add805d63ce87bad68f5677bba4f1b393730c3ee5c28390d5b8c`.
- OOS seal file SHA before/after: `7958c8f4004fff549069302f838669d9f2695902914e90a2a0f58cec58938a99`.

Python 3.13.5; LightGBM 4.7.0; XGBoost 3.4.1; Optuna 5.0.0; NumPy 2.5.3;
scikit-learn 1.7.2; Arrow 21.0.0; MLflow 3.4.0; psutil 7.2.2.
Hardware: AMD Ryzen 7 7840HS (8 physical / 16 logical CPUs), RAM 16,309,932,032 bytes,
Windows 11. CPU workers run sequentially with one thread.

All 36 studies completed their frozen budgets: **540 completed trials** (20 LightGBM + 10 XGBoost
per unit), max 300 rounds, nested purged 14-day inner early-stop tail and patience 30.
Both top family candidates were evaluated on all nine folds. Selected candidates ran seeds
42/43/44: **54 seed evaluations / 486 seed-fold evaluations**. Accepted fallback condition sets
were frozen before one supported-population refit; no iterative condition pruning was used.

Direction losses below are log loss; return/risk losses are MAE in original target units.
Win rate and median are paired against the accepted Phase 4 reference population and weights.

| Task | Horizon | Role | Family | Result | Fold win rate | Median loss | Baseline median | Calibration |
|---|---:|---|---|---|---:|---:|---:|---|
| direction | 5 | PRIMARY | lightgbm | PASS | 1.000 | 0.436658706 | 0.442818285 | UNCALIBRATED |
| direction | 5 | FALLBACK | xgboost | PASS | 1.000 | 0.442386385 | 0.447595056 | CALIBRATED |
| direction | 15 | PRIMARY | lightgbm | PASS | 0.889 | 0.797344431 | 0.801735903 | CALIBRATED |
| direction | 15 | FALLBACK | lightgbm | PASS | 0.889 | 0.802647064 | 0.807497007 | CALIBRATED |
| direction | 60 | PRIMARY | lightgbm | CANDIDATE_GATE_FAILED | 0.556 | 1.04713876 | 1.04341179 | UNCALIBRATED |
| direction | 60 | FALLBACK | lightgbm | INSUFFICIENT_CONDITION_SUPPORT | 0.667 | 1.04906987 | 1.04617928 | UNCALIBRATED |
| forward_return | 5 | PRIMARY | xgboost | PASS | 0.778 | 0.000774331793 | 0.000776389128 | - |
| forward_return | 5 | FALLBACK | lightgbm | PASS | 0.889 | 0.000764664134 | 0.000764777192 | - |
| forward_return | 15 | PRIMARY | lightgbm | CANDIDATE_GATE_FAILED | 0.556 | 0.00136122 | 0.00136383131 | - |
| forward_return | 15 | FALLBACK | xgboost | PASS | 0.778 | 0.0013466557 | 0.00134723807 | - |
| forward_return | 60 | PRIMARY | xgboost | CANDIDATE_GATE_FAILED | 0.444 | 0.00258715048 | 0.00258555762 | - |
| forward_return | 60 | FALLBACK | lightgbm | INSUFFICIENT_CONDITION_SUPPORT | 0.444 | 0.00258024054 | 0.00258058911 | - |
| realized_risk | 5 | PRIMARY | lightgbm | PASS | 1.000 | 0.000324898497 | 0.000345455728 | - |
| realized_risk | 5 | FALLBACK | lightgbm | PASS | 1.000 | 0.000334548706 | 0.000359396056 | - |
| realized_risk | 15 | PRIMARY | lightgbm | PASS | 1.000 | 0.000475668004 | 0.000507520335 | - |
| realized_risk | 15 | FALLBACK | lightgbm | PASS | 1.000 | 0.000487829255 | 0.000522309605 | - |
| realized_risk | 60 | PRIMARY | lightgbm | PASS | 1.000 | 0.000852717941 | 0.000914846614 | - |
| realized_risk | 60 | FALLBACK | lightgbm | PASS | 1.000 | 0.00086805726 | 0.000934671609 | - |

Every accepted fallback retains `bounded_delay` and `partial_core_window` with separate evidence.
Rejected fallback units retain an empty supported set and cannot enable routing.
Direction h5 PRIMARY publishes identity temperature 1.0 / UNCALIBRATED and is ineligible for
sizing confidence. Accepted direction calibrators use earlier-fold OOF only; warmup folds are
excluded from calibrated aggregate evaluation. Return/risk residual summaries are descriptive.

## Resource rejection and packaging

The rejected horizon artifact is
`horizon-e858fdce26c68f7669f356bbbd54f645a5efa4bab17854a1ceee7ba120fc0f2a`.
It contains six native supervised models, two exported Phase 4 anomaly gates, independent role
processing/contracts/calibration, generated interfaces and deterministic fusion metadata.
Its receipt/manifest status is RESOURCE_BUDGET_EXCEEDED; it is not an eligible candidate.

| Measurement | Primary | Fallback | Frozen limit |
|---|---:|---:|---:|
| Single-row p95 | 73.511 ms | 86.748 ms | 50 ms |
| Batch 256 p95 | 98.189 ms | 111.470 ms | 250 ms |

Native-load/inference coordinator peak RSS: **3,339,456,512 bytes**, above the
3,221,225,472-byte process limit. The observed peak includes the research coordinator's retained
state; it is not a standalone inference-process benchmark. Logical bundle size at benchmark:
8,903,352 bytes, below 256 MiB. Each role/size used 20 warmups and 100 timed predictions.
Production loading of this checksummed artifact independently returns FUSION_UNAVAILABLE.
No latency/RAM threshold was changed after measurement.

Final generation logical output: 961,877,555 bytes. Generated allocated output plus tracking
growth: 5,058,199,552 bytes, below 6,000,000,000. Operator allocation: 16,854,941,696 bytes,
below 30,000,000,000; free D space: 10,047,455,232 bytes. exFAT allocation is counted separately
from file lengths. Horizon 15/60 outcome is FUSION_UNAVAILABLE / TASK_PAIR_GATE_NOT_PASSED.

## Verification

- Fresh full suite: **352 passed**; Ruff PASS; mypy PASS (74 source files);
  source distribution and wheel build PASS.
- CLI replay at the clean producer revision: **REPLAY_PASS**, 237 representative model replays,
  maximum prediction error **0.0**.
- Independent verifier: **237 native model replays**, both families, all retained seed fits on
  first/middle/last development folds, all rows on those folds. Native error is **0.0**.
- Independent ID/target/label-end-time/normalized-weight checks PASS. Recomputed candidate loss
  agrees with fit receipts. **237 paired baseline losses** agree with reports; maximum error
  `2.220446049250313e-16`. All 18 selected median calculations agree.
- Dataset and OOS seal checksums remain unchanged. OOS interval is
  `[2026-08-05T15:32:00Z, 2026-09-04T15:32:00Z)`, 129,600 sealed rows.
- Resource-rejection audit verifies bundle checksums, required task/role/gate references,
  supported-condition intersection and production loader rejection.
- Receipts live outside the immutable generation, under `candidates/verifications/`:
  `230e7ba05b273b73106f0220-cli-replay.json`,
  `230e7ba05b273b73106f0220-independent-replay.json`,
  `230e7ba05b273b73106f0220-paired-metric-audit.json`,
  `230e7ba05b273b73106f0220-resource-rejection-audit.json`.

Run from the implementation worktree environment (the main checkout has not been merged):

```powershell
Set-Location C:/Users/ADMIN/Documents/code/py/bot/.worktrees/predict-phase-05-gbdt/predictEngine
uv run --no-sync python scripts/verify_phase05_acceptance.py `
  --generation D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220 `
  --dataset D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b `
  --phase04 D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea `
  --receipt D:/AIproject/predict-engine/candidates/verifications/230e7ba05b273b73106f0220-independent-replay.json
```

Generation identity includes the full producer revision. Reproducing the CLI generation requires
an environment at producer `ae50b5a`; later documentation commits must not be reported as the
fitting revision. The independent verifier accepts the explicit generation path.

## Resolved pre-acceptance measurement issue

Earlier generation `35cd3fdf21e11f6b23096785` at producer `f7db15b` was interrupted after 14 trials:
Windows virtualenv launcher RSS undercounted descendant Python memory. A real 64-MiB allocation
regression failed before the fix and passed after it. Worker RSS now aggregates descendants;
the Windows Job Object hard memory bound already applied to the process tree. The old generation
and interruption receipt are preserved, its MLflow parent is KILLED, and it has no completion
marker. The accepted research execution above was restarted under the corrected clean revision.

## Handoff decision

Implementation/research evidence is complete; **production-candidate acceptance is not granted**.
No bundle is promoted or supplied as an eligible Phase 6 input. Native models, OOF, rejection,
calibration, condition, explainability, resource and replay evidence remain available for review.
Any future optimization/new experiment must use a new code/config lineage and frozen gates.
Phase 5 did not open OOS, run cost-aware backtests, implement live routing or execute Phase 5.5.

## Post-run priority update (2026-10-07)

The user prioritizes predictive quality; h5 latency/RAM optimization is secondary for subsequent
work. Preserve this generation's frozen result and resource rejection. The updated
[Phase 5 report](../reports/phase-05-report.md) adds raw pooled macro-F1, balanced accuracy and
DOWN/UP recalls: passing relative log-loss gates does not establish strong directional accuracy.
No config/model/gate changes or new training run were made in this documentation update.

## H5 clean-process benchmark follow-up (2026-10-07)

No retraining, HPO, model/config/gate changes or bundle promotion were performed.
A separate preparation process reproduced the first 256 common development rows per role;
all samples are before sealed OOS. The fresh inference worker used one CPU thread,
20 warmups and 100 timed calls for each role/batch, under the original 3-GiB
Windows Job Object / aggregate RSS bound and 600-second timeout.

| Measurement | Primary | Fallback | Frozen limit |
|---|---:|---:|---:|
| Single-row p95 | 72.498595 ms — FAIL | 86.127110 ms — FAIL | 50 ms |
| Batch-256 p95 | 92.396025 ms — PASS | 110.480640 ms — PASS | 250 ms |

Inference peak RSS: 366,317,568 bytes; aggregate worker/descendant peak: 378,302,464 bytes.
Both PASS the memory bound. Preparation measured separately at 2,420,408,320 bytes and
exited before inference. The previous research coordinator RSS remains historical evidence;
it does not establish isolated inference memory requirements.

Independent native booster parity on 256 rows per role passed for all six models with
maximum prediction error 0. Exported anomaly scores/states matched checked Phase 4 detectors;
fusion matched an independently evaluated formula. Overall maximum numeric error:
1.1102230246251565e-16, within the frozen tolerance.
Separate single-row profiling (20 calls/component, after uninstrumented benchmarks) measured
anomaly p50 at 49.069950 / 61.764250 ms; individual supervised predictors at approximately
4.8–5.6 ms. Anomaly inference dominates measured latency on these samples.

Diagnostic assembly preserves the rejected manifest; the normal production loader still
rejects with FUSION_UNAVAILABLE. Source publication/generation checksums, original spec hash
and sealed OOS checksum are unchanged. Isolated RAM passes, single-row latency still fails.
This does not change RESEARCH_COMPLETE_NO_ELIGIBLE_BUNDLES or establish new accuracy.

Evidence:
`D:/AIproject/predict-engine/candidates/verifications/230e7ba05b273b73106f0220-h5-clean-20261007/`.
Contains request/protocol, scripts and checksums, samples/reference checksums,
`benchmark/result.json` (raw durations, parity, profile), worker logs/resource receipts
and verification audit. Benchmark revision: `30bbe41`; fitting producer remains `ae50b5a...`.
See the [Phase 5 report](../reports/phase-05-report.md) for the updated interpretation.
