# Phase 5.5 research strategy simulation acceptance

Execution date: **2026-10-08**. The original 2026-10-07 request, universe and resource freeze are unchanged. This uses the accepted 2026-only snapshot; no new history, training, network access, orders or OOS evaluation.

The canonical development run published an immutable diagnostic artifact:

`D:/AIproject/predict-engine/simulations/69691f09e61d8857373b59927aa0fea8b0650add8740e57c581fceea1d7b4ce4`

Its persisted status is `DIAGNOSTIC_PARTIAL`, `selected_policy=null`, `phase6_eligible=false`, and `locked_oos_state=SEALED/NOT_EVALUATED`. This is research evidence, not an eligible Phase 6 handoff. The h5 source remains resource-rejected; h15/h60 fail their upstream task-pair prerequisite. Required perpetual funding payment evidence was not supplied.

## What actually ran

Code revision `b2f33da9bf953065cc6fe3df6666c02424391796` includes the packaged CLI and a narrowly approved inherited reader allocation correction. All nine natural development folds and all five predeclared shared thresholds ran with BTCUSDT as the sole capital instrument; ETH/SOL remain context.

Source preparation produced 181,440 decisions: PRIMARY 36,284, FALLBACK 145,156; predictive PASS 108,426, anomaly blocked 72,474, and explicit no-prediction 540. Fold-local fusion uses purged training only. Accepted uncalibrated PRIMARY retains raw probabilities; FALLBACK uses prior-fold calibration with 32,160 explicit calibration-warmup warnings. Fold-native anomaly evidence is retained.

| Threshold | Turnover | Economic completeness | Primary score | Supported |
| --- | ---: | --- | ---: | --- |
| 0.10 | 2806 | Incomplete | null | No |
| 0.20 | 26 | Incomplete | null | No |
| 0.30 | 0 | Complete flat path | 0 | No |
| 0.40 | 0 | Complete flat path | 0 | No |
| 0.50 | 0 | Complete flat path | 0 | No |

Active thresholds retain unknown net economics from missing payment coverage. Higher thresholds actually abstained throughout and fail completed-trade/fold support. No unsupported or partial-fold winner is selected. The output contains five candidate rows, 1,272,270 ledger rows, 907,245 equity rows and 907,200 event-study rows. Overlapping event studies are separate descriptive evidence; they are not added to capital.

## Bounded execution and verification

Limits were unchanged: 1 CPU/native thread caps, 3,221,225,472 bytes process memory, 1,800 seconds for source preparation/all candidates/publication, simulations logical 2,000,000,000 bytes and conservative allocated 6,000,000,000 bytes, exact accepted-inputs-plus-simulations operator scope 30,000,000,000 bytes. Conservative allocation rounds to volume clusters and adds entry metadata; it is not a physical allocation measurement.

The first attempt at revision `4419ef4` failed during inherited full metadata-list materialization and persisted `RESOURCE_BUDGET_EXCEEDED`; no artifact was fabricated. A controller-authorized correction validates metadata in bounded 4096-row batches while retaining all original guards and the cross-batch duplicate set. Its focused RED/GREEN checks passed before the second attempt.

The second canonical CLI returned exit 0 after 789.207 seconds. The full supervised canonical phase, including post-publication integrity assertion, completed at 915.581 seconds, within its 1,800-second bound. Independent supplied-source verification first hit the committed-memory cap in the retained-input worker. After an approved compact omission-storage correction, a separate bounded verification-only worker restored checked inputs and verified the existing artifact without rerunning strategy metrics. Both `source_prices_verified` and `source_economics_verified` are true for all 1,272,270 ledger rows. Verification took 206.062 seconds; restore plus verification took 636.484 worker seconds and 641.496 supervised seconds. Verifier revision is `cbb3655156b0231f772f57bfe26b23fd45fa4599`, distinct from canonical producer `b2f33da9bf953065cc6fe3df6666c02424391796`. This confirms correct treatment of missing economics; it does not supply missing payments.

External operational evidence is retained under `D:/AIproject/predict-engine/simulations/.operations/phase055-20261007/`, with distinct immutable `execution-20261008`, `execution-20261008-attempt2` and `execution-20261008-verification1` identities. Final verification sampled maximum group RSS was 2,756,759,552 bytes; worker native working-set peak was 2,802,139,136 bytes; native process committed-memory peak was 3,005,681,664 bytes, below the 3,221,225,472-byte limit. Final simulations logical/conservative allocated sizes were 275,101,655/293,076,992 bytes; scoped operator sizes were 1,982,862,404/4,485,414,912 bytes. Original source/specification/manifests/seal and accepted dataset payload/fold hashes match before and after; OOS remains sealed. Resource receipts distinguish sampled group RSS, native per-process working-set peaks, Windows committed-memory peaks and conservative storage counts. No unrelated process was changed.

## Remaining gates

- Active perpetual net economics lack immutable payment evidence.
- All thresholds fail configured trade/fold support; there is no selected policy.
- h5 remains upstream resource-rejected; h15/h60 remain predictive-prerequisite failures.
- Controller-owned final inherited pytest/Ruff/mypy/offline build and whole-branch review remain pending under stable final HEAD/source/index.

The [Phase 5.5 report](../reports/phase-05-5-report.md) documents CLI behavior, publication/payment contracts and evidence scope.
