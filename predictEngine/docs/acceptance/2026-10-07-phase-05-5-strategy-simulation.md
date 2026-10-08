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
- Fixed-code controller suite/static/build gates passed; their receipts and the final scoped review record are identified below.

The [Phase 5.5 report](../reports/phase-05-5-report.md) documents CLI behavior, publication/payment contracts and evidence scope.

## Closing correction and validation

Controller verification at baseline `59b0c69757cc53dbf009afd8f78f6984168fa34d`: full pytest 560 passed in 370.60 seconds; full Ruff (`src tests scripts/verify_phase055_acceptance.py`), mypy `src` (89 files), and `uv build --offline` passed. After the final flat-role support correction, the covering simulation unit/integration subset passed 208 tests in 13.00 seconds; changed-source Ruff and scoped mypy (15 files) passed.

Fresh controller verification at fixed-code revision `5b2f0a868e6e5e5864a239ac3349975c027f2848`: `uv run --no-sync pytest -q --basetemp C:/Users/ADMIN/AppData/Local/Temp/pe55-final-20261008-5b2f0a8` completed with 564 passed in 373.26 seconds (exit 0). Full Ruff (`src tests scripts/verify_phase055_acceptance.py`), mypy `src` (89 files), and `uv build --offline` passed. HEAD/source/index remained frozen during these checks. The later closing commit changes documentation only; its revision is distinct from the tested code revision.

The whole-branch review identified I1 (flat SIGNAL role support outliving its horizon); the correction and regression evidence are recorded here. The controller records the final scoped review verdict in `D:/AIproject/predict-engine/simulations/.operations/phase055-20261007/closure-20261008/final-fix-re-review.md`; no approval verdict is asserted here.

The canonical artifact remains at producer `b2f33da9bf953065cc6fe3df6666c02424391796`; verifier `cbb3655156b0231f772f57bfe26b23fd45fa4599` verified supplied prices/accounting and missing economics, not role-transition correctness. Its original role durations/gaps/transitions use the older producer semantics and must not certify corrected role continuity. The final metrics correction bounds flat SIGNAL support by successful fill plus horizon, independently of position expiry; flat signals keep zero exposure. No latest-code canonical full rerun or publication is claimed.

Explicit deferred Minor limitations: extreme finite cost/aggregation inputs may overflow or expose a nonstable validation error (canonical 10-bps evidence is unaffected); gap summaries omit the prefix before first successful support and entirely unsupported instrument spans. Detailed decision-hold ledger reasons remain available. These limitations do not waive source, economic or support gates.

A supplemental streaming audit of the existing 1,272,270 ledger rows compared all 45 candidate/fold summaries with bounded fill-plus-h5 role support. For each threshold, persisted gaps were 0; bounded support exposes 37 gaps totaling 33,060 seconds, and transitions decrease from 72,231 to 72,207. PRIMARY role duration decreases from 6,531,540 to 6,501,840 seconds and FALLBACK from 4,353,240 to 4,349,880 seconds. Both transition directions still occur, so paired-role flags remain true for all five candidates; all persisted support/economic failures independently remain, with `DIAGNOSTIC_PARTIAL`, null policy and Phase 6 false. This audit does not certify complete simulation/source evidence or republish metrics. All eight file SHA256 checksums matched before/after. It completed in 17.40 seconds with sampled worker RSS maximum 147,439,616 bytes under one-CPU/native-thread, 3-GiB and 1,800-second bounds. The durable supplemental script/receipt are `role-support-audit-20261008.py` and `role-support-audit-20261008.json` under `D:/AIproject/predict-engine/simulations/.operations/phase055-20261007/closure-20261008/`; the receipt binds producer/content ID, audit base revision and corrected metrics/script SHA256.

Deterministic artifact reproduction is producer-revision-bound: the final metrics correction changes logical role-summary outputs. The supplement was run on baseline `59b0c69` with the corrected metrics file uncommitted, bound by its SHA256; the final correction commit is distinct. This is not a full current-code real replay roundtrip.
