# Phase 5.5 research strategy simulation

Execution date: 2026-10-08; original request/config/universe freeze: 2026-10-07. [Acceptance evidence](../acceptance/2026-10-07-phase-05-5-strategy-simulation.md) records the actual full-grid diagnostic publication and unmet gates. This phase does not train or promote models, acquire sources, place orders or open OOS.

## Operator interface

The installed `predict-engine-simulate` command and `python -m predict_engine.simulation.cli` expose `--stage preflight|run|replay` with explicit local dataset/Phase4/Phase5/config/output paths. All stages guard checked handoff identities, target universe and the sealed development boundary. JSON receipts contain the exact persisted status and artifact path. Stable contract failures return nonzero; argument misuse exits 2.

```powershell
Set-Location '<predictEngine project>'
predict-engine-simulate `
  --dataset D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b `
  --phase04 D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea `
  --phase05 D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220 `
  --config config/phase055_2026_v1.json `
  --output-root D:/AIproject/predict-engine/simulations `
  --code-revision <committed-source-revision> `
  --stage preflight
```

Preflight persists a content-addressed immutable JSON receipt, including upstream rejection, without strategy metrics. An unavailable horizon may preflight with explicit `FUSION_UNAVAILABLE`/`TASK_PAIR_GATE_NOT_PASSED`; run/replay fail before preparation/publication. No empty strategy artifact is invented for h15/h60.

Run prepares checked development OOF, observed VWAP bars and explicit payment evidence when supplied, then evaluates every declared threshold/fold. The default config preserves h5, BTCUSDT only, cadence1 minute, delay0, 10bps round-trip cost, required funding, mandatory bounded-delay/partial-core-window conditions and the original support minima. The 5bps label safety margin is not charged. Missing primary predictions never auto-route to fallback; natural and simulated capital paths remain separate.

Replay requires `--artifact <immutable-publication>` and the same config/checked sources. Packaged code verifies source/fold/fusion/calibration lineage and reproduces logical outputs/selected policy/status without importing workspace scripts. This is deterministic replay, **not independent arithmetic verification**. Deterministic replay was fixture-verified; the full real metric run was not repeated merely to exercise replay.

The standalone operator script `scripts/verify_phase055_acceptance.py --artifact <publication> --check-replay` independently checks sources and accounting without calling the simulator for arithmetic. The canonical external worker reused its already checked inputs for this verifier, avoiding another source preparation. The first actual verifier attempt reached its memory bound. An approved correction retains canonical full-row omission digests and group valuation flags instead of all typed omission objects. A separate bounded worker restored checked inputs and verified the existing publication: both source-price and source-economics flags passed across 1,272,270 ledger rows. No strategy metrics were rerun. Canonical producer revision is `b2f33da9bf953065cc6fe3df6666c02424391796`; successful verifier revision is `cbb3655156b0231f772f57bfe26b23fd45fa4599`. Fixture deterministic replay remains separate evidence.

## Immutable publication

The content-addressed output contains exactly eight files: strategy_policy_manifest.json, policy_candidate_metrics.parquet, event_study_metrics.parquet, development_ledger.parquet, development_equity.parquet, accounting_reconciliation.json, omissions.jsonl, checksums.json. JSON is canonical; Parquet has versioned exact typed schemas; payload and logical checksums bind identity. Existing destinations are rejected. Manifest lineage contains opaque identifiers/hashes rather than transport paths. Fold-local fusion/training/OOF/calibration/anomaly evidence is included.

Spot uses discrete flat/long positions and derivatives flat/short/long with immutable 1/N weights; no leverage, stacking, compounding or renormalization. Decision t fills completed bar[t,t+1minute); delay shifts whole bars. Market marks precede fills, and funding applies to resulting held exposure with half-open holding intervals. Missing prices/required payments preserve explicit omissions and sticky incomplete economic evidence; unknown net/equity is never implicitly zero.

## Optional local payment publication

`--funding-artifact <directory>` is available for run/replay only; omitted in the canonical run. Funding predictors are not payments. The directory has exactly four immutable regular files: manifest.json, checksums.json, events.parquet, coverage.parquet. Canonical manifest identity/SHA256, dataset/fold/universe/source references, UTC availability/coverage and the locked boundary must match the checked handoff. No transport or payment acquisition is supplied.

Events schema: instrument:string, event_time:timestamp[us,UTC], available_time:timestamp[us,UTC], rate:float64, source_ref:string. Coverage schema: instrument:string, start/end:timestamp[us,UTC], complete:bool, source_ref:string, event_count:int64. Fields are nonnullable; metadata is schema_version=1 and kind=funding_events_v1/funding_coverage_v1. Manifest fields are schema_version, artifact_id, dataset_id, dataset_sha256, fold_manifest_sha256, universe, source_ref, start, end, locked_oos_state, files. Artifact identity is SHA256 of canonical manifest without artifact_id; checksums.json maps the other three filenames to SHA256. Coverage is sorted/nonoverlapping with exact represented payment counts. Explicit complete zero-event coverage can attest a payment-free interval; absent/partial coverage remains unknown.

## Validation scope

Focused CLI tests cover help/argument/config errors, checked preflight, unavailable-horizon rejection, run/replay, source/publication/price/fusion-evidence swaps, funding-path checks and locked OOS failures. The approved inherited reader correction is tested with an actual Arrow/Parquet allocation-budget boundary, valid output/order and cross-batch duplicate/timeline/variant guards. Focused dataset+CLI checks: 31 passed; focused verifier/source checks: 53 passed. The verifier regression limits retained typed omission objects and tests threshold/context/numeric tampering plus signed-zero/UTC equivalence. Final focused simulation/integration/dataset subset: 215 passed in 26.33 seconds. Changed-source Ruff and scoped project mypy (16 source files) passed. Controller verification at baseline `59b0c69757cc53dbf009afd8f78f6984168fa34d`: full pytest 560 passed in 370.60 seconds; full Ruff (`src tests scripts/verify_phase055_acceptance.py`), mypy `src` (89 files), and `uv build --offline` passed. After the final flat-role support correction, the covering simulation unit/integration subset passed 208 tests in 13.00 seconds; changed-source Ruff and scoped mypy (15 files) passed.

Fresh controller verification at fixed-code revision `5b2f0a868e6e5e5864a239ac3349975c027f2848`: `uv run --no-sync pytest -q --basetemp C:/Users/ADMIN/AppData/Local/Temp/pe55-final-20261008-5b2f0a8` completed with 564 passed in 373.26 seconds (exit 0). Full Ruff (`src tests scripts/verify_phase055_acceptance.py`), mypy `src` (89 files), and `uv build --offline` passed. HEAD/source/index remained frozen during these checks. The later closing commit changes documentation only; its revision is distinct from the tested code revision.

The whole-branch review identified I1 (flat SIGNAL role support outliving its horizon); the correction and regression evidence are recorded here. The controller records the final scoped review verdict in `D:/AIproject/predict-engine/simulations/.operations/phase055-20261007/closure-20261008/final-fix-re-review.md`; no approval verdict is asserted here.

Actual computational publication is `DIAGNOSTIC_PARTIAL`; missing funding, configured support failures and upstream h5 rejection prevent economic/Phase6 acceptance. No profitability or readiness claim follows from the artifact.

## Historical role-evidence limitation

The canonical artifact remains at producer `b2f33da9bf953065cc6fe3df6666c02424391796`; verifier `cbb3655156b0231f772f57bfe26b23fd45fa4599` verified supplied prices/accounting and missing economics, not role-transition correctness. Its original role durations/gaps/transitions use the older producer semantics and must not certify corrected role continuity. The final metrics correction bounds flat SIGNAL support by successful fill plus horizon, independently of position expiry; flat signals keep zero exposure. No latest-code canonical full rerun or publication is claimed.

Explicit deferred Minor limitations: extreme finite cost/aggregation inputs may overflow or expose a nonstable validation error (canonical 10-bps evidence is unaffected); gap summaries omit the prefix before first successful support and entirely unsupported instrument spans. Detailed decision-hold ledger reasons remain available. These limitations do not waive source, economic or support gates.

A supplemental streaming audit of the existing 1,272,270 ledger rows compared all 45 candidate/fold summaries with bounded fill-plus-h5 role support. For each threshold, persisted gaps were 0; bounded support exposes 37 gaps totaling 33,060 seconds, and transitions decrease from 72,231 to 72,207. PRIMARY role duration decreases from 6,531,540 to 6,501,840 seconds and FALLBACK from 4,353,240 to 4,349,880 seconds. Both transition directions still occur, so paired-role flags remain true for all five candidates; all persisted support/economic failures independently remain, with `DIAGNOSTIC_PARTIAL`, null policy and Phase 6 false. This audit does not certify complete simulation/source evidence or republish metrics. All eight file SHA256 checksums matched before/after. It completed in 17.40 seconds with sampled worker RSS maximum 147,439,616 bytes under one-CPU/native-thread, 3-GiB and 1,800-second bounds. The durable supplemental script/receipt are `role-support-audit-20261008.py` and `role-support-audit-20261008.json` under `D:/AIproject/predict-engine/simulations/.operations/phase055-20261007/closure-20261008/`; the receipt binds producer/content ID, audit base revision and corrected metrics/script SHA256.

Deterministic artifact reproduction is producer-revision-bound: the final metrics correction changes logical role-summary outputs. The supplement was run on baseline `59b0c69` with the corrected metrics file uncommitted, bound by its SHA256; the final correction commit is distinct. This is not a full current-code real replay roundtrip.
