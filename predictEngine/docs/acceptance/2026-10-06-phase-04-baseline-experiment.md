# Phase 4 — Real baseline acceptance

Ngày chạy/đối chiếu: 2026-10-06. User đã duyệt inline execution và dùng nguyên dataset hiện có.
**Implementation tasks 1–9: verified. Real run + independent replay: PASS.
Fresh whole-branch review + one TDD fix pass: complete; chưa merge/push.**

## Authorities và branch

[Implementation plan](../plans/2026-10-05-phase-04-baseline-experiment-implementation.md),
[Phase-4 spec](../specs/2026-09-24-phase-04-baseline-experiment-design.md),
[3.5 output contract](../reports/phase-03-5-report.md),
[3.6 proposals](../research/phase-03-6-model-input-contracts/candidate-contract-proposals.md).
Branch `feature/predict-engine-phase-04-baselines` fork từ accepted 3.5 revision `65dac82`,
không từ main đang chứa producer cũ. Scoped authority docs đã được snapshot vào branch.
Main user changes và conflict `historian/Taget.md` được giữ nguyên.

## Evidence

- Dataset `0aa3e6db161885506c93509b`: five-file guard PASS,
  1,065,336 rows / 151,396,242 bytes; pinned SHA
  `8057d3d1fce26662484faed1206f5391a779165c55ea7bf0161f619d9000b978` không đổi.
- Decision range Jan 1 → Sep 4, 2026, không phải Oct 6. Freshness-to-today không phải gate.
- Pre-metric review ACCEPT unchanged CORE14/ROBUST8; mỗi horizon:
  PRIMARY 62,375; FALLBACK 249,537; UNAVAILABLE 0.
- Shared expanding protocol 90/14/14 days, 61-minute lookahead purge/gap/embargo;
  last 30 days OOS sealed. Có 9 calendar và evaluable folds, minimum vẫn 8.
- 594 supervised / 18 anomaly fold units PASS, 60 required canonical baseline units ×9 evaluable folds;
  18 reference groups ×9 folds;
  partial-window và bounded-delay support đạt riêng trên 9 folds.
- Experiment `62cc731ed40ac53f86d513ea`, fitting producer `06b47787515d96e1e3e28b034a449824bb32eaf1`,
  clean code; config `c6cc14588125d5f78d0b9d64e8d4d78f80466d683f83939358249a60398ff14a`,
  accepted review `3f24a48eede5dfd36b05624de29aadfa41797867f85ef77a0d9be74afae06b0b`.
- MLflow parent `f9d8fdd83928478da5e0ce21c212b74f`;
  local artifacts `D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea`.
- Independent replay 36 representative units đủ cả roles/tasks/horizons:
  native predictions và weighted primary metrics khớp 1e-12; package/checksums unchanged.
  OOS vẫn **SEALED/NOT_EVALUATED**; không có calibrator/GBDT/production promotion.
- Final-review fix suite: **303 passed in 84.99s**, Ruff clean including replay script,
  mypy clean (54 source files). Count 297 là pre-review gate, không phải final fix gate.
  Fresh finishing gate: **303 passed in 85.53s**, Ruff clean, mypy clean (54 source files).
  Command: `predictEngine/.venv/Scripts/python.exe -m pytest predictEngine/tests -q
  --basetemp .tmp-phase04-finishing-final`; Ruff includes the committed replay script.
- Python 3.13.15; NumPy 2.5.3; sklearn 1.7.2;
  SciPy 1.18.1; Arrow 21.0.0;
  joblib 1.6.0; MLflow 3.4.0;
  Matplotlib 3.11.2; Pydantic 2.13.5.
- Lock SHA `dcb77b6a65a47c77ecbc20312d1627dcb61788a135a93cfb830753e1515ccc8a`.
- Runtime 2792.830s; sampled peak 3,377 MiB (not a hard RAM bound).
  Logical output 580761207 bytes; new tracking 14009596 bytes (total tracking 28018627).
  D free 16389767168 →13369081856 bytes (~3.02-GB decrease); exFAT 128-KiB allocation
  makes physical usage larger than file lengths. Post-publication conservative allocated scope
  11681398784 / 30000000000 bytes; generated experiment + tracking/metadata
  4962779136 / 6000000000 bytes. Logical experiment cap remains 2000000000 bytes.
  Reserve generated-output allowance before work; no residual 8-GiB reserve.
  Không áp 8-GiB reserve; data không bị cắt và không acquire/retain raw aggTrade.

## Repeatable commands

Chạy từ implementation worktree; exact experiment reproduction dùng fitting revision trong manifest.
Docs-only commits không có nghĩa experiment được fit bằng revision mới.
Review/freeze phải xảy ra trước run; mọi thay đổi contracts/config tạo identity mới.

```powershell
$pePython = 'predictEngine/.venv/Scripts/python.exe'
$peArgs = @(
  '--dataset', 'D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b',
  '--config', 'predictEngine/config/phase04_2026_short_history_v1.json',
  '--output-root', 'D:/AIproject/predict-engine/experiments',
  '--tracking-root', 'D:/AIproject/predict-engine/mlruns'
)
& $pePython -m predict_engine.experiments.cli --stage review-inputs @peArgs
& $pePython -m predict_engine.experiments.cli --stage freeze-inputs @peArgs --review-note '<exact ACCEPT disposition from frozen-review.json>'
& $pePython -m predict_engine.experiments.cli --stage run @peArgs

& $pePython predictEngine/scripts/verify_phase04_acceptance.py --experiment 'D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea' --dataset 'D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b' --receipt 'D:/AIproject/predict-engine/experiments/verifications/62cc731ed40ac53f86d513ea-replay.json'
& $pePython -m pytest predictEngine/tests -q --basetemp .tmp-phase04-verification
& $pePython -m ruff check predictEngine/src predictEngine/tests predictEngine/scripts/verify_phase04_acceptance.py
& $pePython -m mypy predictEngine/src
```

Existing proposed review and exact freeze are immutable: do not replace ACCEPT text with a different
note and expect overwrite. Native joblib loading is restricted to trusted checksummed local artifacts.

## Implementation rulings

1. Sandbox pytest ACL/Bash signal-pipe failures are environment errors: use approved elevated
   project-local tools, not altered tests. Cost: host-specific verification setup remains explicit.
2. No uv on PATH: use installed Winget uv and Git Bash helper paths. Cost: Windows commands
   need adaptation elsewhere.
3. Naive estimators may retain zero post-filter columns; trainables still reject. Cost:
   naive preprocessing can have no predictive columns, intentionally.
4. Fixed baseline families share a frozen input profile but independent fitted state/config.
   Contract family is proposal origin, not every estimator's serving family. Cost: consumers
   must use baseline/native lineage and publish a new candidate contract when needed.
5. Freeze requires explicit ACCEPT review-note before metrics. Cost: proposed review cannot
   silently start fitting.
6. Anomaly shares an identical profile declaration across horizons/tasks, never role/fold fitted state.
   Cost: changed columns/rules/policy must change profile identity.
7. RiskPersistence explicitly deferred; unsupported enablement fails before review/fitting.
   Cost: future native-unit mapping needs code/evidence, not just a config flag.
8. Real D exFAT cannot hard-link: Windows-only no-overwrite rename fallback after unsupported-link
   errors; two race/unsupported-link regressions RED→GREEN, full suite green.
   [Python rename semantics](https://docs.python.org/3.13/library/os.html#os.rename).
   Cost: unsupported non-Windows filesystems fail closed. First failed attempt published no seal;
   retry rehashed privately, with no row/metric exposure.
9. Add a read-only acceptance replay script beyond the two planned docs so verification survives
   scratch cleanup. Cost: one maintenance script, writing only a separate verification receipt.
10. Acceptance filename uses actual Oct 6 run date, not plan's proposed Oct 5. Cost:
    one updated link; original implementation-plan filename stays unchanged.

## Final review and handoff

Fresh gpt-6-astra reviewer checked 65dac82..bb63cbf and passed 71 scoped tests; no real OOS
rows read. No Critical; three Important fixed by one TDD pass (six new regressions plus caller
integration regression watched RED→GREEN; 303-suite GREEN). No second reviewer dispatched.

1. Aggregate fitted AND primary-metric-evaluable folds by canonical contract/baseline;
   persist baseline-support.json; a naive reference cannot mask insufficient linear support.
2. Cluster + directory-entry metadata estimates include tracker growth; reserve 6 GB before
   running and enforce generated/scoped physical bounds at checkpoints/publication.
3. corruption_v2 defines distinct scale/additive/multi-family mutations, valid coverage loss,
   shifted anchors and actual changed-row denominators, including explicit unsupported status.

Historical experiment `46cc3c78b66d98fb354369d6` is untouched. Its supervised fits remain valid,
but its old corruption benchmark duplicates single-family/scale mutation, tests invalid coverage
and counts unchanged examples; its generic acceptance gate is superseded. Current run refit all
units on clean 06b4778. All 594 OOF files plus metrics.json match old hashes; native pickle bytes
are not claimed identical across runs. Current 36-unit native/independent metric replay PASS.

Deferred Minor: frozen-review exclusive final-path write can leave a truncated file on interruption
and block retry. It fails closed; staged non-overwriting recovery remains a follow-up.

### Final review rulings (continuing execution order)

11. Accepted Sep-4 freshness boundary stands; no source reacquisition. Cost: no evidence for later markets.
12. RiskPersistence/CORE21/augmentation/calibration fitting/GBDT/trading/promotion remain deferred. Cost: those capabilities are not established here.
13. Shared profile origin is not serving estimator identity; independent fitted comparator pipelines stand. Cost: consumers must use actual baseline/native lineage.
14. Locked OOS contents/outcomes stay sealed and unevaluated. Cost: no locked-period generalization result in Phase 4.
15. Reviewer did not replay/refit every real artifact; executor supplies real fitting and 36 representative independent replays. Cost: replay coverage is representative, not exhaustive.
16. Add 6-GB generated-allocation ceiling/reservation for experiment plus tracker/metadata; retain 2-GB logical experiment and 30-GB scoped allocation ceiling, no 8-GiB residual reserve. Cost: conservative cluster/entry estimates may stop early and require cleanup.
17. Rerun real acceptance on clean fixed code, preserve historical experiment. Cost: extra runtime/storage within approved scope; never overwrite historical checksums.
[Phase-4 report](../reports/phase-04-report.md) defines exact artifact/OOF/processing boundary for Phase 5.
