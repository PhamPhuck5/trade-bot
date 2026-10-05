# Phase 4 — Real baseline acceptance

Ngày chạy/đối chiếu: 2026-10-06. User đã duyệt inline execution và dùng nguyên dataset hiện có.
**Implementation tasks 1–9: verified. Real run + independent replay: PASS.
Final whole-branch review: pending; chưa merge/push.**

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
- 594 supervised / 18 anomaly fold units PASS, 18 reference groups ×9 folds;
  partial-window và bounded-delay support đạt riêng trên 9 folds.
- Experiment `46cc3c78b66d98fb354369d6`, fitting producer `fd99c32916be0da2ea3a9e6a7119833aa69d427e`,
  clean code; config `389f49f8fe81a5b83c922c9d90263058daa944f23ceffc3b2efa682563583ce9`,
  accepted review `2f410c0b68d8989d3b3b5ba78285e42d31d18c6b37034d6321f5b4e2d7c1b542`.
- MLflow parent `8eb12fb9bbb9422ea7f887d0412cb8ed`;
  local artifacts `D:/AIproject/predict-engine/experiments/46cc3c78b66d98fb354369d6`.
- Independent replay 36 representative units đủ cả roles/tasks/horizons:
  native predictions và weighted primary metrics khớp 1e-12; package/checksums unchanged.
  OOS vẫn **SEALED/NOT_EVALUATED**; không có calibrator/GBDT/production promotion.
- Full suite sau exFAT fix: **297 passed in 64.99s**, Ruff clean, mypy clean (54 source files).
  Fresh Task-10 gate: **297 passed in 65.47s**, Ruff clean (including replay script),
  mypy clean (54 source files); không dùng count 226 của Phase 3.5.
- Python 3.13.15; NumPy 2.5.3; sklearn 1.7.2;
  SciPy 1.18.1; Arrow 21.0.0;
  joblib 1.6.0; MLflow 3.4.0;
  Matplotlib 3.11.2; Pydantic 2.13.5.
- Lock SHA `dcb77b6a65a47c77ecbc20312d1627dcb61788a135a93cfb830753e1515ccc8a`.
- Runtime 1750.297s; sampled peak 4,544 MiB.
  Logical output 580730853 bytes, tracking 14009031 bytes.
  D free ~19.41 →16.39 GB; exFAT 128-KiB allocation makes physical usage larger than file lengths.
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

& $pePython predictEngine/scripts/verify_phase04_acceptance.py --experiment 'D:/AIproject/predict-engine/experiments/46cc3c78b66d98fb354369d6' --dataset 'D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b' --receipt 'D:/AIproject/predict-engine/experiments/verifications/46cc3c78b66d98fb354369d6-replay.json'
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

Pending one fresh whole-branch reviewer under executing-plans, then one TDD fix pass for
Critical/Important and ledgered deferred Minors. Do not interpret the real-run gate as reviewer approval.
[Phase-4 report](../reports/phase-04-report.md) defines exact artifact/OOF/processing boundary for Phase 5.
