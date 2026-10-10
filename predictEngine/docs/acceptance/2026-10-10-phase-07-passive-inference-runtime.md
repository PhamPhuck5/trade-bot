# Phase 7 acceptance — passive inference runtime

Date: 2026-10-10. Branch `feature/predict-engine-phase-07-runtime` from Phase-6 HEAD `11e0e85`.
Status: **SOFTWARE_IMPLEMENTATION_VERIFIED**, fresh review and one fix pass complete.
Empirical serving status: **BLOCKED**, no real validated bundle admitted.

## Scope and evidence

| Requirement | Evidence |
|---|---|
| Canonical task/horizon/role contracts and independent processing | Binding identity/role-swap tests; real six-native bundle parity |
| Deterministic task/anomaly union and instrument binding | Planner dedup, explicit context, sparse funding and trade-activity source tests |
| Registry and exact ordered task/role vectors | Distinct registered pipeline/config, frozen projection order, native CORE14/ROBUST32 vectors |
| Structural invalidity versus legitimate degradation | Missing map keys; invalid masks/value consistency; nonfinite/negative ages and invalid coverage |
| Whole-horizon validated fallback and primary recovery | Window-gap, bounded-delay, combined material classes, all-task checks and consecutive request recovery |
| Primary-only restricted admission | Explicit policy required; no active fallback contract/model calls |
| Error isolation without cross-role retry | Primary/fallback inference failures; missing horizon; explicit programming error; corrupt metadata denial before native load |
| Time and independent anomaly/health gates | Late warn/block, future reject/clamp, late-available record exclusion, own anomaly projection, suspicious/unsafe paths |
| Finite output and artifact/audit lineage | Probability/risk/fusion validation, typed per-task lineage and detailed contract assessments |
| Best-effort append-only JSONL | Written status persisted; disabled mode has no file side effect; failure preserves prediction and call count |
| Passive API/CLI and replay | Local describe/predict, repeated envelope projection, archive/Historian-normalized feature parity, actual frozen native output parity |

Pre-review Phase-7 matrix: **88 PASS**, no skips, 146.18s. Strict mypy: **116 source files PASS**.
Final code `cb184e330a47026f9b0e50b13119d95d879fee8b`: **814 PASS**, no skips,
2280.69s (38m), including eight new identity-drift regressions and inherited native first/exact
locked replay, metadata lifecycle, real native failure boundaries and active funding cases.
Ruff PASS; offline wheel/sdist build and CLI help/empty-catalog describe PASS. Installed wheel
smoke checks module origin inside a separate venv with the existing locked dependencies bridged
through a `.pth` file. Fresh offline dependency resolution failed on absent cached LightGBM
metadata; this does not establish a fresh standalone dependency installation.

## Real handoff limit

The prior real Phase-6 metadata receipt is BLOCKED with SEALED/NOT_EVALUATED OOS and no eligible
Phase-5 production bundle or Phase-5.5 selected policy. This task implements serving software
against controlled fixtures and preserves that gate. Its synthetic admission metadata is not
a real OOS pass, does not consume real sources, and cannot justify live/shadow promotion.

Activation descriptors bind frozen candidate/receipt/gate/feature-config metadata before loading
estimators; default policy denies primary-only admission. The checked-in runtime example has
an empty catalog. README documents descriptor migration and per-horizon result semantics.

See [operator report](../reports/phase-07-report.md) for reuse decisions and validation scope.

One fresh review found I1 (lazy estimator identity drift), no Critical/Minor. I1 was verified
in eight real-file/service RED→GREEN cases and fixed by checking admitted checksums before
and after lazy load; no changed state enters the cache or triggers another-role retry.
The final green suite verifies the single fix pass; no second independent reviewer was used.
See [review/fix record](2026-10-10-phase-07-review-and-fix-record.md).

Complete execution records are archived locally at
`predictEngine/.operations/phase07-20261010/phase07-execution-record.zip`, SHA-256
`9509629bc6eaccf9802faa17bd09c1d03b5bff5df61a503f630404f8e34dd715`.
CRC, required logs/review/ledger and all 116 source digests were verified before scoped cleanup.
